//! Read-only SQL over catalogued public datasets: the static guard of `sql_guard.py`, on sqlparser-rs.
//!
//! [`guard_sql`] parses the text (DuckDB dialect) and fails closed, in the Python's order:
//!
//! 1. one statement, and it is a query (`not_select`, `multiple_statements`, `parse_error`);
//! 2. every construct is known structure or an allowlisted function (`nodes.rs`: an exhaustive match whose
//!    wildcard arm refuses), names never read like a statement or a table function;
//! 3. every table is catalogued or a CTE of the query, written plainly;
//! 4. no value can grow past [`scopes::MAX_GROWTH`] times a cell (`too_large`);
//! 5. per scope: sources, columns where they can be resolved, and every pair of catalogued tables a scope
//!    reaches is a declared join (`undeclared_join`);
//! 6. the outer LIMIT is injected or clamped, and the SQL that runs is regenerated from the checked tree
//!    (comments dropped), then parsed again to confirm it is one query.
//!
//! Not ported (see the README): the sum rules (`SumRules`, `non_additive`, `additive`), `ordered=True`'s total
//! order, the DuckDB engine hardening (`harden`, `run_guarded`): there is no engine in this crate.

use std::collections::{BTreeSet, HashMap, HashSet};

use serde::Serialize;
use sqlparser::ast::{Expr, LimitClause, Statement, Value};
use sqlparser::dialect::DuckDbDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

pub mod names;
mod nodes;
pub mod predicate;
mod scopes;
pub use predicate::{check_predicate, parse_predicate};

pub use scopes::{MAX_GROWTH, TOO_LARGE};

pub const MAX_SQL_CHARS: usize = 20_000;
pub const MAX_AST_NODES: usize = 3_000;

pub const READ_ONLY: &str = "Only SELECT queries can run: the data is read-only.";
pub const ONE_STATEMENT: &str = "Send one SELECT query at a time.";
pub const UNBOUNDED_MESSAGE: &str = "Joining many rows into one text or list (string_agg, group_concat, list, \
    array_agg, ARRAY(SELECT ...), or max, min, arg_max or arg_min with a count) is not allowed here, because the \
    result can grow without limit. Return the values as rows instead, with GROUP BY, or ORDER BY and LIMIT.";

/// Catalogued table (view) name -> its column names, lower case.
pub type Tables = HashMap<String, HashSet<String>>;

/// The query was not run. `code` is for programs; `message` is for the person asking.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SqlRefused {
    pub code: &'static str,
    pub message: String,
}

impl std::fmt::Display for SqlRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SqlRefused {}

pub(crate) fn refused(code: &'static str, message: impl Into<String>) -> SqlRefused {
    SqlRefused {
        code,
        message: message.into(),
    }
}

/// A query that passed the guard: the SQL to run, the catalogued tables it reads, and its row limit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GuardedQuery {
    pub sql: String,
    pub tables: BTreeSet<String>,
    pub limit: Option<u64>,
}

/// What the guard checks against: the catalogued tables, the declared joinable pairs and the row cap.
#[derive(Debug, Clone, Default)]
pub struct Catalogue {
    tables: Tables,
    joins: HashSet<(String, String)>,
}

impl Catalogue {
    pub fn new<'a>(
        tables: impl IntoIterator<Item = (&'a str, &'a [&'a str])>,
        joins: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Self {
        let tables = tables
            .into_iter()
            .map(|(t, cols)| {
                (
                    t.to_lowercase(),
                    cols.iter().map(|c| c.to_lowercase()).collect(),
                )
            })
            .collect();
        let mut pairs = HashSet::new();
        for (a, b) in joins {
            let (a, b) = (a.to_lowercase(), b.to_lowercase());
            let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
            pairs.insert((lo, hi));
        }
        Self {
            tables,
            joins: pairs,
        }
    }

    pub fn from_owned(tables: Tables, joins: HashSet<(String, String)>) -> Self {
        let tables = tables
            .into_iter()
            .map(|(t, cols)| {
                (
                    t.to_lowercase(),
                    cols.into_iter().map(|c| c.to_lowercase()).collect(),
                )
            })
            .collect();
        let joins = joins
            .into_iter()
            .map(|(a, b)| {
                let (a, b) = (a.to_lowercase(), b.to_lowercase());
                if a <= b {
                    (a, b)
                } else {
                    (b, a)
                }
            })
            .collect();
        Self { tables, joins }
    }

    pub fn tables(&self) -> &Tables {
        &self.tables
    }
}

fn parse(sql: &str) -> Result<Vec<Statement>, SqlRefused> {
    // sqlparser recurses on nesting; its default depth limit turns a deep tree into an error, never a crash.
    Parser::parse_sql(&DuckDbDialect {}, sql)
        .map_err(|_| refused("parse_error", "The query is not valid SQL."))
}

fn require_single_select(statements: &[Statement]) -> Result<(), SqlRefused> {
    match statements {
        [] => Err(refused("empty", ONE_STATEMENT)),
        [Statement::Query(_)] => Ok(()),
        [_] => Err(refused("not_select", READ_ONLY)),
        _ => Err(refused("multiple_statements", ONE_STATEMENT)),
    }
}

/// The first words of DuckDB's statements other than a query (its grammar's statement list).
const DUCKDB_STATEMENTS: &[&str] = &[
    "ALTER",
    "ANALYZE",
    "ATTACH",
    "CALL",
    "CHECKPOINT",
    "COMMENT",
    "COPY",
    "CREATE",
    "DEALLOCATE",
    "DELETE",
    "DESCRIBE",
    "DETACH",
    "DROP",
    "EXECUTE",
    "EXPLAIN",
    "EXPORT",
    "FORCE",
    "IMPORT",
    "INSERT",
    "INSTALL",
    "LOAD",
    "MERGE",
    "PIVOT",
    "PRAGMA",
    "PREPARE",
    "RESET",
    "SET",
    "SHOW",
    "SUMMARIZE",
    "TRUNCATE",
    "UNPIVOT",
    "UPDATE",
    "USE",
    "VACUUM",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    "ABORT",
    "START",
    "END",
    "UPDATE_EXTENSIONS",
];

/// Text sqlparser can't parse that does not start like a query is a statement DuckDB knows (EXPORT, PIVOT,
/// CHECKPOINT, SUMMARIZE...): the Python's DuckDB parser reads it and refuses it as not a SELECT.
fn statement_word_refusal(sql: &str) -> Option<SqlRefused> {
    let tokens = Tokenizer::new(&DuckDbDialect {}, sql).tokenize().ok()?;
    let first = tokens.iter().find(|t| !matches!(t, Token::Whitespace(_)))?;
    match first {
        Token::Word(w)
            if w.quote_style.is_none()
                && DUCKDB_STATEMENTS.contains(&w.value.to_uppercase().as_str()) =>
        {
            Some(refused("not_select", READ_ONLY))
        }
        _ => None,
    }
}

/// `_refuse_missing_as`: a date-part word right after a value, read by DuckDB as a unit of time, is refused
/// with advice to write AS (the query is never rewritten: the word may belong to an INTERVAL).
fn refuse_missing_as(sql: &str) -> Result<(), SqlRefused> {
    let Ok(tokens) = Tokenizer::new(&DuckDbDialect {}, sql).tokenize() else {
        return Ok(());
    };
    let toks: Vec<&Token> = tokens
        .iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    for i in 1..toks.len() {
        let Token::Word(w) = toks[i] else { continue };
        if w.quote_style.is_some()
            || !names::DATE_PART_WORDS.contains(&w.value.to_lowercase().as_str())
        {
            continue;
        }
        let value_end = match toks[i - 1] {
            Token::RParen | Token::Number(..) | Token::SingleQuotedString(_) => true,
            Token::Word(p) => {
                p.quote_style.is_some()
                    || p.keyword == Keyword::NoKeyword
                    || p.keyword == Keyword::END
            }
            _ => false,
        };
        let alias_end = match toks.get(i + 1) {
            None | Some(Token::EOF) | Some(Token::Comma) | Some(Token::SemiColon) => true,
            Some(Token::Word(n)) => n.keyword == Keyword::FROM,
            _ => false,
        };
        let after_interval = toks[i.saturating_sub(4)..i]
            .iter()
            .any(|t| matches!(t, Token::Word(x) if x.keyword == Keyword::INTERVAL));
        if value_end && alias_end && !after_interval {
            let word = &w.value;
            return Err(refused(
                "parse_error",
                format!(
                    "The query is not valid SQL as written: DuckDB reads '{word}' after a value as a unit of time (as \
                     in INTERVAL 2 {word}), not as a column name. To name a column {word}, write AS before it, as in \
                     COUNT(*) AS {word}."
                ),
            ));
        }
    }
    Ok(())
}

/// Check `sql` and return the SQL that may run. `max_rows`: the most rows the outer query may return (a
/// larger or missing LIMIT becomes this); `None` keeps a LIMIT as written and adds none.
pub fn guard_sql(
    sql: &str,
    catalogue: &Catalogue,
    max_rows: Option<u64>,
) -> Result<GuardedQuery, SqlRefused> {
    assert!(max_rows != Some(0), "max_rows must be positive");
    if sql.trim().is_empty() {
        return Err(refused("empty", "The query is empty."));
    }
    if sql.chars().count() > MAX_SQL_CHARS {
        return Err(refused(
            "too_long",
            format!("The query is longer than {MAX_SQL_CHARS} characters. Split it up."),
        ));
    }
    refuse_missing_as(sql)?;
    let mut statements = parse(sql).map_err(|e| statement_word_refusal(sql).unwrap_or(e))?;
    require_single_select(&statements)?;
    let Some(Statement::Query(query)) = statements.first_mut() else {
        return Err(refused("not_select", READ_ONLY));
    };
    if matches!(*query.body, sqlparser::ast::SetExpr::Query(_)) && query.with.is_none() {
        // "(SELECT 1)" is a parenthesised subquery to sqlglot, not a SELECT.
        return Err(refused("not_select", READ_ONLY));
    }

    let mut nodes = nodes::NodeCheck { nodes: 0 };
    nodes.query(query)?;
    if nodes.nodes > MAX_AST_NODES {
        return Err(refused(
            "too_complex",
            "The query is too long to check. Split it into smaller questions.",
        ));
    }

    let tables = catalogue.tables();
    let mut builder = scopes::Builder::new();
    let root = builder.query(query, None, false);

    // _check_tables
    if let Some(shadow) = builder
        .cte_names
        .iter()
        .filter(|c| tables.contains_key(*c))
        .min()
    {
        return Err(refused(
            "forbidden_construct",
            format!("A WITH name can't reuse the table name {shadow}: choose another name."),
        ));
    }
    for (parts, extras) in &builder.table_refs {
        let name = parts.last().cloned().unwrap_or_default();
        if parts.len() > 1 {
            return Err(refused(
                "unknown_table",
                format!("Name the table on its own, without a schema: {name}."),
            ));
        }
        if *extras {
            return Err(refused(
                "forbidden_construct",
                format!("Read the table {name} as it is (no sampling, pivots or options)."),
            ));
        }
        let key = name.to_lowercase();
        if !tables.contains_key(&key) && !builder.cte_names.contains(&key) {
            return Err(refused(
                "unknown_table",
                format!("There is no catalogued table named {name}."),
            ));
        }
    }

    // _check_output_size
    if query.with.as_ref().is_some_and(|w| w.recursive) {
        return Err(refused(
            "too_large",
            "Recursive WITH queries are not allowed here, because they can grow without limit. Ask for the rows you \
             need directly, with WHERE and GROUP BY.",
        ));
    }
    if let Some(e) = builder.size_err.take() {
        return Err(e);
    }

    // Per scope, innermost first.
    let mut used = BTreeSet::new();
    for sid in (0..builder.scopes.len()).rev() {
        for (_, src) in &builder.scopes[sid].sources {
            if let scopes::Src::Table(t) = src {
                if !tables.contains_key(t) {
                    return Err(refused(
                        "unknown_table",
                        format!("There is no catalogued table named {t}."),
                    ));
                }
                used.insert(t.clone());
            }
        }
        scopes::check_scope_columns(&builder.scopes, sid, tables)?;
        let reached = scopes::reachable(&builder.scopes, sid, tables, &mut HashSet::new());
        scopes::check_pairs(&reached, &catalogue.joins)?;
    }
    let everywhere: BTreeSet<String> = builder
        .table_refs
        .iter()
        .filter_map(|(p, _)| p.last().map(|n| n.to_lowercase()))
        .filter(|n| tables.contains_key(n))
        .collect();
    scopes::check_pairs(&everywhere, &catalogue.joins)?;
    let _ = root;

    let limit = apply_limit(query, max_rows)?;
    let generated = statements[0].to_string();
    require_single_select(&parse(&generated)?)?;
    Ok(GuardedQuery {
        sql: generated,
        tables: used,
        limit,
    })
}

fn number(n: u64) -> Expr {
    Expr::value(Value::Number(n.to_string(), false))
}

/// Clamp the outer LIMIT to `max_rows`, or add one; returns the limit that will apply.
fn apply_limit(
    query: &mut sqlparser::ast::Query,
    max_rows: Option<u64>,
) -> Result<Option<u64>, SqlRefused> {
    match &mut query.limit_clause {
        None => {
            let Some(m) = max_rows else { return Ok(None) };
            query.limit_clause = Some(LimitClause::LimitOffset {
                limit: Some(number(m)),
                offset: None,
                limit_by: vec![],
            });
            Ok(Some(m))
        }
        Some(LimitClause::LimitOffset { limit, offset, .. }) => {
            if let Some(o) = offset {
                if nodes::literal_u64(&o.value).is_none() {
                    return Err(refused("bad_limit", "OFFSET takes a whole number."));
                }
            }
            match limit {
                None => {
                    let Some(m) = max_rows else { return Ok(None) };
                    *limit = Some(number(m));
                    Ok(Some(m))
                }
                Some(l) => {
                    let value = nodes::literal_u64(l)
                        .ok_or_else(|| refused("bad_limit", "LIMIT takes a whole number."))?;
                    let effective = max_rows.map_or(value, |m| value.min(m));
                    *l = number(effective);
                    Ok(Some(effective))
                }
            }
        }
        Some(LimitClause::OffsetCommaLimit { .. }) => Err(refused(
            "bad_limit",
            "Use a plain LIMIT with a whole number of rows.",
        )),
    }
}
