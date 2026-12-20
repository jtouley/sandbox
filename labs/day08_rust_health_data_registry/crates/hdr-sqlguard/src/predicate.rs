//! `registry.check_predicate`: a reviewed predicate (a contract's totalRows, a metric's filters) may only
//! compare contract columns with literals. These strings are spliced into SQL, so they get the same suspicion
//! as user SQL: one boolean expression, no subqueries, no table references, only contract columns and a few
//! string functions. The parsed expression is also what the read path evaluates (`hdr-query`).

use std::collections::HashSet;

use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Value};
use sqlparser::dialect::DuckDbDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use crate::nodes::object_idents;

pub const PREDICATE_FUNCS: &[&str] = &[
    "lower",
    "upper",
    "trim",
    "coalesce",
    "starts_with",
    "ends_with",
    "contains",
    "length",
];

/// Parse one boolean expression, refusing trailing text (`a = 1; DROP ...`).
pub fn parse_predicate(sql: &str) -> Result<Expr, String> {
    let mut p = Parser::new(&DuckDbDialect {})
        .try_with_sql(sql)
        .map_err(|e| e.to_string())?;
    let e = p.parse_expr().map_err(|e| e.to_string())?;
    if p.peek_token().token != Token::EOF {
        return Err("text after the predicate".into());
    }
    Ok(e)
}

/// Check a predicate against the contract's columns; the error is the reason, in the Python's words.
pub fn check_predicate(sql: &str, columns: &HashSet<String>, wh: &str) -> Result<Expr, String> {
    let tree =
        parse_predicate(sql).map_err(|e| format!("{wh}: not a valid predicate: {sql:?} ({e})"))?;
    walk(&tree, columns, wh, sql)?;
    Ok(tree)
}

fn walk(e: &Expr, columns: &HashSet<String>, wh: &str, sql: &str) -> Result<(), String> {
    let rec = |x: &Expr| walk(x, columns, wh, sql);
    match e {
        Expr::Identifier(id) => {
            if !columns.contains(&id.value) {
                return Err(format!(
                    "{wh}: predicate names unknown column {:?}",
                    id.value
                ));
            }
            Ok(())
        }
        Expr::CompoundIdentifier(ids) => Err(format!(
            "{wh}: predicate names unknown column {:?}",
            ids.iter()
                .map(|i| i.value.as_str())
                .collect::<Vec<_>>()
                .join(".")
        )),
        Expr::Subquery(_) | Expr::Exists { .. } => {
            Err(format!("{wh}: predicate may not contain Subquery: {sql:?}"))
        }
        Expr::In { expr, target, .. } => {
            rec(expr)?;
            match target {
                sqlparser::ast::InTarget::List(xs) => xs.iter().try_for_each(rec),
                _ => Err(format!("{wh}: predicate may not contain Subquery: {sql:?}")),
            }
        }
        Expr::Value(v) => match v.value {
            Value::Placeholder(_) => Err(format!(
                "{wh}: predicate may not contain Placeholder: {sql:?}"
            )),
            _ => Ok(()),
        },
        Expr::Function(f) => {
            let name = object_idents(&f.name)
                .filter(|v| v.len() == 1)
                .map(|v| v[0].value.to_lowercase())
                .ok_or_else(|| format!("{wh}: predicate calls unknown function"))?;
            if !PREDICATE_FUNCS.contains(&name.as_str()) {
                return Err(format!("{wh}: predicate function {name:?} is not allowed"));
            }
            if let FunctionArguments::List(list) = &f.args {
                for a in &list.args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) = a {
                        rec(x)?;
                    } else {
                        return Err(format!("{wh}: predicate function {name:?} is not allowed"));
                    }
                }
            }
            Ok(())
        }
        Expr::BinaryOp { left, right, .. } => {
            rec(left)?;
            rec(right)
        }
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNotFalse(expr)
        | Expr::Cast { expr, .. } => rec(expr),
        Expr::Between {
            expr, low, high, ..
        } => {
            rec(expr)?;
            rec(low)?;
            rec(high)
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            rec(expr)?;
            rec(pattern)
        }
        Expr::Trim {
            expr, trim_what, ..
        } => {
            rec(expr)?;
            trim_what.as_deref().map_or(Ok(()), rec)
        }
        Expr::TypedString(_) => Ok(()),
        other => Err(format!(
            "{wh}: predicate may not contain {}: {sql:?}",
            kind(other)
        )),
    }
}

fn kind(e: &Expr) -> &'static str {
    match e {
        Expr::Case { .. } => "Case",
        _ => "this expression",
    }
}

/// registry.label_key: a label compared ignoring case, edge whitespace and dots (U.S. RESIDENTS = US RESIDENTS).
pub fn label_key(text: &str) -> String {
    text.trim_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r'])
        .to_uppercase()
        .replace('.', "")
}

fn bare(mut e: &Expr) -> &Expr {
    loop {
        match e {
            Expr::Nested(x) => e = x,
            Expr::Trim {
                expr,
                trim_what: None,
                ..
            } => e = expr,
            Expr::Function(f) => {
                let name = object_idents(&f.name)
                    .filter(|v| v.len() == 1)
                    .map(|v| v[0].value.to_lowercase());
                let arg = match &f.args {
                    FunctionArguments::List(l) if l.args.len() == 1 => match &l.args[0] {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => Some(x),
                        _ => None,
                    },
                    _ => None,
                };
                match (name.as_deref(), arg) {
                    (Some("lower" | "upper" | "trim"), Some(x)) => e = x,
                    _ => return e,
                }
            }
            _ => return e,
        }
    }
}

fn conjuncts<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    match e {
        Expr::Nested(x) => conjuncts(x, out),
        Expr::BinaryOp {
            left,
            op: sqlparser::ast::BinaryOperator::And,
            right,
        } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        other => out.push(other),
    }
}

fn literal_text(e: &Expr) -> Option<String> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => Some(s.clone()),
            Value::Number(n, _) => Some(n.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// sql_guard.pinned_columns over unqualified columns: the columns a condition fixes to one value, casefolded.
/// `column = 'literal'` (the column may be wrapped in lower, upper or trim), or `column IN (...)` of one label
/// spelled several ways, joined by AND. Anything under OR or NOT pins nothing.
pub fn pinned_columns(e: &Expr) -> HashSet<String> {
    let mut parts = Vec::new();
    conjuncts(e, &mut parts);
    let mut out = HashSet::new();
    for c in parts {
        let pair: [&Expr; 2] = match c {
            Expr::BinaryOp {
                left,
                op: sqlparser::ast::BinaryOperator::Eq,
                right,
            } => [bare(left), bare(right)],
            Expr::In {
                expr,
                target: sqlparser::ast::InTarget::List(values),
                negated: false,
                ..
            } if !values.is_empty() => {
                let texts: Option<Vec<String>> = values.iter().map(literal_text).collect();
                let Some(texts) = texts else { continue };
                let keys: HashSet<String> = texts.iter().map(|t| label_key(t)).collect();
                if keys.len() != 1 {
                    continue;
                }
                [bare(expr), &values[0]]
            }
            _ => continue,
        };
        let cols: Vec<&str> = pair
            .iter()
            .filter_map(|x| match x {
                Expr::Identifier(i) => Some(i.value.as_str()),
                _ => None,
            })
            .collect();
        if cols.len() == 1 && pair.iter().any(|x| literal_text(x).is_some()) {
            out.insert(cols[0].to_lowercase());
        }
    }
    out
}

/// Every unqualified column a predicate reads, casefolded.
pub fn columns_read(e: &Expr) -> HashSet<String> {
    use sqlparser::ast::Visit;
    use std::ops::ControlFlow;
    struct V(HashSet<String>);
    impl sqlparser::ast::Visitor for V {
        type Break = ();
        fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            if let Expr::Identifier(i) = e {
                self.0.insert(i.value.to_lowercase());
            }
            ControlFlow::Continue(())
        }
    }
    let mut v = V(HashSet::new());
    let _ = e.visit(&mut v);
    v.0
}
