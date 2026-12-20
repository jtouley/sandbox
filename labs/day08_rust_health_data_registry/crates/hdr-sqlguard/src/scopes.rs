//! Phases 2 to 4: scopes (sqlglot's `traverse_scope`, rebuilt), the output-size bound (`_check_output_size`),
//! sources and columns (`_check_scope_sources`, `_check_columns`) and declared joins (`_check_joins`).

use std::collections::{BTreeSet, HashMap, HashSet};

use sqlparser::ast::{
    Distinct, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr,
    JoinConstraint, JoinOperator, LimitClause, NamedWindowExpr, OrderByKind, Query, Select,
    SelectItem, SelectItemQualifiedWildcardKind, SetExpr, TableFactor, TableWithJoins, WindowSpec,
    WindowType,
};

use crate::names;
use crate::nodes::{literal_u64, object_idents, string_literal, MAX_PAD_LENGTH};
use crate::{refused, SqlRefused, Tables, UNBOUNDED_MESSAGE};

pub const MAX_GROWTH: u64 = 256;
pub const SPLIT_GROWTH: u64 = 16;
pub const TOO_LARGE: &str =
    "This query could build text or lists too large to answer safely. Join fewer values \
    together (||, concat, replace, lists), or return the parts as separate columns.";

#[derive(Debug, Clone)]
pub enum Src {
    Table(String),
    Scope(usize),
}

#[derive(Debug, Clone)]
pub struct Col {
    pub qualifier: Option<String>,
    pub name: String,
    pub star: bool,
}

#[derive(Debug, Default)]
pub struct Scope {
    pub parent: Option<usize>,
    pub sources: Vec<(String, Src)>,
    pub children: Vec<usize>,
    pub aliases: HashSet<String>,
    pub columns: Vec<Col>,
    pub set_op: bool,
    pub is_subquery: bool,
    pub out_size: u64,
}

pub struct Builder {
    pub scopes: Vec<Scope>,
    frames: Vec<HashMap<String, usize>>,
    /// The first size problem met; reported before any column or join problem, as in the Python.
    pub size_err: Option<SqlRefused>,
    /// Every table reference: its name parts, and whether it carries options (sampling, hints, versions).
    pub table_refs: Vec<(Vec<String>, bool)>,
    /// Every WITH name in the query.
    pub cte_names: Vec<String>,
}

fn lower(s: &str) -> String {
    s.to_lowercase()
}

impl Default for Builder {
    fn default() -> Self {
        Self::new()
    }
}

impl Builder {
    pub fn new() -> Self {
        Self {
            scopes: Vec::new(),
            frames: Vec::new(),
            size_err: None,
            table_refs: Vec::new(),
            cte_names: Vec::new(),
        }
    }

    fn size_problem(&mut self, e: SqlRefused) {
        if self.size_err.is_none() {
            self.size_err = Some(e);
        }
    }

    fn new_scope(&mut self, parent: Option<usize>, is_subquery: bool) -> usize {
        self.scopes.push(Scope {
            parent,
            is_subquery,
            ..Scope::default()
        });
        self.scopes.len() - 1
    }

    pub fn query(&mut self, q: &Query, parent: Option<usize>, is_subquery: bool) -> usize {
        let sid = self.new_scope(parent, is_subquery);
        self.frames.push(HashMap::new());
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                self.cte_names.push(lower(&cte.alias.name.value));
                let cid = self.query(&cte.query, parent, false);
                self.frames
                    .last_mut()
                    .expect("frame")
                    .insert(lower(&cte.alias.name.value), cid);
            }
        }
        let select_body = self.set_expr_into(&q.body, sid);
        if let (Some(ob), true) = (&q.order_by, select_body) {
            if let OrderByKind::Expressions(es) = &ob.kind {
                for o in es {
                    self.expr(&o.expr, sid);
                }
            }
        }
        if let Some(LimitClause::LimitOffset { limit, offset, .. }) = &q.limit_clause {
            if let Some(l) = limit {
                self.expr(l, sid);
            }
            if let Some(o) = offset {
                self.expr(&o.value, sid);
            }
        }
        self.frames.pop();
        sid
    }

    /// Fill scope `sid` from a query body; true when the body is a plain SELECT (its ORDER BY reads its columns).
    fn set_expr_into(&mut self, s: &SetExpr, sid: usize) -> bool {
        match s {
            SetExpr::Select(sel) => {
                self.select(sel, sid);
                true
            }
            SetExpr::Query(q) => {
                let c = self.query(q, Some(sid), false);
                self.scopes[sid].children.push(c);
                self.scopes[sid].set_op = true;
                self.scopes[sid].out_size = self.scopes[c].out_size;
                false
            }
            SetExpr::SetOperation { left, right, .. } => {
                self.scopes[sid].set_op = true;
                let mut out = 0;
                for branch in [left, right] {
                    let c = self.new_scope(Some(sid), false);
                    self.set_expr_into(branch, c);
                    self.scopes[sid].children.push(c);
                    out = out.max(self.scopes[c].out_size);
                }
                self.scopes[sid].out_size = out;
                false
            }
            _ => false, // refused by the node check
        }
    }

    fn resolve_cte(&self, name: &str) -> Option<usize> {
        self.frames.iter().rev().find_map(|f| f.get(name).copied())
    }

    fn factor(&mut self, t: &TableFactor, sid: usize) {
        match t {
            TableFactor::Table {
                name,
                alias,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
                sample,
                index_directives,
                inheritance,
                ..
            } => {
                let parts = object_idents(name).unwrap_or_default();
                let extras = !with_hints.is_empty()
                    || version.is_some()
                    || *with_ordinality
                    || !partitions.is_empty()
                    || json_path.is_some()
                    || sample.is_some()
                    || !index_directives.is_empty()
                    || inheritance.is_some();
                self.table_refs
                    .push((parts.iter().map(|i| i.value.clone()).collect(), extras));
                let tname = parts.last().map(|i| lower(&i.value)).unwrap_or_default();
                let alias_name = alias
                    .as_ref()
                    .map_or_else(|| tname.clone(), |a| lower(&a.name.value));
                let src = match self.resolve_cte(&tname) {
                    Some(c) if parts.len() == 1 => Src::Scope(c),
                    _ => Src::Table(tname),
                };
                self.scopes[sid].sources.push((alias_name, src));
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                let c = self.query(subquery, Some(sid), false);
                let alias_name = alias
                    .as_ref()
                    .map(|a| lower(&a.name.value))
                    .unwrap_or_default();
                self.scopes[sid].sources.push((alias_name, Src::Scope(c)));
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.table_with_joins(table_with_joins, sid),
            _ => {}
        }
    }

    fn table_with_joins(&mut self, t: &TableWithJoins, sid: usize) {
        self.factor(&t.relation, sid);
        for j in &t.joins {
            self.factor(&j.relation, sid);
            let c = match &j.join_operator {
                JoinOperator::Join(c)
                | JoinOperator::Inner(c)
                | JoinOperator::Left(c)
                | JoinOperator::LeftOuter(c)
                | JoinOperator::Right(c)
                | JoinOperator::RightOuter(c)
                | JoinOperator::FullOuter(c)
                | JoinOperator::CrossJoin(c)
                | JoinOperator::Semi(c)
                | JoinOperator::LeftSemi(c)
                | JoinOperator::Anti(c)
                | JoinOperator::LeftAnti(c) => c,
                _ => continue,
            };
            match c {
                JoinConstraint::On(e) => {
                    self.expr(e, sid);
                }
                JoinConstraint::Using(cols) => {
                    for col in cols {
                        if let Some(ids) = object_idents(col) {
                            if let Some(last) = ids.last() {
                                self.scopes[sid].columns.push(Col {
                                    qualifier: None,
                                    name: lower(&last.value),
                                    star: false,
                                });
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    fn select(&mut self, s: &Select, sid: usize) {
        for t in &s.from {
            self.table_with_joins(t, sid);
        }
        if let Some(Distinct::On(es)) = &s.distinct {
            for e in es {
                self.expr(e, sid);
            }
        }
        let mut out = 0;
        for item in &s.projection {
            let size = match item {
                SelectItem::UnnamedExpr(e) => self.expr(e, sid),
                SelectItem::ExprWithAlias { expr, alias } => {
                    self.scopes[sid].aliases.insert(lower(&alias.value));
                    self.expr(expr, sid)
                }
                SelectItem::Wildcard(o) => {
                    if let Some(rep) = &o.opt_replace {
                        for r in &rep.items {
                            self.expr(&r.expr, sid);
                        }
                    }
                    self.scopes[sid].columns.push(Col {
                        qualifier: None,
                        name: String::new(),
                        star: true,
                    });
                    self.column_size(sid, "")
                }
                SelectItem::QualifiedWildcard(kind, _) => match kind {
                    SelectItemQualifiedWildcardKind::ObjectName(n) => {
                        let q = object_idents(n).and_then(|v| v.last().map(|i| lower(&i.value)));
                        self.scopes[sid].columns.push(Col {
                            qualifier: q.clone(),
                            name: String::new(),
                            star: true,
                        });
                        self.column_size(sid, q.as_deref().unwrap_or(""))
                    }
                    SelectItemQualifiedWildcardKind::Expr(e) => self.expr(e, sid),
                },
                SelectItem::ExprWithAliases { .. } => 0,
            };
            out = out.max(size);
        }
        self.scopes[sid].out_size = out;
        if let Some(w) = &s.selection {
            self.expr(w, sid);
        }
        if let GroupByExpr::Expressions(es, _) = &s.group_by {
            for e in es {
                self.expr(e, sid);
            }
        }
        if let Some(h) = &s.having {
            self.expr(h, sid);
        }
        for w in &s.named_window {
            if let NamedWindowExpr::WindowSpec(spec) = &w.1 {
                self.window(spec, sid);
            }
        }
        if let Some(q) = &s.qualify {
            self.expr(q, sid);
        }
    }

    fn window(&mut self, spec: &WindowSpec, sid: usize) {
        for e in &spec.partition_by {
            self.expr(e, sid);
        }
        for o in &spec.order_by {
            self.expr(&o.expr, sid);
        }
    }

    /// The size of a column read from the CTEs and derived tables in reach (1 for a catalogued table).
    fn column_size(&self, sid: usize, qualifier: &str) -> u64 {
        let mut found = 1;
        let mut cur = Some(sid);
        while let Some(s) = cur {
            for (name, src) in &self.scopes[s].sources {
                if let Src::Scope(c) = src {
                    if qualifier.is_empty() || name == qualifier {
                        found = found.max(self.scopes[*c].out_size);
                    }
                }
            }
            cur = if self.scopes[s].is_subquery {
                self.scopes[s].parent
            } else {
                None
            };
        }
        found
    }

    fn subquery(&mut self, q: &Query, sid: usize) -> u64 {
        let c = self.query(q, Some(sid), true);
        self.scopes[sid].children.push(c);
        self.scopes[c].out_size
    }

    fn checked(&mut self, size: u64) -> u64 {
        if size > MAX_GROWTH {
            self.size_problem(refused("too_large", TOO_LARGE));
        }
        size
    }

    fn column(&mut self, sid: usize, qualifier: Option<String>, name: String) -> u64 {
        let size = self.column_size(sid, qualifier.as_deref().unwrap_or(""));
        self.scopes[sid].columns.push(Col {
            qualifier,
            name,
            star: false,
        });
        size
    }

    /// Walk one expression in scope `sid`: record its columns, open scopes for its subqueries, and return how
    /// large its value can be, in units of the largest table cell (`_node_size`).
    pub fn expr(&mut self, e: &Expr, sid: usize) -> u64 {
        let size = match e {
            Expr::Identifier(id) => self.column(sid, None, lower(&id.value)),
            Expr::CompoundIdentifier(ids) => {
                let n = ids.len();
                let qualifier = if n >= 2 {
                    Some(lower(&ids[n - 2].value))
                } else {
                    None
                };
                self.column(sid, qualifier, lower(&ids[n - 1].value))
            }
            Expr::Wildcard(_) => self.column_size(sid, ""),
            Expr::QualifiedWildcard(..) => 1,
            Expr::Value(_) | Expr::TypedString(_) => 0,
            Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => self.subquery(q, sid),
            Expr::In { expr, target, .. } => {
                let a = self.expr(expr, sid);
                let b = match target {
                    sqlparser::ast::InTarget::List(xs) => {
                        xs.iter().map(|x| self.expr(x, sid)).max().unwrap_or(0)
                    }
                    sqlparser::ast::InTarget::Subquery(q) => self.subquery(q, sid),
                    _ => 0,
                };
                a.max(b)
            }
            Expr::BinaryOp { left, op, right } => {
                let (a, b) = (self.expr(left, sid), self.expr(right, sid));
                if matches!(op, sqlparser::ast::BinaryOperator::StringConcat) {
                    a + b
                } else {
                    a.max(b)
                }
            }
            Expr::Array(a) => a.elem.iter().map(|x| self.expr(x, sid)).sum(),
            Expr::Struct { values, .. } => values.iter().map(|x| self.expr(x, sid)).sum(),
            Expr::Dictionary(fields) => fields.iter().map(|f| self.expr(&f.value, sid)).sum(),
            Expr::Function(f) => self.function(f, sid),
            other => {
                let kids = children(other);
                kids.into_iter()
                    .map(|x| self.expr(x, sid))
                    .max()
                    .unwrap_or(0)
            }
        };
        self.checked(size)
    }

    fn function(&mut self, f: &Function, sid: usize) -> u64 {
        let name = object_idents(&f.name)
            .and_then(|v| v.last().map(|i| lower(&i.value)))
            .unwrap_or_default();
        if let Some(WindowType::WindowSpec(spec)) = &f.over {
            self.window(spec, sid);
        }
        if let Some(filter) = &f.filter {
            self.expr(filter, sid);
        }
        let args: Vec<&Expr> = match &f.args {
            FunctionArguments::List(list) => {
                for c in &list.clauses {
                    if let sqlparser::ast::FunctionArgumentClause::OrderBy(os) = c {
                        for o in os {
                            self.expr(&o.expr, sid);
                        }
                    }
                }
                list.args
                    .iter()
                    .filter_map(|a| match a {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(x))
                        | FunctionArg::Named {
                            arg: FunctionArgExpr::Expr(x),
                            ..
                        } => Some(x),
                        _ => None,
                    })
                    .collect()
            }
            _ => Vec::new(),
        };
        let star_arg = matches!(&f.args, FunctionArguments::List(l) if l.args.iter().any(|a| matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Wildcard))));
        // _check_shape: constructs whose growth the size model can't see.
        match name.as_str() {
            "lpad" | "rpad" => {
                let ok = args
                    .get(1)
                    .and_then(|x| literal_u64(x))
                    .is_some_and(|n| n <= MAX_PAD_LENGTH);
                if !ok {
                    self.size_problem(refused(
                        "too_large",
                        format!(
                            "lpad and rpad can make text at most {MAX_PAD_LENGTH} characters long here: give the length \
                             as a whole number up to {MAX_PAD_LENGTH}."
                        ),
                    ));
                }
            }
            "min" | "max" | "arg_max" | "argmax" | "arg_min" | "argmin" | "max_by" | "min_by" => {
                let count_arg = if name.starts_with("arg") || name.ends_with("_by") {
                    2
                } else {
                    1
                };
                if args.len() > count_arg {
                    self.size_problem(refused("too_large", UNBOUNDED_MESSAGE));
                }
            }
            "strftime" if args.get(1).and_then(|x| string_literal(x)).is_none() => {
                self.size_problem(refused(
                    "too_large",
                    "In strftime(), write the format as quoted text, such as '%Y-%m-%d'.",
                ));
            }
            _ => {}
        }
        let sizes: Vec<u64> = args.iter().map(|x| self.expr(x, sid)).collect();
        let first = sizes.first().copied().unwrap_or(0);
        match name.as_str() {
            "concat" | "list_value" | "struct_pack" => sizes.iter().sum(),
            "concat_ws" => {
                let sep = first;
                let values = &sizes[sizes.len().min(1)..];
                values.iter().sum::<u64>() + sep * (values.len().saturating_sub(1) as u64)
            }
            "replace" | "regexp_replace" => {
                let replacement = args
                    .get(2)
                    .and_then(|x| string_literal(x))
                    .map(|s| s.chars().count() as u64);
                match replacement {
                    None => {
                        self.size_problem(refused(
                            "too_large",
                            "In replace() and regexp_replace(), write the replacement as quoted text, such as ' ' or '-'.",
                        ));
                        0
                    }
                    Some(r) => {
                        let search = args
                            .get(1)
                            .and_then(|x| string_literal(x))
                            .map(|s| s.chars().count() as u64);
                        let factor = match (name.as_str(), search) {
                            ("replace", Some(s)) if s > 0 => std::cmp::max(1, r.div_ceil(s)),
                            _ => r + 1,
                        };
                        first * factor
                    }
                }
            }
            n if names::SPLITTERS.contains(&n) => first * SPLIT_GROWTH,
            _ => {
                let m = sizes.into_iter().max().unwrap_or(0);
                if star_arg {
                    m.max(self.column_size(sid, ""))
                } else {
                    m
                }
            }
        }
    }
}

/// The sub-expressions of an expression the size model treats as "no larger than its largest input".
fn children(e: &Expr) -> Vec<&Expr> {
    match e {
        Expr::IsFalse(x)
        | Expr::IsNotFalse(x)
        | Expr::IsTrue(x)
        | Expr::IsNotTrue(x)
        | Expr::IsNull(x)
        | Expr::IsNotNull(x)
        | Expr::IsUnknown(x)
        | Expr::IsNotUnknown(x)
        | Expr::Nested(x) => vec![x],
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => vec![a, b],
        Expr::Between {
            expr, low, high, ..
        } => vec![expr, low, high],
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => vec![expr, pattern],
        Expr::SimilarTo { expr, pattern, .. } | Expr::RLike { expr, pattern, .. } => {
            vec![expr, pattern]
        }
        Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => vec![left, right],
        Expr::UnaryOp { expr, .. } | Expr::Cast { expr, .. } => vec![expr],
        Expr::Extract { expr, .. } | Expr::Ceil { expr, .. } | Expr::Floor { expr, .. } => {
            vec![expr]
        }
        Expr::Position { expr, r#in } => vec![expr, r#in],
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let mut v: Vec<&Expr> = vec![expr];
            v.extend(substring_from.as_deref());
            v.extend(substring_for.as_deref());
            v
        }
        Expr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            let mut v: Vec<&Expr> = vec![expr];
            v.extend(trim_what.as_deref());
            v.extend(trim_characters.iter().flatten());
            v
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let mut v: Vec<&Expr> = Vec::new();
            v.extend(operand.as_deref());
            for c in conditions {
                v.push(&c.condition);
                v.push(&c.result);
            }
            v.extend(else_result.as_deref());
            v
        }
        Expr::Tuple(xs) => xs.iter().collect(),
        Expr::Interval(i) => vec![&i.value],
        Expr::CompoundFieldAccess { root, access_chain } => {
            let mut v: Vec<&Expr> = vec![root];
            for a in access_chain {
                if let sqlparser::ast::AccessExpr::Subscript(sqlparser::ast::Subscript::Index {
                    index,
                }) = a
                {
                    v.push(index);
                }
            }
            v
        }
        _ => Vec::new(),
    }
}

// ------------------------------------------------------------------------------------------ per-scope checks

fn resolve_qualifier<'b>(
    scopes: &'b [Scope],
    mut cur: Option<usize>,
    qualifier: &str,
) -> Option<&'b Src> {
    while let Some(s) = cur {
        if let Some((_, src)) = scopes[s].sources.iter().find(|(n, _)| n == qualifier) {
            return Some(src);
        }
        cur = scopes[s].parent;
    }
    None
}

fn unqualified_known(scopes: &[Scope], sid: usize, name: &str, tables: &Tables) -> bool {
    let mut cur = Some(sid);
    while let Some(s) = cur {
        let sc = &scopes[s];
        if sc.aliases.contains(name) {
            return true;
        }
        if sc
            .sources
            .iter()
            .any(|(_, src)| matches!(src, Src::Scope(_)))
        {
            return true;
        }
        if sc.sources.iter().any(|(_, src)| matches!(src, Src::Table(t) if tables.get(t).is_some_and(|c| c.contains(name)))) {
            return true;
        }
        cur = sc.parent;
    }
    false
}

fn columns_in_reach(scopes: &[Scope], sid: usize, tables: &Tables) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut cur = Some(sid);
    while let Some(s) = cur {
        for (_, src) in &scopes[s].sources {
            if let Src::Table(t) = src {
                if let Some(cols) = tables.get(t) {
                    out.extend(cols.iter().cloned());
                }
            }
        }
        cur = scopes[s].parent;
    }
    out
}

/// The table's own columns closest to a name that isn't one, as a hint (a containment match; the Python also
/// uses difflib's ratio, so its hint can name one or two more columns).
fn closest(name: &str, known: &BTreeSet<String>) -> String {
    let close: Vec<&str> = known
        .iter()
        .filter(|c| c.contains(name) || name.contains(c.as_str()))
        .take(3)
        .map(String::as_str)
        .collect();
    if close.is_empty() {
        String::new()
    } else {
        format!(" Columns with a close name: {}.", close.join(", "))
    }
}

pub fn check_scope_columns(
    scopes: &[Scope],
    sid: usize,
    tables: &Tables,
) -> Result<(), SqlRefused> {
    let sc = &scopes[sid];
    if sc.set_op {
        return Ok(());
    }
    for col in &sc.columns {
        if let Some(q) = &col.qualifier {
            match resolve_qualifier(scopes, Some(sid), q) {
                None => {
                    return Err(refused(
                        "unknown_column",
                        format!("There is no table or alias named {q} in this query."),
                    ));
                }
                Some(Src::Table(t)) if !col.star => {
                    let known: BTreeSet<String> = tables
                        .get(t)
                        .map(|c| c.iter().cloned().collect())
                        .unwrap_or_default();
                    if !known.contains(&col.name) {
                        return Err(refused(
                            "unknown_column",
                            format!(
                                "The table {t} has no column named {}.{}",
                                col.name,
                                closest(&col.name, &known)
                            ),
                        ));
                    }
                }
                _ => {}
            }
            continue;
        }
        if col.star {
            continue;
        }
        if !unqualified_known(scopes, sid, &col.name, tables) {
            let known = columns_in_reach(scopes, sid, tables);
            return Err(refused(
                "unknown_column",
                format!(
                    "There is no column named {} in the tables this query reads.{}",
                    col.name,
                    closest(&col.name, &known)
                ),
            ));
        }
    }
    Ok(())
}

pub fn reachable(
    scopes: &[Scope],
    sid: usize,
    tables: &Tables,
    seen: &mut HashSet<usize>,
) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    if !seen.insert(sid) {
        return found;
    }
    for (_, src) in &scopes[sid].sources {
        match src {
            Src::Table(t) if tables.contains_key(t) => {
                found.insert(t.clone());
            }
            Src::Table(_) => {}
            Src::Scope(c) => found.extend(reachable(scopes, *c, tables, seen)),
        }
    }
    for c in &scopes[sid].children {
        found.extend(reachable(scopes, *c, tables, seen));
    }
    found
}

pub fn check_pairs(
    names: &BTreeSet<String>,
    joins: &HashSet<(String, String)>,
) -> Result<(), SqlRefused> {
    let v: Vec<&String> = names.iter().collect();
    for (i, a) in v.iter().enumerate() {
        for b in &v[i + 1..] {
            if !joins.contains(&((*a).clone(), (*b).clone())) {
                return Err(refused(
                    "undeclared_join",
                    format!(
                        "The tables {a} and {b} can't be combined: their contracts don't declare a join between them, \
                         so rows may not line up. Query each one on its own."
                    ),
                ));
            }
        }
    }
    Ok(())
}
