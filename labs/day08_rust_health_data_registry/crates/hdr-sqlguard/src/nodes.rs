//! Phase 1, `_check_nodes`: fail closed. Every construct is matched by name; anything this module does not
//! know (a new statement, clause, operator or expression kind) falls into a wildcard arm and is refused.

use sqlparser::ast::{
    BinaryOperator, CastKind, Distinct, Expr, Function, FunctionArg, FunctionArgExpr,
    FunctionArgumentClause, FunctionArguments, GroupByExpr, Ident, JoinConstraint, JoinOperator,
    LimitClause, NamedWindowExpr, ObjectName, ObjectNamePart, OrderBy, OrderByKind, Query, Select,
    SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator, TableFactor, TableWithJoins,
    UnaryOperator, Value, WildcardAdditionalOptions, WindowSpec, WindowType,
};

use crate::names::{self, is_allowed_function, looks_like_function};
use crate::{refused, SqlRefused, READ_ONLY, UNBOUNDED_MESSAGE};

pub const MAX_PAD_LENGTH: u64 = 1_000;
const NAME_SHOWN: usize = 40;

pub struct NodeCheck {
    pub nodes: usize,
}

type R = Result<(), SqlRefused>;

fn construct(what: &str) -> SqlRefused {
    refused(
        "forbidden_construct",
        format!("This part of the query is not supported: {what}."),
    )
}

pub fn ident_name(id: &Ident) -> String {
    id.value.to_lowercase()
}

/// A bare name may not read like a statement or, where the query gives it as a name, like a function.
pub fn check_ident(id: &Ident, definition: bool) -> R {
    if id.quote_style.is_some() {
        return Ok(()); // a quoted name stays quoted in the SQL that runs
    }
    let key = ident_name(id);
    if names::STATEMENT_WORDS.contains(&key.as_str()) {
        return Err(refused(
            "forbidden_construct",
            format!(
                "{} can't be used as a name here: choose another name for the column or table.",
                id.value
            ),
        ));
    }
    if definition && looks_like_function(&id.value) {
        let shown: String = id.value.chars().take(NAME_SHOWN).collect();
        return Err(refused(
            "forbidden_construct",
            format!(
                "{shown} looks like the name of a function, so it can't name a column, table, window or WITH part: \
                 choose another name, or put it in double quotes (\"{shown}\")."
            ),
        ));
    }
    Ok(())
}

pub fn object_idents(name: &ObjectName) -> Option<Vec<&Ident>> {
    name.0
        .iter()
        .map(|p| match p {
            ObjectNamePart::Identifier(i) => Some(i),
            ObjectNamePart::Function(_) => None,
        })
        .collect()
}

pub fn literal_u64(e: &Expr) -> Option<u64> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) if n.chars().all(|c| c.is_ascii_digit()) => n.parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

pub fn string_literal(e: &Expr) -> Option<&str> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => Some(s),
            _ => None,
        },
        _ => None,
    }
}

impl NodeCheck {
    fn tick(&mut self) {
        self.nodes += 1;
    }

    pub fn query(&mut self, q: &Query) -> R {
        self.tick();
        if q.fetch.is_some() {
            return Err(refused(
                "bad_limit",
                "Use a plain LIMIT with a whole number of rows.",
            ));
        }
        if !q.locks.is_empty() || q.for_clause.is_some() {
            return Err(construct("FOR"));
        }
        if q.settings.is_some() || q.format_clause.is_some() || !q.pipe_operators.is_empty() {
            return Err(construct("SETTINGS"));
        }
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                check_ident(&cte.alias.name, true)?;
                for c in &cte.alias.columns {
                    check_ident(&c.name, true)?;
                }
                if cte.from.is_some() || cte.materialized.is_some() {
                    return Err(construct("MATERIALIZED"));
                }
                self.query(&cte.query)?;
            }
        }
        self.set_expr(&q.body)?;
        if let Some(ob) = &q.order_by {
            self.order_by(ob)?;
        }
        if let Some(lc) = &q.limit_clause {
            match lc {
                LimitClause::LimitOffset {
                    limit,
                    offset,
                    limit_by,
                } => {
                    if !limit_by.is_empty() {
                        return Err(refused(
                            "bad_limit",
                            "Use a plain LIMIT with a whole number of rows.",
                        ));
                    }
                    if let Some(l) = limit {
                        self.expr(l)?;
                    }
                    if let Some(o) = offset {
                        self.expr(&o.value)?;
                    }
                }
                LimitClause::OffsetCommaLimit { .. } => {
                    return Err(refused(
                        "bad_limit",
                        "Use a plain LIMIT with a whole number of rows.",
                    ));
                }
            }
        }
        Ok(())
    }

    fn order_by(&mut self, ob: &OrderBy) -> R {
        if ob.interpolate.is_some() {
            return Err(construct("INTERPOLATE"));
        }
        if let OrderByKind::Expressions(es) = &ob.kind {
            for o in es {
                if o.with_fill.is_some() {
                    return Err(construct("WITH FILL"));
                }
                self.expr(&o.expr)?;
            }
        }
        Ok(())
    }

    pub fn set_expr(&mut self, s: &SetExpr) -> R {
        self.tick();
        match s {
            SetExpr::Select(sel) => self.select(sel),
            SetExpr::Query(q) => self.query(q),
            SetExpr::SetOperation {
                left, op, right, ..
            } => {
                match op {
                    SetOperator::Union | SetOperator::Intersect | SetOperator::Except => {}
                    _ => return Err(construct(&op.to_string())),
                }
                self.set_expr(left)?;
                self.set_expr(right)
            }
            SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) | SetExpr::Merge(_) => {
                Err(refused("not_select", READ_ONLY))
            }
            SetExpr::Values(_) => Err(construct("VALUES")),
            SetExpr::Table(_) => Err(construct("TABLE")),
        }
    }

    fn select(&mut self, s: &Select) -> R {
        if s.into.is_some() {
            // DuckDB's own parser has no SELECT ... INTO, so the Python refuses it before sqlglot sees it.
            return Err(refused("parse_error", "The query is not valid SQL."));
        }
        if s.top.is_some()
            || s.prewhere.is_some()
            || !s.lateral_views.is_empty()
            || !s.connect_by.is_empty()
            || !s.cluster_by.is_empty()
            || !s.distribute_by.is_empty()
            || !s.sort_by.is_empty()
            || s.value_table_mode.is_some()
            || s.exclude.is_some()
            || s.select_modifiers.is_some()
            || !s.optimizer_hints.is_empty()
        {
            return Err(construct("a clause DuckDB's SELECT does not have"));
        }
        if let Some(Distinct::On(es)) = &s.distinct {
            for e in es {
                self.expr(e)?;
            }
        }
        for item in &s.projection {
            self.select_item(item)?;
        }
        for t in &s.from {
            self.table_with_joins(t)?;
        }
        if let Some(w) = &s.selection {
            self.expr(w)?;
        }
        match &s.group_by {
            GroupByExpr::All(mods) if !mods.is_empty() => return Err(construct("ROLLUP")),
            GroupByExpr::Expressions(es, mods) => {
                if !mods.is_empty() {
                    return Err(construct("ROLLUP"));
                }
                for e in es {
                    self.expr(e)?;
                }
            }
            GroupByExpr::All(_) => {}
        }
        if let Some(h) = &s.having {
            self.expr(h)?;
        }
        for w in &s.named_window {
            check_ident(&w.0, true)?;
            match &w.1 {
                NamedWindowExpr::WindowSpec(spec) => self.window_spec(spec)?,
                NamedWindowExpr::NamedWindow(id) => check_ident(id, true)?,
            }
        }
        if let Some(q) = &s.qualify {
            self.expr(q)?;
        }
        Ok(())
    }

    fn wildcard_options(&mut self, o: &WildcardAdditionalOptions) -> R {
        if o.opt_ilike.is_some() || o.opt_rename.is_some() || o.opt_alias.is_some() {
            return Err(construct("STAR options"));
        }
        if let Some(rep) = &o.opt_replace {
            for item in &rep.items {
                self.expr(&item.expr)?;
                check_ident(&item.column_name, true)?;
            }
        }
        Ok(())
    }

    fn select_item(&mut self, item: &SelectItem) -> R {
        self.tick();
        match item {
            SelectItem::UnnamedExpr(e) => self.expr(e),
            SelectItem::ExprWithAlias { expr, alias } => {
                check_ident(alias, true)?;
                self.expr(expr)
            }
            SelectItem::QualifiedWildcard(kind, opts) => {
                if let SelectItemQualifiedWildcardKind::Expr(e) = kind {
                    self.expr(e)?;
                }
                self.wildcard_options(opts)
            }
            SelectItem::Wildcard(opts) => self.wildcard_options(opts),
            SelectItem::ExprWithAliases { .. } => Err(construct("ALIASES")),
        }
    }

    fn table_with_joins(&mut self, t: &TableWithJoins) -> R {
        self.table_factor(&t.relation)?;
        let mut previous = &t.relation;
        for j in &t.joins {
            self.tick();
            // sqlparser reads DuckDB's `a POSITIONAL JOIN b` as `a AS positional JOIN b`: a join with no ON.
            let positional = matches!(previous, TableFactor::Table { alias: Some(a), .. }
                if a.name.value.eq_ignore_ascii_case("positional") && a.name.quote_style.is_none());
            previous = &j.relation;
            self.table_factor(&j.relation)?;
            let constraint = match &j.join_operator {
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
                _ => return Err(construct("this kind of JOIN")),
            };
            match constraint {
                JoinConstraint::On(e) => self.expr(e)?,
                JoinConstraint::Using(cols) => {
                    for c in cols {
                        for id in object_idents(c).ok_or_else(|| construct("USING"))? {
                            check_ident(id, false)?;
                        }
                    }
                }
                JoinConstraint::Natural => {}
                // DuckDB, which the original's parser follows, needs ON or USING on every join but a CROSS JOIN.
                JoinConstraint::None
                    if !positional && !matches!(j.join_operator, JoinOperator::CrossJoin(_)) =>
                {
                    return Err(refused("parse_error", "The query is not valid SQL."));
                }
                JoinConstraint::None => {}
                JoinConstraint::UsingAlias(..) => return Err(construct("USING ... AS")),
            }
        }
        Ok(())
    }

    fn table_factor(&mut self, t: &TableFactor) -> R {
        self.tick();
        match t {
            TableFactor::Table { name, alias, args, .. } => {
                if args.is_some() && object_idents(name).is_some_and(|v| v.len() == 1 && ident_name(v[0]) == "unnest") {
                    return Err(refused("forbidden_function", "The function unnest() is not allowed here."));
                }
                if args.is_some() {
                    return Err(refused(
                        "table_function",
                        "Only catalogued tables can be read: table functions and file or web reads are not allowed.",
                    ));
                }
                for id in object_idents(name).ok_or_else(|| construct("TABLE"))? {
                    check_ident(id, false)?;
                }
                if let Some(a) = alias {
                    check_ident(&a.name, true)?;
                    for c in &a.columns {
                        check_ident(&c.name, true)?;
                    }
                }
                Ok(())
            }
            TableFactor::Derived { lateral, subquery, alias, sample } => {
                if *lateral || sample.is_some() {
                    return Err(construct("LATERAL"));
                }
                if let Some(a) = alias {
                    check_ident(&a.name, true)?;
                    for c in &a.columns {
                        check_ident(&c.name, true)?;
                    }
                }
                self.query(subquery)
            }
            TableFactor::NestedJoin { table_with_joins, alias } => {
                if alias.is_some() {
                    return Err(construct("an aliased join"));
                }
                self.table_with_joins(table_with_joins)
            }
            TableFactor::UNNEST { .. } => {
                Err(refused("forbidden_function", "The function unnest() is not allowed here."))
            }
            TableFactor::TableFunction { .. } | TableFactor::Function { .. } => {
                Err(refused(
                    "table_function",
                    "Only catalogued tables can be read: table functions and file or web reads are not allowed.",
                ))
            }
            _ => Err(construct("this kind of table")),
        }
    }

    fn window_spec(&mut self, spec: &WindowSpec) -> R {
        if let Some(n) = &spec.window_name {
            check_ident(n, true)?;
        }
        for e in &spec.partition_by {
            self.expr(e)?;
        }
        for o in &spec.order_by {
            self.expr(&o.expr)?;
        }
        if spec.window_frame.is_some() {
            // ROWS BETWEEN n PRECEDING ...: sqlglot keeps the frame in WindowSpec, which is allowed.
        }
        Ok(())
    }

    fn function(&mut self, f: &Function) -> R {
        let idents = object_idents(&f.name).ok_or_else(|| construct("FUNCTION"))?;
        let name = idents
            .iter()
            .map(|i| i.value.as_str())
            .collect::<Vec<_>>()
            .join(".");
        let key = name.to_lowercase();
        if idents.len() != 1 || f.uses_odbc_syntax {
            // sqlglot reads main.read_text(...) as a Dot over a function: a construct, not a function name.
            return Err(construct("DOT"));
        }
        if names::UNBOUNDED.contains(&key.as_str()) {
            return Err(refused("too_large", UNBOUNDED_MESSAGE));
        }
        if names::SLOW.contains(&key.as_str()) {
            return Err(refused(
                "slow_function",
                "levenshtein() is not allowed here: on long text one call can run past the time limit. Compare \
                 values with =, LIKE or ILIKE instead.",
            ));
        }
        if !is_allowed_function(&key) {
            return Err(refused(
                "forbidden_function",
                format!("The function {key}() is not allowed here."),
            ));
        }
        if !matches!(f.parameters, FunctionArguments::None) {
            return Err(construct("FUNCTION PARAMETERS"));
        }
        if !f.within_group.is_empty() {
            return Err(construct("WITHIN GROUP"));
        }
        if f.null_treatment.is_some() {
            return Err(construct("IGNORE NULLS"));
        }
        if let Some(filter) = &f.filter {
            self.expr(filter)?;
        }
        match &f.over {
            Some(WindowType::WindowSpec(spec)) => self.window_spec(spec)?,
            Some(WindowType::NamedWindow(id)) => check_ident(id, true)?,
            None => {}
        }
        match &f.args {
            FunctionArguments::None => {}
            FunctionArguments::Subquery(_) => return Err(refused("too_large", UNBOUNDED_MESSAGE)),
            FunctionArguments::List(list) => {
                for clause in &list.clauses {
                    match clause {
                        FunctionArgumentClause::OrderBy(os) => {
                            for o in os {
                                self.expr(&o.expr)?;
                            }
                        }
                        _ => return Err(construct("a function clause")),
                    }
                }
                for a in &list.args {
                    let e = match a {
                        FunctionArg::Unnamed(e) => e,
                        FunctionArg::Named { name, arg, .. } => {
                            check_ident(name, true)?;
                            arg
                        }
                        FunctionArg::ExprNamed { .. } => return Err(construct("a named argument")),
                    };
                    match e {
                        FunctionArgExpr::Expr(x) => self.expr(x)?,
                        FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_) => {}
                        FunctionArgExpr::WildcardWithOptions(o) => self.wildcard_options(o)?,
                    }
                }
            }
        }
        Ok(())
    }

    pub fn expr(&mut self, e: &Expr) -> R {
        self.tick();
        match e {
            Expr::Identifier(id) => check_ident(id, false),
            Expr::CompoundIdentifier(ids) => ids.iter().try_for_each(|i| check_ident(i, false)),
            Expr::CompoundFieldAccess { root, access_chain } => {
                self.expr(root)?;
                for a in access_chain {
                    match a {
                        // A field read from a value (`{'a': 1}.a`) is not a column: the original refuses it.
                        sqlparser::ast::AccessExpr::Dot(_)
                            if !matches!(
                                **root,
                                Expr::Identifier(_) | Expr::CompoundIdentifier(_)
                            ) =>
                        {
                            return Err(construct("a field read from a value"));
                        }
                        sqlparser::ast::AccessExpr::Dot(x) => self.expr(x)?,
                        sqlparser::ast::AccessExpr::Subscript(s) => match s {
                            sqlparser::ast::Subscript::Index { index } => self.expr(index)?,
                            sqlparser::ast::Subscript::Slice { .. } => {
                                return Err(construct("a slice"))
                            }
                        },
                    }
                }
                Ok(())
            }
            Expr::IsFalse(x)
            | Expr::IsNotFalse(x)
            | Expr::IsTrue(x)
            | Expr::IsNotTrue(x)
            | Expr::IsNull(x)
            | Expr::IsNotNull(x)
            | Expr::IsUnknown(x)
            | Expr::IsNotUnknown(x)
            | Expr::Nested(x) => self.expr(x),
            Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
                self.expr(a)?;
                self.expr(b)
            }
            Expr::In { expr, target, .. } => {
                self.expr(expr)?;
                match target {
                    sqlparser::ast::InTarget::List(xs) => xs.iter().try_for_each(|x| self.expr(x)),
                    sqlparser::ast::InTarget::Subquery(q) => self.query(q),
                    _ => Err(construct("IN UNNEST")),
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                self.expr(expr)?;
                self.expr(low)?;
                self.expr(high)
            }
            Expr::BinaryOp { left, op, right } => {
                match op {
                    BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo
                    | BinaryOperator::StringConcat
                    | BinaryOperator::Gt
                    | BinaryOperator::Lt
                    | BinaryOperator::GtEq
                    | BinaryOperator::LtEq
                    | BinaryOperator::Spaceship
                    | BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::And
                    | BinaryOperator::Or
                    | BinaryOperator::Xor
                    | BinaryOperator::BitwiseOr
                    | BinaryOperator::BitwiseAnd
                    | BinaryOperator::BitwiseXor
                    | BinaryOperator::DuckIntegerDivide
                    | BinaryOperator::MyIntegerDivide
                    | BinaryOperator::PGBitwiseShiftLeft
                    | BinaryOperator::PGBitwiseShiftRight
                    | BinaryOperator::PGExp
                    | BinaryOperator::PGRegexMatch => {}
                    other => return Err(construct(&other.to_string())),
                }
                self.expr(left)?;
                self.expr(right)
            }
            Expr::Like {
                expr,
                pattern,
                escape_char,
                any,
                ..
            }
            | Expr::ILike {
                expr,
                pattern,
                escape_char,
                any,
                ..
            } => {
                if *any {
                    return Err(construct("LIKE ANY"));
                }
                self.expr(expr)?;
                self.expr(pattern)?;
                escape_char.as_deref().map_or(Ok(()), |x| self.expr(x))
            }
            Expr::SimilarTo {
                expr,
                pattern,
                escape_char,
                ..
            } => {
                self.expr(expr)?;
                self.expr(pattern)?;
                escape_char.as_deref().map_or(Ok(()), |x| self.expr(x))
            }
            Expr::RLike { expr, pattern, .. } => {
                self.expr(expr)?;
                self.expr(pattern)
            }
            Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
                self.expr(left)?;
                self.expr(right)
            }
            Expr::UnaryOp { op, expr } => match op {
                UnaryOperator::Plus
                | UnaryOperator::Minus
                | UnaryOperator::Not
                | UnaryOperator::BitwiseNot => self.expr(expr),
                other => Err(construct(&other.to_string())),
            },
            Expr::Cast {
                kind, expr, format, ..
            } => {
                if format.is_some() {
                    return Err(construct("CAST FORMAT"));
                }
                match kind {
                    CastKind::Cast
                    | CastKind::TryCast
                    | CastKind::SafeCast
                    | CastKind::DoubleColon => self.expr(expr),
                }
            }
            Expr::Extract { expr, .. } | Expr::Ceil { expr, .. } | Expr::Floor { expr, .. } => {
                self.expr(expr)
            }
            Expr::Position { expr, r#in } => {
                self.expr(expr)?;
                self.expr(r#in)
            }
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                self.expr(expr)?;
                if let Some(x) = substring_from {
                    self.expr(x)?;
                }
                substring_for.as_deref().map_or(Ok(()), |x| self.expr(x))
            }
            Expr::Trim {
                expr,
                trim_what,
                trim_characters,
                ..
            } => {
                self.expr(expr)?;
                if let Some(x) = trim_what {
                    self.expr(x)?;
                }
                for c in trim_characters.iter().flatten() {
                    self.expr(c)?;
                }
                Ok(())
            }
            Expr::Value(v) => match &v.value {
                Value::Number(..)
                | Value::SingleQuotedString(_)
                | Value::Boolean(_)
                | Value::Null
                | Value::EscapedStringLiteral(_) => Ok(()),
                Value::Placeholder(_) => Err(refused(
                    "parameter",
                    "Write values into the query itself: parameters like ? or $1 are not used.",
                )),
                _ => Err(construct("this kind of literal")),
            },
            Expr::TypedString(_) => Ok(()),
            Expr::Function(f) => self.function(f),
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(o) = operand {
                    self.expr(o)?;
                }
                for c in conditions {
                    self.expr(&c.condition)?;
                    self.expr(&c.result)?;
                }
                else_result.as_deref().map_or(Ok(()), |x| self.expr(x))
            }
            Expr::Exists { subquery, .. } | Expr::Subquery(subquery) => self.query(subquery),
            Expr::Tuple(xs) => xs.iter().try_for_each(|x| self.expr(x)),
            Expr::Struct { values, .. } => values.iter().try_for_each(|x| self.expr(x)),
            Expr::Dictionary(fields) => fields.iter().try_for_each(|f| self.expr(&f.value)),
            Expr::Array(a) => {
                if a.elem.iter().any(|x| matches!(x, Expr::Subquery(_))) {
                    return Err(refused("too_large", UNBOUNDED_MESSAGE));
                }
                a.elem.iter().try_for_each(|x| self.expr(x))
            }
            Expr::Interval(i) => self.expr(&i.value),
            Expr::Wildcard(_) | Expr::QualifiedWildcard(..) => Ok(()),
            Expr::Collate { .. } => Err(construct("COLLATE")),
            Expr::AtTimeZone { .. } => Err(construct("AT TIME ZONE")),
            other => Err(construct(expr_kind(other))),
        }
    }
}

fn expr_kind(e: &Expr) -> &'static str {
    match e {
        Expr::JsonAccess { .. } => "JSON ACCESS",
        Expr::Map(_) => "MAP",
        Expr::Lambda(_) => "LAMBDA",
        Expr::GroupingSets(_) | Expr::Cube(_) | Expr::Rollup(_) => "GROUPING SETS",
        Expr::Convert { .. } => "CONVERT",
        Expr::Overlay { .. } => "OVERLAY",
        Expr::Prefixed { .. } => "PREFIXED",
        Expr::MatchAgainst { .. } => "MATCH",
        _ => "EXPRESSION",
    }
}
