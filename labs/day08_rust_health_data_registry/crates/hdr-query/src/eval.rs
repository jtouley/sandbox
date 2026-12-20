//! A tiny evaluator for the predicates a contract and a semantic model declare (totalRows, metric filters) and
//! for the WHERE clause of the SQL subset: identifiers, literals, comparisons, AND/OR/NOT with SQL's
//! three-valued logic, IN, BETWEEN, LIKE, IS [NOT] NULL and the string functions check_predicate allows.

use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, UnaryOperator,
    Value as SqlValue,
};

use hdr_store::staging::Cell;

#[derive(Debug, Clone, PartialEq)]
pub enum V {
    Null,
    Text(String),
    Num(f64),
    Bool(bool),
}

impl V {
    pub fn from_cell(c: &Cell) -> V {
        match c {
            Cell::Null => V::Null,
            Cell::Text(s) => V::Text(s.clone()),
            Cell::Int(i) => V::Num(*i as f64),
            Cell::Float(f) => V::Num(*f),
            Cell::Bool(b) => V::Bool(*b),
            Cell::Date(d) => V::Text(date_text(*d)),
            Cell::Timestamp(t) => V::Text(hdr_store::Utc(*t).isoformat().replace("+00:00", "")),
        }
    }
    fn text(&self) -> Option<String> {
        match self {
            V::Null => None,
            V::Text(s) => Some(s.clone()),
            V::Num(n) => Some(if n.fract() == 0.0 && n.abs() < 1e15 {
                format!("{}", *n as i64)
            } else {
                n.to_string()
            }),
            V::Bool(b) => Some(b.to_string()),
        }
    }
    pub fn truthy(&self) -> bool {
        matches!(self, V::Bool(true))
    }
}

pub fn date_text(days: i32) -> String {
    let (y, m, d) = hdr_store::lake::civil_from_days(i64::from(days));
    format!("{y:04}-{m:02}-{d:02}")
}

pub trait Row {
    fn get(&self, column: &str) -> Option<V>;
}

#[derive(Debug)]
pub struct EvalError(pub String);

fn cmp(a: &V, b: &V) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (V::Null, _) | (_, V::Null) => None,
        (V::Num(x), V::Num(y)) => x.partial_cmp(y),
        (V::Num(x), V::Text(t)) => t.trim().parse::<f64>().ok().and_then(|y| x.partial_cmp(&y)),
        (V::Text(t), V::Num(y)) => t.trim().parse::<f64>().ok().and_then(|x| x.partial_cmp(y)),
        (V::Bool(x), V::Bool(y)) => x.partial_cmp(y),
        _ => a.text().partial_cmp(&b.text()),
    }
}

fn like(s: &str, p: &str) -> bool {
    let (s, p): (Vec<char>, Vec<char>) = (s.chars().collect(), p.chars().collect());
    fn go(s: &[char], p: &[char]) -> bool {
        match p.first() {
            None => s.is_empty(),
            Some('%') => (0..=s.len()).any(|i| go(&s[i..], &p[1..])),
            Some('_') => !s.is_empty() && go(&s[1..], &p[1..]),
            Some(c) => s.first() == Some(c) && go(&s[1..], &p[1..]),
        }
    }
    go(&s, &p)
}

pub fn eval(e: &Expr, row: &dyn Row) -> Result<V, EvalError> {
    let ev = |x: &Expr| eval(x, row);
    Ok(match e {
        Expr::Identifier(i) => row
            .get(&i.value.to_lowercase())
            .ok_or_else(|| EvalError(format!("no column {}", i.value)))?,
        Expr::Value(v) => match &v.value {
            SqlValue::SingleQuotedString(s) => V::Text(s.clone()),
            SqlValue::Number(n, _) => V::Num(
                n.parse()
                    .map_err(|_| EvalError(format!("bad number {n}")))?,
            ),
            SqlValue::Boolean(b) => V::Bool(*b),
            SqlValue::Null => V::Null,
            other => return Err(EvalError(format!("unsupported literal {other}"))),
        },
        Expr::Nested(x) => ev(x)?,
        Expr::IsNull(x) => V::Bool(ev(x)? == V::Null),
        Expr::IsNotNull(x) => V::Bool(ev(x)? != V::Null),
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => match ev(expr)? {
            V::Bool(b) => V::Bool(!b),
            _ => V::Null,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match ev(expr)? {
            V::Num(n) => V::Num(-n),
            _ => V::Null,
        },
        Expr::BinaryOp { left, op, right } => {
            let (l, r) = (ev(left)?, ev(right)?);
            match op {
                BinaryOperator::And => match (&l, &r) {
                    (V::Bool(false), _) | (_, V::Bool(false)) => V::Bool(false),
                    (V::Bool(true), V::Bool(true)) => V::Bool(true),
                    _ => V::Null,
                },
                BinaryOperator::Or => match (&l, &r) {
                    (V::Bool(true), _) | (_, V::Bool(true)) => V::Bool(true),
                    (V::Bool(false), V::Bool(false)) => V::Bool(false),
                    _ => V::Null,
                },
                BinaryOperator::StringConcat => match (l.text(), r.text()) {
                    (Some(a), Some(b)) => V::Text(a + &b),
                    _ => V::Null,
                },
                BinaryOperator::Plus
                | BinaryOperator::Minus
                | BinaryOperator::Multiply
                | BinaryOperator::Divide => match (l, r) {
                    (V::Num(a), V::Num(b)) => V::Num(match op {
                        BinaryOperator::Plus => a + b,
                        BinaryOperator::Minus => a - b,
                        BinaryOperator::Multiply => a * b,
                        _ if b == 0.0 => return Ok(V::Null),
                        _ => a / b,
                    }),
                    _ => V::Null,
                },
                _ => {
                    let Some(o) = cmp(&l, &r) else {
                        return Ok(V::Null);
                    };
                    use std::cmp::Ordering::*;
                    V::Bool(match op {
                        BinaryOperator::Eq => o == Equal,
                        BinaryOperator::NotEq => o != Equal,
                        BinaryOperator::Lt => o == Less,
                        BinaryOperator::LtEq => o != Greater,
                        BinaryOperator::Gt => o == Greater,
                        BinaryOperator::GtEq => o != Less,
                        other => return Err(EvalError(format!("unsupported operator {other}"))),
                    })
                }
            }
        }
        Expr::In {
            expr,
            target: sqlparser::ast::InTarget::List(list),
            negated,
            ..
        } => {
            let v = ev(expr)?;
            if v == V::Null {
                return Ok(V::Null);
            }
            let mut found = false;
            for x in list {
                if cmp(&v, &ev(x)?) == Some(std::cmp::Ordering::Equal) {
                    found = true;
                }
            }
            V::Bool(found != *negated)
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let v = ev(expr)?;
            match (cmp(&v, &ev(low)?), cmp(&v, &ev(high)?)) {
                (Some(a), Some(b)) => V::Bool(
                    (a != std::cmp::Ordering::Less && b != std::cmp::Ordering::Greater) != *negated,
                ),
                _ => V::Null,
            }
        }
        Expr::Like {
            negated,
            expr,
            pattern,
            ..
        }
        | Expr::ILike {
            negated,
            expr,
            pattern,
            ..
        } => {
            let ci = matches!(e, Expr::ILike { .. });
            match (ev(expr)?.text(), ev(pattern)?.text()) {
                (Some(s), Some(p)) => {
                    let m = if ci {
                        like(&s.to_lowercase(), &p.to_lowercase())
                    } else {
                        like(&s, &p)
                    };
                    V::Bool(m != *negated)
                }
                _ => V::Null,
            }
        }
        Expr::Trim {
            expr,
            trim_what: None,
            ..
        } => ev(expr)?
            .text()
            .map_or(V::Null, |s| V::Text(s.trim().to_string())),
        Expr::Cast { expr, .. } => ev(expr)?,
        Expr::Function(f) => {
            let name = f.name.to_string().to_lowercase();
            let args: Vec<V> = match &f.args {
                FunctionArguments::List(l) => l
                    .args
                    .iter()
                    .map(|a| match a {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => ev(x),
                        _ => Err(EvalError(format!("unsupported argument to {name}"))),
                    })
                    .collect::<Result<_, _>>()?,
                _ => vec![],
            };
            let t = |i: usize| args.get(i).and_then(V::text);
            match name.as_str() {
                "lower" => t(0).map_or(V::Null, |s| V::Text(s.to_lowercase())),
                "upper" => t(0).map_or(V::Null, |s| V::Text(s.to_uppercase())),
                "trim" => t(0).map_or(V::Null, |s| V::Text(s.trim().to_string())),
                "length" => t(0).map_or(V::Null, |s| V::Num(s.chars().count() as f64)),
                "coalesce" => args
                    .iter()
                    .find(|v| **v != V::Null)
                    .cloned()
                    .unwrap_or(V::Null),
                "starts_with" | "ends_with" | "contains" => match (t(0), t(1)) {
                    (Some(a), Some(b)) => V::Bool(match name.as_str() {
                        "starts_with" => a.starts_with(&b),
                        "ends_with" => a.ends_with(&b),
                        _ => a.contains(&b),
                    }),
                    _ => V::Null,
                },
                other => return Err(EvalError(format!("unsupported function {other}"))),
            }
        }
        other => return Err(EvalError(format!("unsupported expression {other}"))),
    })
}
