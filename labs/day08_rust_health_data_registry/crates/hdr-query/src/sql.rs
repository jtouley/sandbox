//! query_sql without DuckDB: the statement is first guarded by hdr-sqlguard (one read-only SELECT over loaded
//! sources, allowlisted functions, declared joins only, a row limit), then run by this small executor, which
//! covers one table: SELECT columns or count/sum/min/max/avg, WHERE, GROUP BY, ORDER BY and LIMIT. Anything
//! else the guard accepts (joins, subqueries, window functions, CTEs) is refused in plain words: this port
//! does not run it.

use std::collections::BTreeMap;

use serde::Serialize;
use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, LimitClause, OrderByKind,
    SelectItem, SetExpr, Statement, TableFactor,
};
use sqlparser::dialect::DuckDbDialect;
use sqlparser::parser::Parser;

use crate::eval::{eval, Row, V};
use crate::{Answer, Engine, Provenance, Refusal, RowRef};

pub const MAX_ROWS: u64 = 1000;

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct SqlAnswer {
    pub sql: String,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub provenance: Vec<Provenance>,
}

fn unsupported(what: &str) -> Refusal {
    Refusal::new(
        "not_supported_here",
        format!("This development port runs one-table SELECTs only (columns or count, sum, min, max and avg, with WHERE, GROUP BY, ORDER BY and LIMIT); {what} is not run here. get_series and get_rate answer most questions without SQL."),
    )
}

fn to_json(v: &V) -> serde_json::Value {
    match v {
        V::Null => serde_json::Value::Null,
        V::Text(s) => serde_json::json!(s),
        V::Num(n) if n.fract() == 0.0 && n.abs() < 9e15 => serde_json::json!(*n as i64),
        V::Num(n) => serde_json::json!(n),
        V::Bool(b) => serde_json::json!(b),
    }
}

enum Out {
    Expr(Expr),
    Agg(String, Option<Expr>),
}

struct Over<'a> {
    base: &'a dyn Row,
    alias: &'a BTreeMap<String, V>,
}
impl Row for Over<'_> {
    fn get(&self, c: &str) -> Option<V> {
        self.alias.get(c).cloned().or_else(|| self.base.get(c))
    }
}

pub fn run(engine: &Engine, text: &str) -> Answer<SqlAnswer> {
    let loaded: Vec<String> = engine
        .registry
        .datasets
        .keys()
        .filter(|id| engine.table(id).is_ok())
        .cloned()
        .collect();
    let tables: hdr_sqlguard::Tables = loaded
        .iter()
        .map(|id| {
            (
                id.clone(),
                engine
                    .registry
                    .get(id)
                    .map(|d| d.contract.columns.iter().map(|c| c.name.clone()).collect())
                    .unwrap_or_default(),
            )
        })
        .collect();
    let cat = hdr_sqlguard::Catalogue::from_owned(tables, Default::default());
    let guarded = hdr_sqlguard::guard_sql(text, &cat, Some(MAX_ROWS))
        .map_err(|e| Refusal::new(e.code, e.message))?;
    let stmt = Parser::parse_sql(&DuckDbDialect {}, &guarded.sql)
        .map_err(|_| unsupported("this statement"))?;
    let Some(Statement::Query(q)) = stmt.into_iter().next() else {
        return Err(unsupported("this statement"));
    };
    if q.with.is_some() {
        return Err(unsupported("WITH"));
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return Err(unsupported("UNION and other set operations"));
    };
    if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
        return Err(unsupported("a join"));
    }
    let TableFactor::Table { name, .. } = &sel.from[0].relation else {
        return Err(unsupported("a subquery in FROM"));
    };
    let id = name.to_string().to_lowercase();
    let t = engine.table(&id)?;
    if sel.having.is_some() || sel.distinct.is_some() || sel.qualify.is_some() {
        return Err(unsupported("HAVING, DISTINCT or QUALIFY"));
    }
    let mut outs: Vec<(String, Out)> = Vec::new();
    for item in &sel.projection {
        let (e, alias) = match item {
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
            SelectItem::Wildcard(_) => {
                for c in &t.columns {
                    outs.push((
                        c.clone(),
                        Out::Expr(Expr::Identifier(sqlparser::ast::Ident::new(c))),
                    ));
                }
                continue;
            }
            _ => return Err(unsupported("a qualified star")),
        };
        let label = alias.unwrap_or_else(|| e.to_string());
        let out = match e {
            Expr::Function(f)
                if ["count", "sum", "min", "max", "avg"]
                    .contains(&f.name.to_string().to_lowercase().as_str()) =>
            {
                let arg = match &f.args {
                    FunctionArguments::List(l) if l.args.len() == 1 => match &l.args[0] {
                        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => None,
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => Some(x.clone()),
                        _ => return Err(unsupported("this aggregate")),
                    },
                    _ => return Err(unsupported("this aggregate")),
                };
                if f.over.is_some() || f.filter.is_some() {
                    return Err(unsupported("a window or FILTER"));
                }
                Out::Agg(f.name.to_string().to_lowercase(), arg)
            }
            other => Out::Expr(other.clone()),
        };
        outs.push((label, out));
    }
    let keys: Vec<Expr> = match &sel.group_by {
        GroupByExpr::Expressions(es, m) if m.is_empty() => es.clone(),
        _ => return Err(unsupported("GROUP BY ALL")),
    };
    let aggregate = !keys.is_empty() || outs.iter().any(|(_, o)| matches!(o, Out::Agg(..)));
    let bad = |_| unsupported("an expression in this statement");
    let mut kept = Vec::new();
    for i in 0..t.rows.len() {
        let r = RowRef { table: &t, i };
        if let Some(w) = &sel.selection {
            if !eval(w, &r).map_err(bad)?.truthy() {
                continue;
            }
        }
        kept.push(i);
    }
    let mut result: Vec<BTreeMap<String, V>> = Vec::new();
    if aggregate {
        let mut groups: Vec<(Vec<String>, Vec<usize>)> = Vec::new();
        for &i in &kept {
            let r = RowRef { table: &t, i };
            let k: Vec<String> = keys
                .iter()
                .map(|e| eval(e, &r).map(|v| format!("{v:?}")))
                .collect::<Result<_, _>>()
                .map_err(bad)?;
            match groups.iter_mut().find(|(g, _)| *g == k) {
                Some((_, v)) => v.push(i),
                None => groups.push((k, vec![i])),
            }
        }
        if groups.is_empty() && keys.is_empty() {
            groups.push((vec![], vec![]));
        }
        for (_, idx) in groups {
            let mut row = BTreeMap::new();
            for (label, o) in &outs {
                let v = match o {
                    Out::Expr(e) => match idx.first() {
                        Some(&i) => eval(e, &RowRef { table: &t, i }).map_err(bad)?,
                        None => V::Null,
                    },
                    Out::Agg(f, arg) => {
                        let vals: Vec<V> = match arg {
                            None => idx.iter().map(|_| V::Num(1.0)).collect(),
                            Some(e) => idx
                                .iter()
                                .map(|&i| eval(e, &RowRef { table: &t, i }))
                                .collect::<Result<_, _>>()
                                .map_err(bad)?,
                        };
                        let nums: Vec<f64> = vals
                            .iter()
                            .filter_map(|v| if let V::Num(n) = v { Some(*n) } else { None })
                            .collect();
                        match f.as_str() {
                            "count" => {
                                V::Num(vals.iter().filter(|v| **v != V::Null).count() as f64)
                            }
                            _ if nums.is_empty() => V::Null,
                            "sum" => V::Num(nums.iter().sum()),
                            "min" => V::Num(nums.iter().cloned().fold(f64::INFINITY, f64::min)),
                            "max" => V::Num(nums.iter().cloned().fold(f64::NEG_INFINITY, f64::max)),
                            _ => V::Num(nums.iter().sum::<f64>() / nums.len() as f64),
                        }
                    }
                };
                row.insert(label.clone(), v);
            }
            result.push(row);
        }
    } else {
        for &i in &kept {
            let r = RowRef { table: &t, i };
            let mut row = BTreeMap::new();
            for (label, o) in &outs {
                if let Out::Expr(e) = o {
                    row.insert(label.clone(), eval(e, &r).map_err(bad)?);
                }
            }
            result.push(row);
        }
    }
    if let Some(ob) = &q.order_by {
        let OrderByKind::Expressions(es) = &ob.kind else {
            return Err(unsupported("ORDER BY ALL"));
        };
        let key = |row: &BTreeMap<String, V>, e: &Expr| -> V {
            let over = Over {
                base: &NoRow,
                alias: row,
            };
            eval(e, &over).unwrap_or(V::Null)
        };
        result.sort_by(|a, b| {
            for o in es {
                let (x, y) = (key(a, &o.expr), key(b, &o.expr));
                // DuckDB's default: NULLS LAST in either direction.
                let desc = matches!(o.options.sort, Some(sqlparser::ast::OrderBySort::Desc));
                let ord = match (&x, &y) {
                    (V::Null, V::Null) => std::cmp::Ordering::Equal,
                    (V::Null, _) => std::cmp::Ordering::Greater,
                    (_, V::Null) => std::cmp::Ordering::Less,
                    (V::Num(p), V::Num(q)) if desc => q.total_cmp(p),
                    (V::Num(p), V::Num(q)) => p.total_cmp(q),
                    _ if desc => format!("{y:?}").cmp(&format!("{x:?}")),
                    _ => format!("{x:?}").cmp(&format!("{y:?}")),
                };
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    let limit = match &q.limit_clause {
        Some(LimitClause::LimitOffset {
            limit: Some(Expr::Value(v)),
            offset: None,
            ..
        }) => v
            .value
            .to_string()
            .parse::<usize>()
            .unwrap_or(MAX_ROWS as usize),
        Some(_) => return Err(unsupported("OFFSET")),
        None => MAX_ROWS as usize,
    };
    result.truncate(limit);
    let columns: Vec<String> = outs.iter().map(|(l, _)| l.clone()).collect();
    let rows = result
        .iter()
        .map(|r| {
            columns
                .iter()
                .map(|c| to_json(r.get(c).unwrap_or(&V::Null)))
                .collect()
        })
        .collect();
    Ok(SqlAnswer {
        sql: guarded.sql,
        columns,
        rows,
        provenance: vec![engine.provenance(&id)?],
    })
}

struct NoRow;
impl Row for NoRow {
    fn get(&self, _: &str) -> Option<V> {
        None
    }
}
