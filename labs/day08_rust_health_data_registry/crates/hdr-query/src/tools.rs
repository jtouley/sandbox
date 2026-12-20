//! One JSON entry point for the tools (the CLI, the C ABI and through it the Go MCP server all use it):
//! `{"tool": "<name>", "args": {...}}` in, `{"ok": <answer>}` or `{"refusal": {"code", "message"}}` out.

use serde_json::{json, Value};

use crate::{Engine, Refusal};

pub const TOOLS: &[&str] = &[
    "list_sources",
    "describe_dataset",
    "get_series",
    "get_rate",
    "query_sql",
    "get_provenance",
];

fn s<'a>(args: &'a Value, k: &str) -> Option<&'a str> {
    args.get(k).and_then(Value::as_str)
}

fn need<'a>(args: &'a Value, k: &str, example: &str) -> Result<&'a str, Refusal> {
    s(args, k).filter(|v| !v.trim().is_empty()).ok_or_else(|| {
        Refusal::new(
            "missing_argument",
            format!("Give {k}, for example {example}."),
        )
    })
}

fn int(args: &Value, k: &str) -> Result<Option<i64>, Refusal> {
    match args.get(k) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_i64()
            .or_else(|| v.as_str().and_then(|t| t.trim().parse().ok()))
            .map(Some)
            .ok_or_else(|| {
                Refusal::new(
                    "bad_argument",
                    format!("{k} is a year as a whole number, for example 2024."),
                )
            }),
    }
}

fn places(args: &Value) -> Result<Vec<String>, Refusal> {
    match args.get("locations") {
        None | Some(Value::Null) => Ok(vec![]),
        Some(Value::String(one)) => Ok(vec![one.clone()]),
        Some(Value::Array(xs)) => xs
            .iter()
            .map(|x| {
                x.as_str().map(String::from).ok_or_else(|| {
                    Refusal::new(
                        "bad_argument",
                        "locations is a list of place names, for example [\"Michigan\", \"Ohio\"].",
                    )
                })
            })
            .collect(),
        Some(_) => Err(Refusal::new(
            "bad_argument",
            "locations is a list of place names, for example [\"Michigan\", \"Ohio\"].",
        )),
    }
}

fn answer<T: serde::Serialize>(r: Result<T, Refusal>) -> Value {
    match r {
        Ok(v) => json!({"ok": v}),
        Err(e) => json!({"refusal": e}),
    }
}

pub fn call(engine: &Engine, tool: &str, args: &Value) -> Value {
    let args = if args.is_null() { &json!({}) } else { args };
    match tool {
        "list_sources" => json!({"ok": engine.list_sources()}),
        "describe_dataset" => answer(
            need(args, "source_id", "\"cdc_nndss_weekly\"")
                .and_then(|id| engine.describe_dataset(id)),
        ),
        "get_provenance" => answer(
            need(args, "source_id", "\"cdc_nndss_weekly\"").and_then(|id| engine.provenance(id)),
        ),
        "query_sql" => answer(
            need(args, "sql", "\"SELECT states, m3 FROM cdc_nndss_weekly\"")
                .and_then(|q| engine.query_sql(q)),
        ),
        "get_series" => answer((|| {
            let c = need(args, "condition", "\"Candida auris, clinical\"")?;
            engine.get_series(
                c,
                &places(args)?,
                int(args, "year_start")?,
                int(args, "year_end")?,
                s(args, "source_id"),
            )
        })()),
        "get_rate" => answer((|| {
            let c = need(args, "condition", "\"Candida auris, clinical\"")?;
            let y = int(args, "year")?
                .ok_or_else(|| Refusal::new("missing_argument", "Give year, for example 2024."))?;
            engine.get_rate(c, y, &places(args)?)
        })()),
        other => {
            json!({"refusal": Refusal::new("unknown_tool", format!("There is no tool called {other:?}; the tools are {}.", TOOLS.join(", ")))})
        }
    }
}
