//! staging.py's contract-driven typed projection, in Rust: each publisher field is read as text, its contract's
//! missing codes become empty, digit grouping is removed only when written as whole groups of three, inline
//! codes stay in their flag column, and the value is cast to the contract's type. A count written with a
//! fraction stops the load instead of becoming another count. Flags are text and are never turned into numbers.

use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Date32Builder, Float64Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use hdr_registry::{Column, Contract};
use serde_json::{Map, Value};

use crate::lake::StoreError;

pub type Record = Map<String, Value>;

pub const FRACTION_MARK: &str = "has a fraction, so it is not a count";

fn numeric(t: &str) -> bool {
    matches!(t, "BIGINT" | "INTEGER" | "DOUBLE")
}

pub fn arrow_type(physical: &str) -> DataType {
    match physical {
        "BIGINT" => DataType::Int64,
        "INTEGER" => DataType::Int32,
        "DOUBLE" => DataType::Float64,
        "DATE" => DataType::Date32,
        "TIMESTAMP" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "BOOLEAN" => DataType::Boolean,
        _ => DataType::Utf8,
    }
}

pub fn schema(contract: &Contract) -> Schema {
    Schema::new(
        contract
            .columns
            .iter()
            .map(|c| Field::new(&c.name, arrow_type(&c.physical_type), true))
            .collect::<Vec<_>>(),
    )
}

fn inline_flag<'a>(contract: &'a Contract, c: &Column) -> Option<&'a Column> {
    if !numeric(&c.physical_type) {
        return None;
    }
    contract
        .columns
        .iter()
        .find(|f| f.inline_codes && f.flag_for.as_deref() == Some(c.name.as_str()))
}

fn inline_number<'a>(contract: &'a Contract, flag: &Column) -> Option<&'a Column> {
    if !flag.inline_codes {
        return None;
    }
    let n = contract
        .columns
        .iter()
        .find(|n| Some(n.name.as_str()) == flag.flag_for.as_deref())?;
    inline_flag(contract, n)
        .filter(|f| f.name == flag.name)
        .map(|_| n)
}

/// `\s*[-+]?(\d+(\.\d*)?|\.\d+)([eE][-+]?\d+)?\s*`.
pub fn plain_number(s: &str) -> bool {
    let b = s.trim().as_bytes();
    let mut i = 0;
    if i < b.len() && (b[i] == b'-' || b[i] == b'+') {
        i += 1;
    }
    let int_start = i;
    while i < b.len() && b[i].is_ascii_digit() {
        i += 1;
    }
    let int_digits = i - int_start;
    let mut frac_digits = 0;
    if i < b.len() && b[i] == b'.' {
        i += 1;
        let s = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        frac_digits = i - s;
    }
    if int_digits == 0 && frac_digits == 0 {
        return false;
    }
    if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
        i += 1;
        if i < b.len() && (b[i] == b'-' || b[i] == b'+') {
            i += 1;
        }
        let s = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == s {
            return false;
        }
    }
    i == b.len()
}

/// staging.ungroup: digit-group separators removed only when the number is whole groups of three.
pub fn ungroup(value: &str, sep: Option<&str>) -> String {
    let Some(sep) = sep else {
        return value.to_string();
    };
    let t = value.trim();
    let body = t.strip_prefix('-').unwrap_or(t);
    let (whole, frac) = match body.split_once('.') {
        Some((w, f)) => (w, Some(f)),
        None => (body, None),
    };
    let groups: Vec<&str> = whole.split(sep).collect();
    let ok = groups.len() >= 2
        && (1..=3).contains(&groups[0].len())
        && groups[0].bytes().all(|b| b.is_ascii_digit())
        && groups[1..]
            .iter()
            .all(|g| g.len() == 3 && g.bytes().all(|b| b.is_ascii_digit()))
        && frac.is_none_or(|f| !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()));
    if ok {
        value.replace(sep, "")
    } else {
        value.to_string()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Null,
    Text(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since the epoch.
    Timestamp(i64),
}

fn raw_text(r: &Record, field: &str) -> Option<String> {
    match r.get(field) {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(other) => Some(other.to_string()),
    }
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = i64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn valid_date(y: i64, m: u32, d: u32) -> bool {
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let dim = [
        31,
        if leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    (1..=12).contains(&m) && d >= 1 && d <= dim[(m - 1) as usize]
}

/// A timestamp as DuckDB's CAST(... AS TIMESTAMP) reads Socrata's: YYYY-MM-DD[(T| )HH:MM[:SS[.ffffff]]].
pub fn parse_timestamp(s: &str) -> Option<i64> {
    let s = s.trim();
    let (date, time) = match s.find(['T', ' ']) {
        Some(i) => (&s[..i], Some(&s[i + 1..])),
        None => (s, None),
    };
    let mut it = date.split('-');
    let y: i64 = it.next()?.parse().ok()?;
    let m: u32 = it.next()?.parse().ok()?;
    let d: u32 = it.next()?.parse().ok()?;
    if it.next().is_some() || !valid_date(y, m, d) {
        return None;
    }
    let mut micros = days_from_civil(y, m, d) * 86_400_000_000;
    if let Some(t) = time {
        let t = t.trim_end_matches('Z');
        let mut parts = t.split(':');
        let hh: i64 = parts.next()?.parse().ok()?;
        let mm: i64 = parts.next()?.parse().ok()?;
        let (ss, frac) = match parts.next() {
            Some(sec) => match sec.split_once('.') {
                Some((s, f)) => (s.parse::<i64>().ok()?, f),
                None => (sec.parse::<i64>().ok()?, ""),
            },
            None => (0, ""),
        };
        if hh > 23 || mm > 59 || ss > 59 || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let mut us = 0i64;
        for (i, b) in frac.bytes().take(6).enumerate() {
            us += i64::from(b - b'0') * 10i64.pow(5 - i as u32);
        }
        micros += ((hh * 60 + mm) * 60 + ss) * 1_000_000 + us;
    }
    Some(micros)
}

/// strptime with %Y, %m, %d, %H, %M and %S (the contract's dateFormat).
pub fn strptime(s: &str, fmt: &str) -> Option<i64> {
    let (mut y, mut mo, mut d, mut h, mut mi, mut se) = (1900i64, 1u32, 1u32, 0i64, 0i64, 0i64);
    let sb = s.as_bytes();
    let fb = fmt.as_bytes();
    let (mut i, mut j) = (0, 0);
    while j < fb.len() {
        if fb[j] == b'%' && j + 1 < fb.len() {
            let max = if fb[j + 1] == b'Y' { 4 } else { 2 };
            let st = i;
            while i < sb.len() && i - st < max && sb[i].is_ascii_digit() {
                i += 1;
            }
            if i == st {
                return None;
            }
            let n: i64 = s[st..i].parse().ok()?;
            match fb[j + 1] {
                b'Y' => y = n,
                b'm' => mo = n as u32,
                b'd' => d = n as u32,
                b'H' => h = n,
                b'M' => mi = n,
                b'S' => se = n,
                _ => return None,
            }
            j += 2;
        } else {
            if i >= sb.len() || sb[i] != fb[j] {
                return None;
            }
            i += 1;
            j += 1;
        }
    }
    if i != sb.len() || !valid_date(y, mo, d) || h > 23 || mi > 59 || se > 61 {
        return None;
    }
    Some(days_from_civil(y, mo, d) * 86_400_000_000 + ((h * 60 + mi) * 60 + se) * 1_000_000)
}

/// One column's typed value, read from its publisher field (staging._typed).
fn typed(contract: &Contract, c: &Column, r: &Record) -> Result<Cell, StoreError> {
    let mut src = raw_text(r, &c.source_field);
    if let Some(v) = &src {
        if c.missing_codes.iter().any(|m| m == v.trim()) {
            src = None;
        }
    }
    if numeric(&c.physical_type) {
        src = src.map(|v| ungroup(&v, c.thousands_separator.as_deref()));
    }
    let inline = inline_flag(contract, c).is_some();
    if inline {
        src = src.filter(|v| plain_number(v));
    }
    let bad = |v: &str| {
        StoreError(format!(
            "{}: {:?} is not a {} value",
            c.name, v, c.physical_type
        ))
    };
    match c.physical_type.as_str() {
        "BOOLEAN" => Ok(match src.as_deref().map(|v| v.trim().to_lowercase()) {
            Some(v) if v == "true" => Cell::Bool(true),
            Some(v) if v == "false" => Cell::Bool(false),
            _ => Cell::Null,
        }),
        "VARCHAR" => Ok(src.map_or(Cell::Null, Cell::Text)),
        "DATE" | "TIMESTAMP" => {
            let Some(v) = src.as_deref().map(str::trim).filter(|v| !v.is_empty()) else {
                return Ok(Cell::Null);
            };
            let us = match &c.date_format {
                Some(f) => strptime(v, f),
                None => parse_timestamp(v),
            }
            .ok_or_else(|| bad(v))?;
            Ok(if c.physical_type == "DATE" {
                Cell::Date(us.div_euclid(86_400_000_000) as i32)
            } else {
                Cell::Timestamp(us)
            })
        }
        "BIGINT" | "INTEGER" => {
            let Some(v) = src.as_deref().map(str::trim).filter(|v| !v.is_empty()) else {
                return Ok(Cell::Null);
            };
            match v.parse::<f64>() {
                Ok(x) if x.is_finite() && plain_number(v) => {
                    if x.fract() != 0.0 {
                        return Err(StoreError(format!(
                            "the publisher's data has a value in {} that {FRACTION_MARK}",
                            c.name
                        )));
                    }
                    Ok(Cell::Int(x as i64))
                }
                _ if inline => Ok(Cell::Null),
                _ => Err(bad(v)),
            }
        }
        _ => {
            let Some(v) = src.as_deref().map(str::trim).filter(|v| !v.is_empty()) else {
                return Ok(Cell::Null);
            };
            match v.parse::<f64>() {
                Ok(x) => Ok(Cell::Float(x)),
                Err(_) if inline => Ok(Cell::Null),
                Err(_) => Err(bad(v)),
            }
        }
    }
}

/// staging.typed_select for one record: every contract column, in contract order.
pub fn stage_record(contract: &Contract, r: &Record) -> Result<Vec<Cell>, StoreError> {
    contract
        .columns
        .iter()
        .map(|c| match inline_number(contract, c) {
            Some(number) => {
                let text = raw_text(r, &c.source_field)
                    .map(|t| t.trim().to_string())
                    .filter(|t| !t.is_empty());
                let num = typed(contract, number, r)?;
                Ok(match (text, num) {
                    (Some(t), Cell::Null) => Cell::Text(t),
                    _ => Cell::Null,
                })
            }
            None => typed(contract, c, r),
        })
        .collect()
}

/// staging.absent_fields: declared publisher fields no record carries (mayBeEmpty columns left out).
pub fn absent_fields(contract: &Contract, records: &[Record]) -> Vec<String> {
    let mut out: Vec<String> = contract
        .columns
        .iter()
        .filter(|c| !c.may_be_empty)
        .map(|c| c.source_field.clone())
        .filter(|f| !records.iter().any(|r| r.contains_key(f)))
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The typed rows as one Arrow batch, the contract's columns in order.
pub fn to_batch(contract: &Contract, rows: &[Vec<Cell>]) -> Result<RecordBatch, StoreError> {
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for (i, c) in contract.columns.iter().enumerate() {
        let col = rows.iter().map(|r| &r[i]);
        let a: ArrayRef = match c.physical_type.as_str() {
            "BIGINT" => {
                let mut b = Int64Builder::new();
                col.for_each(|v| {
                    b.append_option(if let Cell::Int(x) = v { Some(*x) } else { None })
                });
                Arc::new(b.finish())
            }
            "INTEGER" => {
                let mut b = Int32Builder::new();
                for v in col {
                    match v {
                        Cell::Int(x) => b.append_value(i32::try_from(*x).map_err(|_| {
                            StoreError(format!("{}: {x} is out of range for INTEGER", c.name))
                        })?),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            "DOUBLE" => {
                let mut b = Float64Builder::new();
                col.for_each(|v| {
                    b.append_option(if let Cell::Float(x) = v {
                        Some(*x)
                    } else {
                        None
                    })
                });
                Arc::new(b.finish())
            }
            "DATE" => {
                let mut b = Date32Builder::new();
                col.for_each(|v| {
                    b.append_option(if let Cell::Date(x) = v {
                        Some(*x)
                    } else {
                        None
                    })
                });
                Arc::new(b.finish())
            }
            "TIMESTAMP" => {
                let mut b = TimestampMicrosecondBuilder::new();
                col.for_each(|v| {
                    b.append_option(if let Cell::Timestamp(x) = v {
                        Some(*x)
                    } else {
                        None
                    })
                });
                Arc::new(b.finish())
            }
            "BOOLEAN" => {
                let mut b = BooleanBuilder::new();
                col.for_each(|v| {
                    b.append_option(if let Cell::Bool(x) = v {
                        Some(*x)
                    } else {
                        None
                    })
                });
                Arc::new(b.finish())
            }
            _ => {
                let mut b = StringBuilder::new();
                col.for_each(|v| {
                    b.append_option(if let Cell::Text(x) = v {
                        Some(x.as_str())
                    } else {
                        None
                    })
                });
                Arc::new(b.finish())
            }
        };
        arrays.push(a);
    }
    RecordBatch::try_new(Arc::new(schema(contract)), arrays).map_err(|e| StoreError(e.to_string()))
}

pub fn write_parquet(path: &std::path::Path, batch: &RecordBatch) -> Result<(), StoreError> {
    let f = std::fs::File::create(path)?;
    let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None)
        .map_err(|e| StoreError(e.to_string()))?;
    w.write(batch).map_err(|e| StoreError(e.to_string()))?;
    w.close().map_err(|e| StoreError(e.to_string()))?;
    Ok(())
}
