//! The stats parity driver: the same calls bench/py_stats.py answers with the original, answered here.

use hdr_stats as s;
use serde_json::{json, Value};

fn f(v: &Value) -> f64 {
    v.as_f64().unwrap_or(f64::NAN)
}
fn u(v: &Value) -> u64 {
    v.as_u64().unwrap_or(0)
}
fn fs(v: &Value) -> Vec<f64> {
    v.as_array()
        .map(|a| a.iter().map(f).collect())
        .unwrap_or_default()
}
fn pair(v: &Value) -> (f64, f64) {
    (f(&v[0]), f(&v[1]))
}
fn est(e: s::Estimate) -> Vec<f64> {
    vec![e.value, e.lower, e.upper]
}

pub fn call(c: &Value) -> Value {
    let name = c["fn"].as_str().unwrap_or("");
    let a = &c["args"];
    let out: Result<(Vec<f64>, Vec<String>), s::StatsError> = (|| {
        Ok(match name {
            "poisson_exact_ci" => {
                let (l, h) = s::poisson_exact_ci(u(&a[0]), f(&a[1]))?;
                (vec![l, h], vec![])
            }
            "crude_rate" => (
                est(s::crude_rate(u(&a[0]), f(&a[1]), f(&a[2]), f(&a[3]))?),
                vec![],
            ),
            "rate_ratio" => (
                est(s::rate_ratio(
                    u(&a[0]),
                    f(&a[1]),
                    u(&a[2]),
                    f(&a[3]),
                    f(&a[4]),
                )?),
                vec![],
            ),
            "rate_ratio_exact" => (
                est(s::rate_ratio_exact(
                    u(&a[0]),
                    f(&a[1]),
                    u(&a[2]),
                    f(&a[3]),
                    f(&a[4]),
                )?),
                vec![],
            ),
            "rate_difference" => (
                est(s::rate_difference(
                    u(&a[0]),
                    f(&a[1]),
                    u(&a[2]),
                    f(&a[3]),
                    f(&a[4]),
                    f(&a[5]),
                )?),
                vec![],
            ),
            "binomial_exact_ci" => {
                let (l, h) = s::binomial_exact_ci(u(&a[0]), u(&a[1]), f(&a[2]))?;
                (vec![l, h], vec![])
            }
            "normal_quantile" => (vec![s::normal_quantile(f(&a[0]))?], vec![]),
            "chi2_quantile" => (vec![s::chi2_quantile(f(&a[0]), f(&a[1]))?], vec![]),
            "t_quantile" => (vec![s::t_quantile(f(&a[0]), f(&a[1]))?], vec![]),
            "gamma_cdf" => (vec![s::gamma_cdf(f(&a[0]), f(&a[1]))?], vec![]),
            "beta_inc" => (vec![s::beta_inc(f(&a[0]), f(&a[1]), f(&a[2]))?], vec![]),
            "poisson_trend" => {
                let pops = (!a[2].is_null()).then(|| fs(&a[2]));
                let t = s::poisson_trend(&fs(&a[0]), &fs(&a[1]), pops.as_deref(), f(&a[3]))?;
                (
                    vec![
                        t.apc,
                        t.lower,
                        t.upper,
                        t.slope,
                        t.se,
                        t.dispersion,
                        t.n as f64,
                    ],
                    vec![],
                )
            }
            "least_squares_trend" => {
                let ivs: Option<Vec<(f64, f64)>> =
                    a[3].as_array().map(|xs| xs.iter().map(pair).collect());
                let t = s::least_squares_trend(
                    &fs(&a[0]),
                    &fs(&a[1]),
                    a[2].as_bool().unwrap_or(false),
                    ivs.as_deref(),
                    f(&a[4]),
                )?;
                (
                    vec![
                        t.change,
                        t.lower,
                        t.upper,
                        t.slope,
                        t.se,
                        t.n as f64,
                        if t.log_scale { 1.0 } else { 0.0 },
                    ],
                    vec![],
                )
            }
            "direct_standardize" => {
                let counts: Vec<u64> = a[0]
                    .as_array()
                    .map(|x| x.iter().map(u).collect())
                    .unwrap_or_default();
                (
                    est(s::direct_standardize(
                        &counts,
                        &fs(&a[1]),
                        &fs(&a[2]),
                        f(&a[3]),
                        f(&a[4]),
                    )?),
                    vec![],
                )
            }
            "historical_limits" => {
                let g = s::historical_limits(f(&a[0]), &fs(&a[1]))?;
                (
                    vec![
                        g.current,
                        g.mean,
                        g.sd,
                        g.ratio,
                        g.lower_limit,
                        g.upper_limit,
                    ],
                    vec![g.flag.to_string()],
                )
            }
            "ratio_of_estimates" => (
                est(s::ratio_of_estimates(
                    f(&a[0]),
                    pair(&a[1]),
                    f(&a[2]),
                    pair(&a[3]),
                    f(&a[4]),
                )?),
                vec![],
            ),
            "difference_of_estimates" => (
                est(s::difference_of_estimates(
                    f(&a[0]),
                    pair(&a[1]),
                    f(&a[2]),
                    pair(&a[3]),
                    f(&a[4]),
                )?),
                vec![],
            ),
            "mmwr_week" => {
                let (y, w) = s::mmwr_week(
                    a[0].as_i64().unwrap_or(0) as i32,
                    u(&a[1]) as u32,
                    u(&a[2]) as u32,
                );
                (vec![f64::from(y), f64::from(w)], vec![])
            }
            other => return Err(s::StatsError(format!("unknown function {other}"))),
        })
    })();
    match out {
        Ok((nums, text)) => json!({"fn": name, "out": nums, "text": text}),
        Err(_) => json!({"fn": name, "error": "StatsError"}),
    }
}
