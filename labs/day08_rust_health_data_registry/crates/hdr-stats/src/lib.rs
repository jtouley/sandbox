//! Pure statistics for the analysis tools, ported from `stats.py`: plain numbers in, plain numbers out.
//!
//! The methods and their published sources are the Python module's (its docstring lists them): the exact
//! (Garwood) Poisson interval, the log-method and exact conditional rate ratio, the Poisson-variance rate
//! difference, a quasi-Poisson log-linear trend fitted by Newton-Raphson, least-squares trends of published
//! figures (SEER*Stat / Joinpoint), direct age standardisation with the Fay-Feuer gamma interval, the
//! historical-limits aberration signal (Stroup et al. 1989), MMWR weeks and SplitMix64 draws.
//!
//! Every loop, constant and branch follows the Python line for line (sums left to right as Python's `sum`,
//! `math.fsum` where Python uses it), so the same inputs give the same answers to about 1e-12; the `bench/`
//! parity run checks this against the original.

use serde::Serialize;

mod fsum;
pub use fsum::fsum;

const EPS: f64 = 1e-15;
const MAX_ITER: usize = 1000;
const TINY: f64 = 1e-300;

/// Below this many cases in either group the large-sample intervals are not trusted.
pub const SMALL_COUNT: u64 = 5;

/// The numbers can't support this method (e.g. a zero count where a logarithm is needed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatsError(pub String);

impl std::fmt::Display for StatsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StatsError {}

fn err<T>(msg: &str) -> Result<T> {
    Err(StatsError(msg.to_string()))
}

pub type Result<T, E = StatsError> = std::result::Result<T, E>;

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Estimate {
    pub value: f64,
    pub lower: f64,
    pub upper: f64,
}

fn lgamma(x: f64) -> f64 {
    libm::lgamma(x)
}

/// Python's `sum()` over floats: plain left-to-right addition.
fn psum(xs: impl IntoIterator<Item = f64>) -> f64 {
    xs.into_iter().fold(0.0, |acc, x| acc + x)
}

fn distinct(xs: &[f64]) -> usize {
    let mut v: Vec<u64> = xs.iter().map(|x| (x + 0.0).to_bits()).collect();
    v.sort_unstable();
    v.dedup();
    v.len()
}

// ------------------------------------------------------------------------------------------ distributions

fn gamma_series(a: f64, x: f64) -> f64 {
    let mut term = 1.0 / a;
    let mut total = term;
    let mut ap = a;
    for _ in 0..MAX_ITER {
        ap += 1.0;
        term *= x / ap;
        total += term;
        if term.abs() < total.abs() * EPS {
            break;
        }
    }
    total * (-x + a * x.ln() - lgamma(a)).exp()
}

fn gamma_cf(a: f64, x: f64) -> f64 {
    let mut b = x + 1.0 - a;
    let mut c = 1.0 / TINY;
    let mut d = 1.0 / b;
    let mut h = d;
    for i in 1..MAX_ITER {
        let i = i as f64;
        let an = -i * (i - a);
        b += 2.0;
        d = an * d + b;
        if d.abs() < TINY {
            d = TINY;
        }
        c = b + an / c;
        if c.abs() < TINY {
            c = TINY;
        }
        d = 1.0 / d;
        let delta = d * c;
        h *= delta;
        if (delta - 1.0).abs() < EPS {
            break;
        }
    }
    (-x + a * x.ln() - lgamma(a)).exp() * h
}

/// P(X <= x) for X ~ Gamma(shape, scale 1).
pub fn gamma_cdf(x: f64, shape: f64) -> Result<f64> {
    if shape <= 0.0 {
        return err("gamma shape must be positive");
    }
    if x <= 0.0 {
        return Ok(0.0);
    }
    if x < shape + 1.0 {
        return Ok(gamma_series(shape, x));
    }
    Ok(1.0 - gamma_cf(shape, x))
}

/// The x with P(X <= x) = p for X ~ Gamma(shape, scale 1): Newton steps inside a bisection bracket.
pub fn gamma_quantile(p: f64, shape: f64) -> Result<f64> {
    if !(0.0 < p && p < 1.0) {
        return err("probability must be strictly between 0 and 1");
    }
    if shape <= 0.0 {
        return err("gamma shape must be positive");
    }
    let (mut lo, mut hi) = (0.0, f64::max(1.0, shape));
    while gamma_cdf(hi, shape)? < p {
        lo = hi;
        hi *= 2.0;
    }
    let mut x = 0.5 * (lo + hi);
    for _ in 0..400 {
        let f = gamma_cdf(x, shape)? - p;
        if f == 0.0 {
            return Ok(x);
        }
        if f > 0.0 {
            hi = x;
        } else {
            lo = x;
        }
        let dens = ((shape - 1.0) * x.ln() - x - lgamma(shape)).exp();
        let step = if dens > 0.0 { x - f / dens } else { lo };
        let nxt = if lo < step && step < hi {
            step
        } else {
            0.5 * (lo + hi)
        };
        if (nxt - x).abs() <= 1e-15 * x {
            return Ok(nxt);
        }
        x = nxt;
    }
    Ok(x)
}

/// Chi-square quantile: a chi-square with df degrees of freedom is 2 x Gamma(df / 2).
pub fn chi2_quantile(p: f64, df: f64) -> Result<f64> {
    Ok(2.0 * gamma_quantile(p, df / 2.0)?)
}

/// Standard normal quantile by bisection on the error function.
pub fn normal_quantile(p: f64) -> Result<f64> {
    if !(0.0 < p && p < 1.0) {
        return err("probability must be strictly between 0 and 1");
    }
    let (mut lo, mut hi) = (-40.0_f64, 40.0_f64);
    for _ in 0..200 {
        let mid = 0.5 * (lo + hi);
        if 0.5 * libm::erfc(-mid / std::f64::consts::SQRT_2) < p {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    Ok(0.5 * (lo + hi))
}

fn guard_tiny(x: f64) -> f64 {
    if x.abs() > TINY {
        x
    } else {
        TINY
    }
}

fn beta_cf(a: f64, b: f64, x: f64) -> Result<f64> {
    let (qab, qap, qam) = (a + b, a + 1.0, a - 1.0);
    let mut c = 1.0;
    let mut d = 1.0 / guard_tiny(1.0 - qab * x / qap);
    let mut h = d;
    for m in 1..=MAX_ITER {
        let m = m as f64;
        let m2 = 2.0 * m;
        let mut aa = m * (b - m) * x / ((qam + m2) * (a + m2));
        d = 1.0 / guard_tiny(1.0 + aa * d);
        c = guard_tiny(1.0 + aa / c);
        h *= d * c;
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2));
        d = 1.0 / guard_tiny(1.0 + aa * d);
        c = guard_tiny(1.0 + aa / c);
        let delta = d * c;
        h *= delta;
        if (delta - 1.0).abs() < EPS {
            return Ok(h);
        }
    }
    err("the incomplete beta function did not converge")
}

/// Regularised incomplete beta I_x(a, b).
pub fn beta_inc(a: f64, b: f64, x: f64) -> Result<f64> {
    if !(0.0..=1.0).contains(&x) {
        return err("x must be between 0 and 1");
    }
    if x == 0.0 || x == 1.0 {
        return Ok(x);
    }
    let front = (lgamma(a + b) - lgamma(a) - lgamma(b) + a * x.ln() + b * (-x).ln_1p()).exp();
    if x < (a + 1.0) / (a + b + 2.0) {
        return Ok(front * beta_cf(a, b, x)? / a);
    }
    Ok(1.0 - front * beta_cf(b, a, 1.0 - x)? / b)
}

/// Student's t distribution function.
pub fn t_cdf(t: f64, df: f64) -> Result<f64> {
    if df <= 0.0 {
        return err("degrees of freedom must be positive");
    }
    let tail = 0.5 * beta_inc(df / 2.0, 0.5, df / (df + t * t))?;
    Ok(if t >= 0.0 { 1.0 - tail } else { tail })
}

/// Student's t quantile by bisection on t_cdf.
pub fn t_quantile(p: f64, df: f64) -> Result<f64> {
    if !(0.0 < p && p < 1.0) {
        return err("probability must be strictly between 0 and 1");
    }
    let (mut lo, mut hi) = (-1e6_f64, 1e6_f64);
    for _ in 0..300 {
        let mid = 0.5 * (lo + hi);
        if t_cdf(mid, df)? < p {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    Ok(0.5 * (lo + hi))
}

fn alpha(level: f64) -> Result<f64> {
    if !(0.0 < level && level < 1.0) {
        return err("confidence level must be between 0 and 1");
    }
    Ok(1.0 - level)
}

// ------------------------------------------------------------------------------------------ counts and rates

/// Exact (Garwood) interval for the mean of a Poisson count. A count is a `u64`, so a negative or fractional
/// count is ruled out by the type instead of being checked at run time as the Python does.
pub fn poisson_exact_ci(count: u64, level: f64) -> Result<(f64, f64)> {
    let a = alpha(level)?;
    let k = count as f64;
    let lower = if count == 0 {
        0.0
    } else {
        chi2_quantile(a / 2.0, 2.0 * k)? / 2.0
    };
    let upper = chi2_quantile(1.0 - a / 2.0, 2.0 * k + 2.0)? / 2.0;
    Ok((lower, upper))
}

/// Count / population x per, with the exact Poisson interval (population treated as known).
pub fn crude_rate(count: u64, population: f64, per: f64, level: f64) -> Result<Estimate> {
    if population <= 0.0 {
        return err("population must be positive");
    }
    let (lo, hi) = poisson_exact_ci(count, level)?;
    let k = per / population;
    Ok(Estimate {
        value: count as f64 * k,
        lower: lo * k,
        upper: hi * k,
    })
}

/// (a / pop_a) / (b / pop_b) with the log-method interval: SE(log RR) = sqrt(1/a + 1/b).
pub fn rate_ratio(a: u64, pop_a: f64, b: u64, pop_b: f64, level: f64) -> Result<Estimate> {
    if a == 0 || b == 0 {
        return err("a rate ratio needs at least one case in each group");
    }
    if pop_a <= 0.0 || pop_b <= 0.0 {
        return err("population must be positive");
    }
    let (af, bf) = (a as f64, b as f64);
    let rr = (af / pop_a) / (bf / pop_b);
    let half = normal_quantile(1.0 - alpha(level)? / 2.0)? * (1.0 / af + 1.0 / bf).sqrt();
    Ok(Estimate {
        value: rr,
        lower: rr * (-half).exp(),
        upper: rr * half.exp(),
    })
}

fn binom_cdf(k: i64, n: i64, p: f64) -> f64 {
    if k < 0 {
        return 0.0;
    }
    if k >= n || p <= 0.0 {
        return 1.0;
    }
    if p >= 1.0 {
        return 0.0;
    }
    let (lp, lq) = (p.ln(), (-p).ln_1p());
    let nf = n as f64;
    let pmf = |i: i64| {
        let fi = i as f64;
        (lgamma(nf + 1.0) - lgamma(fi + 1.0) - lgamma(nf - fi + 1.0) + fi * lp + (nf - fi) * lq)
            .exp()
    };
    if k <= n / 2 {
        let terms: Vec<f64> = (0..=k).map(pmf).collect();
        return f64::min(1.0, fsum(&terms));
    }
    let terms: Vec<f64> = (k + 1..=n).map(pmf).collect();
    f64::max(0.0, 1.0 - fsum(&terms))
}

fn solve_p(f: impl Fn(f64) -> f64, target: f64) -> f64 {
    let (mut lo, mut hi) = (0.0_f64, 1.0_f64);
    for _ in 0..200 {
        let mid = 0.5 * (lo + hi);
        if f(mid) > target {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    0.5 * (lo + hi)
}

/// Clopper-Pearson exact interval for a binomial proportion x / n.
pub fn binomial_exact_ci(x: u64, n: u64, level: f64) -> Result<(f64, f64)> {
    if n == 0 || x > n {
        return err("a proportion needs 0 <= x <= n and n > 0, both whole numbers");
    }
    let a = alpha(level)?;
    let (xi, ni) = (x as i64, n as i64);
    let lower = if x == 0 {
        0.0
    } else {
        solve_p(|p| binom_cdf(xi - 1, ni, p), 1.0 - a / 2.0)
    };
    let upper = if x == n {
        1.0
    } else {
        solve_p(|p| binom_cdf(xi, ni, p), a / 2.0)
    };
    Ok((lower, upper))
}

/// Rate ratio with the exact conditional interval (Clopper-Pearson on the binomial split of the cases).
pub fn rate_ratio_exact(a: u64, pop_a: f64, b: u64, pop_b: f64, level: f64) -> Result<Estimate> {
    if pop_a <= 0.0 || pop_b <= 0.0 {
        return err("population must be positive");
    }
    if b == 0 {
        return err("the comparison group has no cases, so the rate ratio has no upper limit");
    }
    let (lo, hi) = binomial_exact_ci(a, a + b, level)?;
    let k = pop_b / pop_a;
    Ok(Estimate {
        value: (a as f64 / pop_a) / (b as f64 / pop_b),
        lower: lo / (1.0 - lo) * k,
        upper: hi / (1.0 - hi) * k,
    })
}

/// a / pop_a - b / pop_b (per `per`), with SE = sqrt(a / pop_a^2 + b / pop_b^2).
pub fn rate_difference(
    a: u64,
    pop_a: f64,
    b: u64,
    pop_b: f64,
    per: f64,
    level: f64,
) -> Result<Estimate> {
    if pop_a <= 0.0 || pop_b <= 0.0 {
        return err("population must be positive");
    }
    let (af, bf) = (a as f64, b as f64);
    let rd = (af / pop_a - bf / pop_b) * per;
    let se = (af / pop_a.powi(2) + bf / pop_b.powi(2)).sqrt() * per;
    let half = normal_quantile(1.0 - alpha(level)? / 2.0)? * se;
    Ok(Estimate {
        value: rd,
        lower: rd - half,
        upper: rd + half,
    })
}

// ------------------------------------------------------------------------------------------ trend

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct TrendFit {
    pub apc: f64,
    pub lower: f64,
    pub upper: f64,
    pub slope: f64,
    pub se: f64,
    pub dispersion: f64,
    pub n: usize,
}

/// Fit log E[count] = log(population) + a + b * year by maximum likelihood; APC = 100 (e^b - 1).
pub fn poisson_trend(
    years: &[f64],
    counts: &[f64],
    populations: Option<&[f64]>,
    level: f64,
) -> Result<TrendFit> {
    let n = years.len();
    if n != counts.len() || populations.is_some_and(|p| p.len() != n) {
        return err("years, counts and populations must line up");
    }
    if n < 3 {
        return err("a trend needs at least three points");
    }
    if distinct(years) < 2 {
        return err("a trend needs at least two different years");
    }
    if counts.iter().any(|&c| c < 0.0) {
        return err("counts can't be negative");
    }
    let pops: Vec<f64> = populations.map_or_else(|| vec![1.0; n], <[f64]>::to_vec);
    if pops.iter().any(|&p| p <= 0.0) {
        return err("population must be positive");
    }
    let total = psum(counts.iter().copied());
    if total <= 0.0 {
        return err("every count is zero, so there is no trend to estimate");
    }
    let t_mean = psum(years.iter().copied()) / n as f64;
    let t: Vec<f64> = years.iter().map(|y| y - t_mean).collect();
    let logp: Vec<f64> = pops.iter().map(|p| p.ln()).collect();
    let mus = |a: f64, b: f64| -> Vec<f64> {
        logp.iter()
            .zip(&t)
            .map(|(lp, ti)| (lp + a + b * ti).exp())
            .collect()
    };
    let info = |mu: &[f64]| {
        (
            psum(mu.iter().copied()),
            psum(mu.iter().zip(&t).map(|(m, ti)| m * ti)),
            psum(mu.iter().zip(&t).map(|(m, ti)| m * ti * ti)),
        )
    };
    let mut a = (total / psum(pops.iter().copied())).ln();
    let mut b = 0.0_f64;
    let mut converged = false;
    for _ in 0..100 {
        let mu = mus(a, b);
        let u0 = psum(counts.iter().zip(&mu).map(|(c, m)| c - m));
        let u1 = psum(
            counts
                .iter()
                .zip(&mu)
                .zip(&t)
                .map(|((c, m), ti)| (c - m) * ti),
        );
        let (i00, i01, i11) = info(&mu);
        let det = i00 * i11 - i01 * i01;
        if det <= 0.0 {
            return err("the counts can't support a trend fit");
        }
        let da = (i11 * u0 - i01 * u1) / det;
        let db = (i00 * u1 - i01 * u0) / det;
        a += da;
        b += db;
        if b.abs() > 20.0 {
            return err("the counts can't support a trend fit (all cases fall at one end)");
        }
        if da.abs() < 1e-12 && db.abs() < 1e-12 {
            converged = true;
            break;
        }
    }
    if !converged {
        return err("the trend fit did not settle on an answer");
    }
    let mu = mus(a, b);
    let (i00, i01, i11) = info(&mu);
    let var_b = i00 / (i00 * i11 - i01 * i01);
    let dispersion =
        psum(counts.iter().zip(&mu).map(|(c, m)| (c - m).powi(2) / m)) / (n as f64 - 2.0);
    let se = (var_b * f64::max(1.0, dispersion)).sqrt();
    let q = 1.0 - alpha(level)? / 2.0;
    let quantile = if dispersion > 1.0 {
        t_quantile(q, n as f64 - 2.0)?
    } else {
        normal_quantile(q)?
    };
    let half = quantile * se;
    Ok(TrendFit {
        apc: 100.0 * b.exp_m1(),
        lower: 100.0 * (b - half).exp_m1(),
        upper: 100.0 * (b + half).exp_m1(),
        slope: b,
        se,
        dispersion,
        n,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct LineFit {
    pub change: f64,
    pub lower: f64,
    pub upper: f64,
    pub slope: f64,
    pub se: f64,
    pub n: usize,
    pub log_scale: bool,
}

fn line_fit(b: f64, half: f64, se: f64, n: usize, log_scale: bool) -> LineFit {
    if log_scale {
        LineFit {
            change: 100.0 * b.exp_m1(),
            lower: 100.0 * (b - half).exp_m1(),
            upper: 100.0 * (b + half).exp_m1(),
            slope: b,
            se,
            n,
            log_scale,
        }
    } else {
        LineFit {
            change: b,
            lower: b - half,
            upper: b + half,
            slope: b,
            se,
            n,
            log_scale,
        }
    }
}

fn check_line(times: &[f64], values: &[f64], log_scale: bool) -> Result<()> {
    if times.len() < 3 {
        return err("a trend needs at least three points");
    }
    if distinct(times) < 2 {
        return err("a trend needs at least two different times");
    }
    if log_scale && values.iter().any(|&v| v <= 0.0) {
        return err("a figure of zero has no logarithm, so a percent change can't be fitted");
    }
    Ok(())
}

/// Least-squares line through published figures (or their logarithms) with a t(n - 2) interval on the slope;
/// weighted by 1 / SE^2 when each figure's published interval is given.
pub fn least_squares_trend(
    times: &[f64],
    values: &[f64],
    log_scale: bool,
    intervals: Option<&[(f64, f64)]>,
    level: f64,
) -> Result<LineFit> {
    if let Some(iv) = intervals {
        return weighted_trend(times, values, iv, log_scale, level);
    }
    let n = times.len();
    if n != values.len() {
        return err("times and values must line up");
    }
    check_line(times, values, log_scale)?;
    let y: Vec<f64> = if log_scale {
        values.iter().map(|v| v.ln()).collect()
    } else {
        values.to_vec()
    };
    let nf = n as f64;
    let t_mean = psum(times.iter().copied()) / nf;
    let y_mean = psum(y.iter().copied()) / nf;
    let sxx = psum(times.iter().map(|t| (t - t_mean).powi(2)));
    let b = psum(
        times
            .iter()
            .zip(&y)
            .map(|(t, v)| (t - t_mean) * (v - y_mean)),
    ) / sxx;
    let a = y_mean - b * t_mean;
    let rss = psum(times.iter().zip(&y).map(|(t, v)| (v - a - b * t).powi(2)));
    let se = (rss / (nf - 2.0) / sxx).sqrt();
    let half = t_quantile(1.0 - alpha(level)? / 2.0, nf - 2.0)? * se;
    Ok(line_fit(b, half, se, n, log_scale))
}

fn weighted_trend(
    times: &[f64],
    values: &[f64],
    intervals: &[(f64, f64)],
    log_scale: bool,
    level: f64,
) -> Result<LineFit> {
    let n = times.len();
    if !(n == values.len() && n == intervals.len()) {
        return err("times, values and intervals must line up");
    }
    check_line(times, values, log_scale)?;
    let se: Vec<f64> = intervals
        .iter()
        .map(|&(lo, hi)| se_from_interval(lo, hi, level, log_scale))
        .collect::<Result<_>>()?;
    if se.iter().any(|&x| x <= 0.0) {
        return err("a published interval of zero width gives the point no weight to fit with");
    }
    let w: Vec<f64> = se.iter().map(|x| 1.0 / (x * x)).collect();
    let y: Vec<f64> = if log_scale {
        values.iter().map(|v| v.ln()).collect()
    } else {
        values.to_vec()
    };
    let sw = psum(w.iter().copied());
    let t_bar = psum(w.iter().zip(times).map(|(wi, t)| wi * t)) / sw;
    let y_bar = psum(w.iter().zip(&y).map(|(wi, v)| wi * v)) / sw;
    let sxx = psum(w.iter().zip(times).map(|(wi, t)| wi * (t - t_bar).powi(2)));
    let b = psum(
        w.iter()
            .zip(times)
            .zip(&y)
            .map(|((wi, t), v)| wi * (t - t_bar) * (v - y_bar)),
    ) / sxx;
    let a = y_bar - b * t_bar;
    let scale = psum(
        w.iter()
            .zip(times)
            .zip(&y)
            .map(|((wi, t), v)| wi * (v - a - b * t).powi(2)),
    ) / (n as f64 - 2.0);
    let se_b = (f64::max(1.0, scale) / sxx).sqrt();
    let half = t_quantile(1.0 - alpha(level)? / 2.0, n as f64 - 2.0)? * se_b;
    Ok(line_fit(b, half, se_b, n, log_scale))
}

fn se_from_interval(lower: f64, upper: f64, level: f64, log_scale: bool) -> Result<f64> {
    if lower > upper {
        return err("a published interval's lower limit is above its upper limit");
    }
    if log_scale && lower <= 0.0 {
        return err("a published interval reaching zero has no logarithm, so no ratio interval can be found");
    }
    let width = if log_scale {
        upper.ln() - lower.ln()
    } else {
        upper - lower
    };
    Ok(width / (2.0 * normal_quantile(1.0 - alpha(level)? / 2.0)?))
}

/// a / b with the interval of Altman and Bland (BMJ 2003).
pub fn ratio_of_estimates(
    a: f64,
    a_ci: (f64, f64),
    b: f64,
    b_ci: (f64, f64),
    level: f64,
) -> Result<Estimate> {
    if a <= 0.0 || b <= 0.0 {
        return err("a ratio needs two figures above zero");
    }
    let se = se_from_interval(a_ci.0, a_ci.1, level, true)?
        .hypot(se_from_interval(b_ci.0, b_ci.1, level, true)?);
    let half = normal_quantile(1.0 - alpha(level)? / 2.0)? * se;
    let r = a / b;
    Ok(Estimate {
        value: r,
        lower: r * (-half).exp(),
        upper: r * half.exp(),
    })
}

/// a - b with the interval of Altman and Bland (BMJ 2003).
pub fn difference_of_estimates(
    a: f64,
    a_ci: (f64, f64),
    b: f64,
    b_ci: (f64, f64),
    level: f64,
) -> Result<Estimate> {
    let se = se_from_interval(a_ci.0, a_ci.1, level, false)?
        .hypot(se_from_interval(b_ci.0, b_ci.1, level, false)?);
    let half = normal_quantile(1.0 - alpha(level)? / 2.0)? * se;
    Ok(Estimate {
        value: a - b,
        lower: a - b - half,
        upper: a - b + half,
    })
}

// ------------------------------------------------------------------------------------------ MMWR weeks

/// Days since 1970-01-01 of a proleptic Gregorian date (Hinnant's days_from_civil).
pub fn days_from_civil(y: i32, m: u32, d: u32) -> i64 {
    let y = i64::from(if m <= 2 { y - 1 } else { y });
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = i64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The (year, month, day) of a day count since 1970-01-01.
pub fn civil_from_days(z: i64) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    ((if m <= 2 { y + 1 } else { y }) as i32, m, d)
}

/// (MMWR year, MMWR week) of the Sunday-to-Saturday week holding the date: the year of the week's Wednesday.
pub fn mmwr_week(y: i32, m: u32, d: u32) -> (i32, u32) {
    let day = days_from_civil(y, m, d);
    let weekday_sun0 = (day + 4).rem_euclid(7); // 1970-01-01 was a Thursday
    let wednesday = day - weekday_sun0 + 3;
    let (wy, _, _) = civil_from_days(wednesday);
    let yday = wednesday - days_from_civil(wy, 1, 1);
    (wy, (yday / 7 + 1) as u32)
}

// ------------------------------------------------------------------------------------------ age adjustment

/// Directly age-standardised rate with the Fay-Feuer gamma interval.
pub fn direct_standardize(
    counts: &[u64],
    populations: &[f64],
    standard: &[f64],
    per: f64,
    level: f64,
) -> Result<Estimate> {
    if !(counts.len() == populations.len() && counts.len() == standard.len()) || counts.is_empty() {
        return err("counts, populations and standard weights must line up, one per age group");
    }
    if populations.iter().any(|&p| p <= 0.0) {
        return err("every age group needs a positive population");
    }
    if standard.iter().any(|&s| s < 0.0) || psum(standard.iter().copied()) <= 0.0 {
        return err("standard weights must be non-negative and not all zero");
    }
    let a = alpha(level)?;
    let total_std = psum(standard.iter().copied());
    let w: Vec<f64> = standard
        .iter()
        .zip(populations)
        .map(|(s, p)| s / (total_std * p))
        .collect();
    let y = psum(w.iter().zip(counts).map(|(wi, &d)| wi * d as f64));
    let v = psum(w.iter().zip(counts).map(|(wi, &d)| wi * wi * d as f64));
    let wm = w.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let lower = if y == 0.0 {
        0.0
    } else {
        gamma_quantile(a / 2.0, y * y / v)? * (v / y)
    };
    let upper = gamma_quantile(1.0 - a / 2.0, (y + wm).powi(2) / (v + wm * wm))?
        * ((v + wm * wm) / (y + wm));
    Ok(Estimate {
        value: y * per,
        lower: lower * per,
        upper: upper * per,
    })
}

// ------------------------------------------------------------------------------------------ aberrations

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Signal {
    pub current: f64,
    pub mean: f64,
    pub sd: f64,
    pub ratio: f64,
    pub lower_limit: f64,
    pub upper_limit: f64,
    pub flag: &'static str,
}

/// Stroup et al. 1989: the current 4-week total against historical 4-week totals.
pub fn historical_limits(current: f64, history: &[f64]) -> Result<Signal> {
    if history.len() < 2 {
        return err("historical limits need at least two historical totals");
    }
    if current < 0.0 || history.iter().any(|&h| h < 0.0) {
        return err("counts can't be negative");
    }
    let n = history.len() as f64;
    let mean = psum(history.iter().copied()) / n;
    if mean <= 0.0 {
        return err("no cases in any comparison period, so the ratio is undefined");
    }
    let sd = (psum(history.iter().map(|h| (h - mean).powi(2))) / (n - 1.0)).sqrt();
    let ratio = current / mean;
    let upper = 1.0 + 2.0 * sd / mean;
    let lower = f64::max(0.0, 1.0 - 2.0 * sd / mean);
    let flag = if ratio > upper {
        "above"
    } else if ratio < lower {
        "below"
    } else {
        "within"
    };
    Ok(Signal {
        current,
        mean,
        sd,
        ratio,
        lower_limit: lower,
        upper_limit: upper,
        flag,
    })
}

// ------------------------------------------------------------------------------------------ random draws

/// SplitMix64 (Steele, Lea and Flood 2014): repeatable simulation, never secrets.
#[derive(Debug, Clone)]
pub struct SplitMix64 {
    pub state: u64,
}

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn next64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn random(&mut self) -> f64 {
        (self.next64() >> 11) as f64 * 2f64.powi(-53)
    }
}

/// One standard normal by Box-Muller.
pub fn normal_draw(rng: &mut SplitMix64) -> f64 {
    let u1 = 1.0 - rng.random();
    let u2 = rng.random();
    (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
}

/// One Gamma(shape, 1) by Marsaglia and Tsang (2000), with their boost for a shape below 1.
pub fn gamma_draw(rng: &mut SplitMix64, shape: f64) -> Result<f64> {
    if shape.is_nan() || shape <= 0.0 || shape.is_infinite() {
        return err("a gamma shape must be a positive number");
    }
    if shape < 1.0 {
        let g = gamma_draw(rng, shape + 1.0)?;
        return Ok(g * (1.0 - rng.random()).powf(1.0 / shape));
    }
    let d = shape - 1.0 / 3.0;
    let c = 1.0 / (9.0 * d).sqrt();
    loop {
        let x = normal_draw(rng);
        let mut v = 1.0 + c * x;
        if v <= 0.0 {
            continue;
        }
        v = v * v * v;
        let u = 1.0 - rng.random();
        if u.ln() < 0.5 * x * x + d - d * v + d * v.ln() {
            return Ok(d * v);
        }
    }
}

/// How settled a choice among n options is: 0 for a coin toss, 1 when certain.
pub fn choice_confidence(p_max: f64, n: usize) -> Result<f64> {
    if n < 1 || !(0.0..=1.0).contains(&p_max) {
        return err("need at least one option and a probability between 0 and 1");
    }
    if n == 1 {
        return Ok(1.0);
    }
    let nf = n as f64;
    Ok(f64::max(0.0, (p_max - 1.0 / nf) / (1.0 - 1.0 / nf)))
}

// ------------------------------------------------------------------------------------------ standard populations

/// 2000 US standard population, 11 groups: (lowest age, highest age or None for "and over", weight per million).
pub const US2000_STD_11: [(u32, Option<u32>, u32); 11] = [
    (0, Some(0), 13_818),
    (1, Some(4), 55_317),
    (5, Some(14), 145_565),
    (15, Some(24), 138_646),
    (25, Some(34), 135_573),
    (35, Some(44), 162_613),
    (45, Some(54), 134_834),
    (55, Some(64), 87_247),
    (65, Some(74), 66_037),
    (75, Some(84), 44_842),
    (85, None, 15_508),
];

/// 2000 US standard population, 19 groups (NCI SEER).
pub const US2000_STD_19: [(u32, Option<u32>, u32); 19] = [
    (0, Some(0), 13_818),
    (1, Some(4), 55_317),
    (5, Some(9), 72_533),
    (10, Some(14), 73_032),
    (15, Some(19), 72_169),
    (20, Some(24), 66_478),
    (25, Some(29), 64_529),
    (30, Some(34), 71_044),
    (35, Some(39), 80_762),
    (40, Some(44), 81_851),
    (45, Some(49), 72_118),
    (50, Some(54), 62_716),
    (55, Some(59), 48_454),
    (60, Some(64), 38_793),
    (65, Some(69), 34_264),
    (70, Some(74), 31_773),
    (75, Some(79), 26_999),
    (80, Some(84), 17_842),
    (85, None, 15_508),
];

/// The 11-group standard as weights, in age order.
pub fn us2000_weights_11() -> Vec<f64> {
    US2000_STD_11
        .iter()
        .map(|&(_, _, w)| f64::from(w))
        .collect()
}
