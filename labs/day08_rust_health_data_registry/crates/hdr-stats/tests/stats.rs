//! Ported from the original's tests/test_stats.py: published tables, by-hand formulas and metamorphic relations.

use hdr_stats::*;
use proptest::prelude::*;

const Z95: f64 = 1.959963984540054;
const Z90: f64 = 1.6448536269514722;

fn close(a: f64, b: f64, rel: f64, abs: f64) -> bool {
    (a - b).abs() <= f64::max(rel * b.abs(), abs)
}

macro_rules! approx {
    ($a:expr, $b:expr) => {
        approx!($a, $b, rel = 1e-6)
    };
    ($a:expr, $b:expr, rel = $r:expr) => {{
        let (a, b) = ($a as f64, $b as f64);
        assert!(close(a, b, $r, 1e-12), "{a} != {b} (rel {})", $r);
    }};
    ($a:expr, $b:expr, abs = $t:expr) => {{
        let (a, b) = ($a as f64, $b as f64);
        assert!((a - b).abs() <= $t, "{a} != {b} (abs {})", $t);
    }};
}

#[test]
fn garwood_matches_published_table() {
    let table = [
        (0, 0.0, 3.689),
        (1, 0.0253, 5.572),
        (2, 0.2422, 7.225),
        (5, 1.623, 11.668),
        (10, 4.795, 18.390),
        (20, 12.217, 30.888),
    ];
    for (k, lo, hi) in table {
        let (l, h) = poisson_exact_ci(k, 0.95).unwrap();
        approx!(l, lo, abs = 6e-4);
        approx!(h, hi, abs = 6e-4);
    }
}

#[test]
fn chi2_and_normal_quantiles_match_tables() {
    approx!(chi2_quantile(0.95, 1.0).unwrap(), 3.841459, abs = 1e-6);
    approx!(chi2_quantile(0.975, 10.0).unwrap(), 20.483177, abs = 1e-6);
    approx!(chi2_quantile(0.025, 10.0).unwrap(), 3.246973, abs = 1e-6);
    approx!(normal_quantile(0.975).unwrap(), Z95, abs = 1e-10);
    approx!(normal_quantile(0.95).unwrap(), Z90, abs = 1e-10);
    approx!(normal_quantile(0.5).unwrap(), 0.0, abs = 1e-12);
}

#[test]
fn gamma_cdf_closed_forms() {
    for x in [0.1, 0.5, 1.0, 2.5, 7.0] {
        approx!(gamma_cdf(x, 1.0).unwrap(), 1.0 - (-x).exp(), rel = 1e-12);
        approx!(
            gamma_cdf(x, 0.5).unwrap(),
            libm::erf(f64::sqrt(x)),
            rel = 1e-12
        );
    }
    assert_eq!(gamma_cdf(0.0, 2.0).unwrap(), 0.0);
    assert_eq!(gamma_cdf(-1.0, 2.0).unwrap(), 0.0);
}

#[test]
fn crude_rate_is_count_over_population_with_scaled_garwood() {
    let est = crude_rate(10, 250_000.0, 100_000.0, 0.95).unwrap();
    approx!(est.value, 4.0);
    approx!(est.lower, 4.795388696 / 2.5, rel = 1e-8);
    approx!(est.upper, 18.390356042 / 2.5, rel = 1e-8);
    approx!(crude_rate(10, 250_000.0, 1000.0, 0.95).unwrap().value, 0.04);
}

#[test]
fn smoke_journey_rate_21_in_a_million() {
    // The C. auris journey pins 21 cases in 1,000,000 to 2.1 (1.3, 3.21) per 100,000.
    let est = crude_rate(21, 1_000_000.0, 100_000.0, 0.95).unwrap();
    assert_eq!(
        format!("{:.1} {:.1} {:.2}", est.value, est.lower, est.upper),
        "2.1 1.3 3.21"
    );
}

#[test]
fn rate_ratio_and_difference_rothman_example() {
    let rr = rate_ratio(41, 28_010.0, 15, 19_017.0, 0.90).unwrap();
    let rd = rate_difference(41, 28_010.0, 15, 19_017.0, 100_000.0, 0.90).unwrap();
    let r2 = |x: f64| (x * 100.0).round() / 100.0;
    assert_eq!(
        (r2(rr.value), r2(rr.lower), r2(rr.upper)),
        (1.86, 1.13, 3.05)
    );
    approx!(rd.value, 68.0, abs = 0.51);
    assert_eq!((rd.lower.round(), rd.upper.round()), (17.0, 118.0));
    let (ir1, ir0) = (41.0 / 28_010.0, 15.0 / 19_017.0);
    let se_log = (1.0_f64 / 41.0 + 1.0 / 15.0).sqrt();
    approx!(rr.lower, ir1 / ir0 * (-Z90 * se_log).exp(), rel = 1e-9);
    approx!(rr.upper, ir1 / ir0 * (Z90 * se_log).exp(), rel = 1e-9);
}

#[test]
fn trend_recovers_an_exact_exponential_and_widens_for_overdispersion() {
    let years = [2010.0, 2011.0, 2012.0, 2013.0, 2014.0];
    let counts: Vec<f64> = (0..5).map(|i| 100.0 * 1.05f64.powi(i)).collect();
    let exact = poisson_trend(&years, &counts, None, 0.95).unwrap();
    approx!(exact.apc, 5.0, abs = 1e-9);
    approx!(exact.dispersion, 0.0, abs = 1e-12);
    let noisy = poisson_trend(&years, &[100.0, 160.0, 90.0, 170.0, 115.0], None, 0.95).unwrap();
    assert!(noisy.dispersion > 1.0);
}

#[test]
fn trend_metamorphic_relations() {
    let years = [2015.0, 2016.0, 2017.0, 2018.0, 2019.0];
    let counts = [40.0, 44.0, 47.0, 55.0, 58.0];
    let pops = [2e5, 2.02e5, 2.05e5, 2.06e5, 2.1e5];
    let base = poisson_trend(&years, &counts, Some(&pops), 0.95).unwrap();
    let scaled: Vec<f64> = pops.iter().map(|p| p * 7.0).collect();
    approx!(
        poisson_trend(&years, &counts, Some(&scaled), 0.95)
            .unwrap()
            .apc,
        base.apc,
        rel = 1e-9
    );
    let rev: Vec<f64> = years.iter().map(|y| -y).collect();
    approx!(
        poisson_trend(&rev, &counts, Some(&pops), 0.95)
            .unwrap()
            .slope,
        -base.slope,
        rel = 1e-9
    );
    let doubled: Vec<f64> = counts.iter().map(|c| 2.0 * c).collect();
    let d = poisson_trend(&years, &doubled, Some(&pops), 0.95).unwrap();
    approx!(d.apc, base.apc, rel = 1e-9);
    approx!(
        d.se.powi(2) / d.dispersion.max(1.0),
        base.se.powi(2) / base.dispersion.max(1.0) / 2.0,
        rel = 1e-6
    );
    let narrower = poisson_trend(&years, &counts, Some(&pops), 0.80).unwrap();
    assert!(
        base.lower < narrower.lower
            && narrower.lower < narrower.upper
            && narrower.upper < base.upper
    );
}

#[test]
fn trend_refuses_what_it_cannot_fit() {
    assert!(poisson_trend(&[2020.0, 2021.0], &[1.0, 2.0], None, 0.95).is_err());
    assert!(poisson_trend(&[2020.0, 2020.0, 2020.0], &[1.0, 2.0, 3.0], None, 0.95).is_err());
    assert!(poisson_trend(&[1.0, 2.0, 3.0], &[0.0, 0.0, 0.0], None, 0.95).is_err());
    assert!(poisson_trend(&[1.0, 2.0, 3.0], &[1.0, -2.0, 3.0], None, 0.95).is_err());
}

#[test]
fn standard_populations_sum_to_a_million() {
    assert_eq!(US2000_STD_11.iter().map(|x| x.2).sum::<u32>(), 1_000_000);
    assert_eq!(US2000_STD_19.iter().map(|x| x.2).sum::<u32>(), 1_000_000);
}

#[test]
fn single_group_standardisation_reduces_to_garwood() {
    let one = direct_standardize(&[10], &[250_000.0], &[1.0], 100_000.0, 0.95).unwrap();
    approx!(one.lower, 4.795388696 / 2.5, rel = 1e-8);
    approx!(one.upper, 18.390356042 / 2.5, rel = 1e-8);
    let zero = direct_standardize(&[0], &[100_000.0], &[1.0], 100_000.0, 0.95).unwrap();
    assert_eq!((zero.value, zero.lower), (0.0, 0.0));
    approx!(zero.upper, 3.688879, rel = 1e-6);
    assert!(direct_standardize(&[], &[], &[], 1e5, 0.95).is_err());
    assert!(direct_standardize(&[1], &[0.0], &[1.0], 1e5, 0.95).is_err());
}

#[test]
fn historical_limits_by_hand() {
    let history = [
        10.0, 12.0, 9.0, 11.0, 14.0, 8.0, 10.0, 13.0, 12.0, 9.0, 11.0, 10.0, 12.0, 15.0, 9.0,
    ];
    let sig = historical_limits(20.0, &history).unwrap();
    assert_eq!(sig.flag, "above");
    assert_eq!(historical_limits(11.0, &history).unwrap().flag, "within");
    assert_eq!(historical_limits(5.0, &history).unwrap().flag, "below");
    let on_edge = sig.mean + 2.0 * sig.sd;
    assert_eq!(historical_limits(on_edge, &history).unwrap().flag, "within");
    let wide = historical_limits(0.0, &[0.0, 0.0, 30.0, 0.0, 0.0]).unwrap();
    assert!(wide.lower_limit == 0.0 && wide.flag == "within");
    for (cur, hist) in [
        (3.0, vec![1.0]),
        (3.0, vec![0.0, 0.0, 0.0]),
        (-1.0, vec![1.0, 2.0]),
        (1.0, vec![1.0, -2.0]),
    ] {
        assert!(historical_limits(cur, &hist).is_err());
    }
}

#[test]
fn clopper_pearson_matches_tables() {
    for ((x, n), (lo, hi)) in [
        ((0, 10), (0.0, 0.3085)),
        ((1, 10), (0.0025, 0.4450)),
        ((5, 10), (0.1871, 0.8129)),
        ((2, 20), (0.0123, 0.3170)),
        ((10, 10), (0.6915, 1.0)),
    ] {
        let (l, h) = binomial_exact_ci(x, n, 0.95).unwrap();
        approx!(l, lo, abs = 6e-5);
        approx!(h, hi, abs = 6e-5);
    }
}

#[test]
fn exact_rate_ratio_boundaries() {
    let est = rate_ratio_exact(3, 40_000.0, 12, 100_000.0, 0.95).unwrap();
    let approxm = rate_ratio(3, 40_000.0, 12, 100_000.0, 0.95).unwrap();
    assert!(est.lower < approxm.lower && est.upper > approxm.upper);
    let zero = rate_ratio_exact(0, 1.0, 4, 1.0, 0.95).unwrap();
    assert!(zero.value == 0.0 && zero.lower == 0.0 && zero.upper.is_finite());
    assert!(rate_ratio_exact(1, 1.0, 0, 1.0, 0.95).is_err());
}

#[test]
fn mmwr_weeks_follow_cdc() {
    assert_eq!(mmwr_week(2024, 1, 1), (2024, 1)); // Monday of a week whose Wednesday is 3 Jan
    assert_eq!(mmwr_week(2022, 1, 1), (2021, 52)); // Saturday: the week belongs to 2021
    assert_eq!(mmwr_week(2020, 12, 31), (2020, 53));
    assert_eq!(mmwr_week(2026, 12, 20), (2026, 51));
}

#[test]
fn splitmix_is_repeatable() {
    let mut a = SplitMix64::new(42);
    let mut b = SplitMix64::new(42);
    for _ in 0..100 {
        assert_eq!(a.next64(), b.next64());
    }
    let mut r = SplitMix64::new(7);
    let g = gamma_draw(&mut r, 0.5).unwrap();
    assert!(g > 0.0);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn garwood_brackets_the_count_and_grows_with_it(k in 0u64..2000) {
        let (lo, hi) = poisson_exact_ci(k, 0.95).unwrap();
        let (lo2, hi2) = poisson_exact_ci(k + 1, 0.95).unwrap();
        prop_assert!(lo <= k as f64 && (k as f64) < hi);
        prop_assert!(lo < lo2 || k == 0);
        prop_assert!(hi < hi2);
        prop_assert!(poisson_exact_ci(k, 0.9).unwrap().1 < hi);
    }

    #[test]
    fn ratio_and_difference_symmetries(a in 1u64..5000, b in 1u64..5000, pa in 1e3f64..1e8, pb in 1e3f64..1e8) {
        let fwd = rate_ratio(a, pa, b, pb, 0.95).unwrap();
        let back = rate_ratio(b, pb, a, pa, 0.95).unwrap();
        prop_assert!(close(fwd.value, 1.0 / back.value, 1e-9, 0.0));
        prop_assert!(close(fwd.lower, 1.0 / back.upper, 1e-9, 0.0));
        let d1 = rate_difference(a, pa, b, pb, 1e5, 0.95).unwrap();
        let d2 = rate_difference(b, pb, a, pa, 1e5, 0.95).unwrap();
        prop_assert!(close(d1.value, -d2.value, 1e-9, 1e-9));
        prop_assert!(d1.lower <= d1.value && d1.value <= d1.upper);
    }

    #[test]
    fn historical_limits_ignore_scale(hist in proptest::collection::vec(1u32..500, 15), cur in 0u32..1000, k in 2u32..9) {
        let h: Vec<f64> = hist.iter().map(|&x| f64::from(x)).collect();
        let hk: Vec<f64> = hist.iter().map(|&x| f64::from(x * k)).collect();
        let a = historical_limits(f64::from(cur), &h).unwrap();
        let b = historical_limits(f64::from(cur * k), &hk).unwrap();
        prop_assert!(close(b.ratio, a.ratio, 1e-9, 1e-12));
        prop_assert_eq!(a.flag, b.flag);
    }
}
