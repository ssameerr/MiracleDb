//! Advanced Machine Learning Utilities
//!
//! Pure-Rust building blocks for online experimentation, incremental modeling,
//! local feature attribution, and embedding-based recommendations:
//! - [`ABTestRouter`]: deterministic weighted A/B assignment and conversion tracking
//! - [`OnlineLinearModel`]: SGD linear regression/classification with L2 regularization
//! - [`explain_linear_shap`] & [`explain_local_lime`]: exact linear SHAP and local LIME attributions
//! - [`CosineRecommender`]: top-k nearest-neighbor recommender reusing [`crate::udf::vector::cosine_similarity`]

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::udf::vector::cosine_similarity;

// ---------------------------------------------------------------------------
// Deterministic Hashing & PRNG Helpers
// ---------------------------------------------------------------------------

/// FNV-1a 64-bit hash with length-prefixed framing for `(experiment, user_id)`.
fn hash_assignment(experiment: &str, user_id: &str) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;

    let mut hash = FNV_OFFSET;
    for part in [experiment.as_bytes(), user_id.as_bytes()] {
        for b in (part.len() as u64).to_le_bytes() {
            hash ^= b as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        for &b in part {
            hash ^= b as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
    }
    splitmix64(hash)
}

#[inline]
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

struct DeterministicRng {
    state: u64,
    spare_normal: Option<f64>,
}

impl DeterministicRng {
    fn new(seed: u64) -> Self {
        Self {
            state: seed,
            spare_normal: None,
        }
    }

    /// Uniform float in `(0, 1)`.
    fn next_uniform(&mut self) -> f64 {
        self.state = splitmix64(self.state);
        // Use the top 53 bits for full f64 mantissa precision, keeping > 0.
        let bits = (self.state >> 11) | 1;
        bits as f64 / ((1u64 << 53) as f64 + 1.0)
    }

    /// Standard normal `N(0, 1)` via Box-Muller transform.
    fn next_normal(&mut self) -> f64 {
        if let Some(z) = self.spare_normal.take() {
            return z;
        }
        let u1 = self.next_uniform().max(1e-12);
        let u2 = self.next_uniform();
        let radius = (-2.0 * u1.ln()).sqrt();
        let theta = 2.0 * std::f64::consts::PI * u2;
        self.spare_normal = Some(radius * theta.sin());
        radius * theta.cos()
    }
}

// ---------------------------------------------------------------------------
// 1. A/B Test Router
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct VariantStats {
    trials: u64,
    conversions: u64,
}

/// Per-variant metrics reported by [`ABTestRouter::summary`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VariantSummary {
    pub variant: String,
    pub weight: f64,
    pub trials: u64,
    pub conversions: u64,
    pub conversion_rate: Option<f64>,
}

/// Aggregated experiment summary returned by [`ABTestRouter::summary`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ABTestSummary {
    pub experiment: String,
    pub total_trials: u64,
    pub total_conversions: u64,
    pub leading_variant: Option<String>,
    pub variants: Vec<VariantSummary>,
}

/// Deterministic weighted A/B test router with outcome tracking.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ABTestRouter {
    experiment: String,
    variants: Vec<(String, f64)>,
    stats: HashMap<String, VariantStats>,
}

impl ABTestRouter {
    /// Create a new router for `experiment` with `(variant_name, weight)` pairs.
    ///
    /// Non-finite or negative weights are clamped to `0.0`.
    pub fn new(experiment: impl Into<String>, variants: Vec<(String, f64)>) -> Self {
        let sanitized = variants
            .into_iter()
            .map(|(name, w)| {
                let clean = if w.is_finite() && w > 0.0 { w } else { 0.0 };
                (name, clean)
            })
            .collect();
        Self {
            experiment: experiment.into(),
            variants: sanitized,
            stats: HashMap::new(),
        }
    }

    /// Name of the experiment.
    pub fn experiment(&self) -> &str {
        &self.experiment
    }

    /// Deterministically assign `user_id` to a variant based on configured weights.
    ///
    /// Returns `None` if no variant has a positive weight.
    pub fn assign(&self, user_id: &str) -> Option<&str> {
        let total_weight: f64 = self.variants.iter().map(|(_, w)| *w).sum();
        if total_weight <= 0.0 {
            return None;
        }
        let h = hash_assignment(&self.experiment, user_id);
        let unit = (h >> 11) as f64 / (1u64 << 53) as f64;
        let target = unit * total_weight;

        let mut cumulative = 0.0;
        let mut last_positive: Option<&str> = None;
        for (name, weight) in &self.variants {
            if *weight <= 0.0 {
                continue;
            }
            last_positive = Some(name.as_str());
            cumulative += *weight;
            if target < cumulative {
                return Some(name.as_str());
            }
        }
        last_positive
    }

    /// Record an observed outcome for `variant`.
    pub fn record_outcome(&mut self, variant: &str, converted: bool) {
        let entry = self.stats.entry(variant.to_string()).or_default();
        entry.trials += 1;
        if converted {
            entry.conversions += 1;
        }
    }

    /// Conversion rate (`conversions / trials`) for `variant`, or `None` if no trials recorded.
    pub fn conversion_rate(&self, variant: &str) -> Option<f64> {
        let s = self.stats.get(variant)?;
        if s.trials == 0 {
            None
        } else {
            Some(s.conversions as f64 / s.trials as f64)
        }
    }

    /// Compute an aggregated summary across all configured (and observed) variants.
    pub fn summary(&self) -> ABTestSummary {
        let mut seen = HashSet::new();
        let mut variant_summaries = Vec::with_capacity(self.variants.len());
        let mut total_trials = 0u64;
        let mut total_conversions = 0u64;
        let mut leading_variant: Option<String> = None;
        let mut leading_rate = f64::NEG_INFINITY;

        for (name, weight) in &self.variants {
            seen.insert(name.as_str());
            let (trials, conversions) = self
                .stats
                .get(name)
                .map_or((0, 0), |s| (s.trials, s.conversions));
            let rate = if trials > 0 {
                Some(conversions as f64 / trials as f64)
            } else {
                None
            };
            total_trials += trials;
            total_conversions += conversions;
            if let Some(r) = rate {
                if r > leading_rate {
                    leading_rate = r;
                    leading_variant = Some(name.clone());
                }
            }
            variant_summaries.push(VariantSummary {
                variant: name.clone(),
                weight: *weight,
                trials,
                conversions,
                conversion_rate: rate,
            });
        }

        let mut extras: Vec<&String> = self
            .stats
            .keys()
            .filter(|k| !seen.contains(k.as_str()))
            .collect();
        extras.sort();
        for name in extras {
            let s = &self.stats[name];
            let rate = if s.trials > 0 {
                Some(s.conversions as f64 / s.trials as f64)
            } else {
                None
            };
            total_trials += s.trials;
            total_conversions += s.conversions;
            if let Some(r) = rate {
                if r > leading_rate {
                    leading_rate = r;
                    leading_variant = Some(name.clone());
                }
            }
            variant_summaries.push(VariantSummary {
                variant: name.clone(),
                weight: 0.0,
                trials: s.trials,
                conversions: s.conversions,
                conversion_rate: rate,
            });
        }

        ABTestSummary {
            experiment: self.experiment.clone(),
            total_trials,
            total_conversions,
            leading_variant,
            variants: variant_summaries,
        }
    }
}

// ---------------------------------------------------------------------------
// 2. Online Linear Model (SGD with L2 regularization)
// ---------------------------------------------------------------------------

/// Incremental linear model updated via stochastic gradient descent (SGD)
/// with L2 regularization on weights.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnlineLinearModel {
    pub weights: Vec<f64>,
    pub bias: f64,
    pub learning_rate: f64,
    pub l2: f64,
}

impl OnlineLinearModel {
    /// Initialize a zero-weighted model for `num_features` inputs.
    pub fn new(num_features: usize, learning_rate: f64, l2: f64) -> Self {
        Self {
            weights: vec![0.0; num_features],
            bias: 0.0,
            learning_rate,
            l2,
        }
    }

    /// Compute the linear prediction `bias + dot(weights, features)`.
    pub fn predict(&self, features: &[f64]) -> Result<f64, String> {
        if features.len() != self.weights.len() {
            return Err(format!(
                "Feature dimension mismatch: expected {}, got {}",
                self.weights.len(),
                features.len()
            ));
        }
        let dot: f64 = self
            .weights
            .iter()
            .zip(features.iter())
            .map(|(w, x)| w * x)
            .sum();
        Ok(self.bias + dot)
    }

    /// Perform one SGD step on `(features, target)` under squared error loss
    /// with L2 penalty on weights (bias unregularized).
    ///
    /// Returns the prediction error `prediction - target` prior to the update.
    pub fn partial_fit(&mut self, features: &[f64], target: f64) -> Result<f64, String> {
        let prediction = self.predict(features)?;
        let error = prediction - target;
        let lr = self.learning_rate;
        let l2 = self.l2;

        for (w, &x) in self.weights.iter_mut().zip(features.iter()) {
            let grad = error * x + l2 * *w;
            *w -= lr * grad;
        }
        self.bias -= lr * error;
        Ok(error)
    }
}

// ---------------------------------------------------------------------------
// 3. Model Explainability (Linear SHAP & Local LIME)
// ---------------------------------------------------------------------------

/// Attribution of a single feature to a model prediction.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FeatureAttribution {
    pub feature: String,
    pub contribution: f64,
    pub baseline: f64,
}

/// Exact linear SHAP values: `phi_i = w_i * (x_i - baseline_i)`.
///
/// Satisfies additivity: `sum(phi_i) + f(baseline) == f(features)`.
pub fn explain_linear_shap(
    weights: &[f64],
    bias: f64,
    features: &[f64],
    baseline: &[f64],
    names: &[String],
) -> Result<Vec<FeatureAttribution>, String> {
    let n = weights.len();
    if features.len() != n || baseline.len() != n || names.len() != n {
        return Err(format!(
            "Length mismatch in explain_linear_shap: weights={}, features={}, baseline={}, names={}",
            n,
            features.len(),
            baseline.len(),
            names.len()
        ));
    }
    if !bias.is_finite() {
        return Err("Bias must be finite".to_string());
    }

    let attributions = (0..n)
        .map(|i| FeatureAttribution {
            feature: names[i].clone(),
            contribution: weights[i] * (features[i] - baseline[i]),
            baseline: baseline[i],
        })
        .collect();
    Ok(attributions)
}

/// Solve `A x = b` in place via Gaussian elimination with partial pivoting.
fn solve_linear_system(mut a: Vec<Vec<f64>>, mut b: Vec<f64>) -> Option<Vec<f64>> {
    let n = b.len();
    for col in 0..n {
        let mut pivot_row = col;
        let mut max_abs = a[col][col].abs();
        for (row, r_vals) in a.iter().enumerate().skip(col + 1) {
            let val = r_vals[col].abs();
            if val > max_abs {
                max_abs = val;
                pivot_row = row;
            }
        }
        if max_abs < 1e-15 {
            return None;
        }
        if pivot_row != col {
            a.swap(col, pivot_row);
            b.swap(col, pivot_row);
        }
        let pivot = a[col][col];
        for row in (col + 1)..n {
            let factor = a[row][col] / pivot;
            a[row][col] = 0.0;
            for k in (col + 1)..n {
                a[row][k] -= factor * a[col][k];
            }
            b[row] -= factor * b[col];
        }
    }

    let mut x = vec![0.0; n];
    for row in (0..n).rev() {
        let mut sum = b[row];
        for k in (row + 1)..n {
            sum -= a[row][k] * x[k];
        }
        x[row] = sum / a[row][row];
    }
    Some(x)
}

/// Local Interpretable Model-Agnostic Explanations (LIME) via weighted ridge
/// regression on deterministic Gaussian perturbations around `instance`.
///
/// The ridge fit is performed in standardized perturbation space `z ~ N(0, I)`
/// and rescaled by `1 / scale`, yielding local linear sensitivities
/// `contribution ≈ ∂f/∂x_i` anchored at `baseline = instance[i]`.
pub fn explain_local_lime<F: Fn(&[f64]) -> f64>(
    model_fn: F,
    instance: &[f64],
    names: &[String],
    num_samples: usize,
    scale: f64,
    seed: u64,
) -> Vec<FeatureAttribution> {
    let n = instance.len();
    if n == 0 {
        return Vec::new();
    }
    if num_samples == 0 || !scale.is_finite() || scale.abs() == 0.0 {
        return (0..n)
            .map(|i| FeatureAttribution {
                feature: names.get(i).cloned().unwrap_or_else(|| format!("f{}", i)),
                contribution: 0.0,
                baseline: instance[i],
            })
            .collect();
    }

    let dim = n + 1; // [intercept, z_0, ..., z_{n-1}]
    let mut xtx = vec![vec![0.0; dim]; dim];
    let mut xty = vec![0.0; dim];
    let mut rng = DeterministicRng::new(seed);
    let mut perturbed = vec![0.0; n];
    let mut row = vec![0.0; dim];
    row[0] = 1.0;

    let kernel_width = (0.75 * (n as f64).sqrt()).max(1e-6);
    let kw_sq = kernel_width * kernel_width;

    for sample_idx in 0..num_samples {
        let mut dist_sq = 0.0;
        for i in 0..n {
            let zi = if sample_idx == 0 {
                0.0
            } else {
                rng.next_normal()
            };
            row[i + 1] = zi;
            perturbed[i] = instance[i] + zi * scale;
            dist_sq += zi * zi;
        }
        let y = model_fn(&perturbed);
        let w = (-dist_sq / kw_sq).exp();

        for r in 0..dim {
            let wr = w * row[r];
            xty[r] += wr * y;
            for c in r..dim {
                xtx[r][c] += wr * row[c];
            }
        }
    }

    // Symmetrize and add ridge penalty on feature slopes (leave intercept unregularized).
    let ridge = 1e-4;
    for r in 0..dim {
        for c in 0..r {
            xtx[r][c] = xtx[c][r];
        }
        if r > 0 {
            xtx[r][r] += ridge;
        }
    }

    let coeffs = solve_linear_system(xtx, xty).unwrap_or_else(|| vec![0.0; dim]);

    (0..n)
        .map(|i| FeatureAttribution {
            feature: names.get(i).cloned().unwrap_or_else(|| format!("f{}", i)),
            contribution: coeffs[i + 1] / scale,
            baseline: instance[i],
        })
        .collect()
}

// ---------------------------------------------------------------------------
// 4. Cosine Similarity Recommender
// ---------------------------------------------------------------------------

/// In-memory top-k item recommender backed by [`crate::udf::vector::cosine_similarity`].
#[derive(Debug, Clone, Default)]
pub struct CosineRecommender {
    items: HashMap<String, Vec<f32>>,
}

impl CosineRecommender {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or replace an item embedding.
    pub fn add_item(&mut self, id: impl Into<String>, embedding: Vec<f32>) {
        self.items.insert(id.into(), embedding);
    }

    /// Number of indexed items.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether the recommender holds no items.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Return up to `top_k` `(item_id, score)` pairs ordered by descending cosine similarity,
    /// skipping any ids listed in `exclude` and any embeddings whose length differs from `query`.
    pub fn recommend(&self, query: &[f32], top_k: usize, exclude: &[String]) -> Vec<(String, f32)> {
        if top_k == 0 || query.is_empty() {
            return Vec::new();
        }
        let excluded: HashSet<&str> = exclude.iter().map(String::as_str).collect();
        let mut scored: Vec<(String, f32)> = self
            .items
            .iter()
            .filter(|(id, emb)| !excluded.contains(id.as_str()) && emb.len() == query.len())
            .map(|(id, emb)| (id.clone(), cosine_similarity(query, emb)))
            .collect();

        scored.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        scored.truncate(top_k);
        scored
    }
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ab_test_router_deterministic_split_and_metrics() {
        let variants = vec![
            ("control".to_string(), 0.5),
            ("treatment".to_string(), 0.5),
        ];
        let mut router = ABTestRouter::new("checkout_v2", variants.clone());
        let router_clone = ABTestRouter::new("checkout_v2", variants);

        let mut control_count = 0usize;
        let mut treatment_count = 0usize;
        for i in 0..1000 {
            let user = format!("user_{}", i);
            let a = router.assign(&user).expect("should assign variant");
            let b = router_clone.assign(&user).expect("should assign variant");
            assert_eq!(a, b, "assignment must be deterministic for {}", user);
            match a {
                "control" => control_count += 1,
                "treatment" => treatment_count += 1,
                other => panic!("unexpected variant: {}", other),
            }
        }
        // With 1000 users and 50/50 weights, each bucket should be well within [400, 600].
        assert!((400..=600).contains(&control_count), "control={}", control_count);
        assert!(
            (400..=600).contains(&treatment_count),
            "treatment={}",
            treatment_count
        );

        assert_eq!(router.conversion_rate("control"), None);
        router.record_outcome("control", true);
        router.record_outcome("control", false);
        router.record_outcome("treatment", true);
        router.record_outcome("treatment", true);
        router.record_outcome("treatment", false);

        assert_eq!(router.conversion_rate("control"), Some(0.5));
        let treat_rate = router.conversion_rate("treatment").unwrap();
        assert!((treat_rate - (2.0 / 3.0)).abs() < 1e-12);

        let summary = router.summary();
        assert_eq!(summary.experiment, "checkout_v2");
        assert_eq!(summary.total_trials, 5);
        assert_eq!(summary.total_conversions, 3);
        assert_eq!(summary.leading_variant.as_deref(), Some("treatment"));
        assert_eq!(summary.variants.len(), 2);

        let empty_router = ABTestRouter::new("empty", vec![]);
        assert_eq!(empty_router.assign("u1"), None);
    }

    #[test]
    fn online_linear_model_converges_on_line() {
        let mut model = OnlineLinearModel::new(1, 0.05, 0.0);
        // Fit y = 2x + 1 over repeated passes.
        for epoch in 0..400 {
            let x = ((epoch % 11) as f64 - 5.0) * 0.4;
            let y = 2.0 * x + 1.0;
            let _err = model.partial_fit(&[x], y).expect("dimension matches");
        }
        assert!(
            (model.weights[0] - 2.0).abs() < 1e-2,
            "expected weight ~2.0, got {}",
            model.weights[0]
        );
        assert!(
            (model.bias - 1.0).abs() < 1e-2,
            "expected bias ~1.0, got {}",
            model.bias
        );
        let pred = model.predict(&[3.0]).unwrap();
        assert!((pred - 7.0).abs() < 0.05, "expected ~7.0, got {}", pred);
        assert!(model.predict(&[1.0, 2.0]).is_err());
        assert!(model.partial_fit(&[1.0, 2.0], 3.0).is_err());
    }

    #[test]
    fn linear_shap_exact_additivity() {
        let weights = vec![1.5, -2.0, 0.75];
        let bias = 4.2;
        let features = vec![3.0, 5.0, -1.0];
        let baseline = vec![1.0, 2.0, 0.5];
        let names = vec![
            "price".to_string(),
            "latency".to_string(),
            "rating".to_string(),
        ];

        let attrs = explain_linear_shap(&weights, bias, &features, &baseline, &names)
            .expect("valid lengths");
        assert_eq!(attrs.len(), 3);

        let f_x: f64 = bias
            + weights
                .iter()
                .zip(features.iter())
                .map(|(w, x)| w * x)
                .sum::<f64>();
        let f_baseline: f64 = bias
            + weights
                .iter()
                .zip(baseline.iter())
                .map(|(w, b)| w * b)
                .sum::<f64>();
        let phi_sum: f64 = attrs.iter().map(|a| a.contribution).sum();

        assert!(
            ((phi_sum + f_baseline) - f_x).abs() < 1e-12,
            "SHAP additivity violated: {} + {} != {}",
            phi_sum,
            f_baseline,
            f_x
        );
        assert_eq!(attrs[0].feature, "price");
        assert_eq!(attrs[0].baseline, 1.0);
        assert!((attrs[0].contribution - 3.0).abs() < 1e-12);
        assert!(explain_linear_shap(&weights, bias, &[1.0], &baseline, &names).is_err());
    }

    #[test]
    fn lime_identifies_dominant_feature() {
        let names = vec![
            "noise_a".to_string(),
            "dominant".to_string(),
            "noise_b".to_string(),
        ];
        let model_fn = |x: &[f64]| 0.2 * x[0] + 10.0 * x[1] - 0.1 * x[2] + 3.0;
        let instance = vec![1.0, 0.0, 2.0];

        let attrs = explain_local_lime(model_fn, &instance, &names, 200, 0.5, 42);
        assert_eq!(attrs.len(), 3);

        let top = attrs
            .iter()
            .max_by(|a, b| a.contribution.abs().total_cmp(&b.contribution.abs()))
            .unwrap();
        assert_eq!(top.feature, "dominant");
        assert!(
            (top.contribution - 10.0).abs() < 0.1,
            "expected dominant contribution ~10.0, got {}",
            top.contribution
        );

        // Determinism check with the same seed.
        let attrs_again = explain_local_lime(model_fn, &instance, &names, 200, 0.5, 42);
        assert_eq!(attrs, attrs_again);
    }

    #[test]
    fn cosine_recommender_ranks_nearest_first_and_excludes() {
        let mut rec = CosineRecommender::new();
        rec.add_item("exact", vec![1.0, 0.0, 0.0]);
        rec.add_item("close", vec![0.9, 0.2, 0.0]);
        rec.add_item("orthogonal", vec![0.0, 1.0, 0.0]);
        rec.add_item("opposite", vec![-1.0, 0.0, 0.0]);
        rec.add_item("wrong_dim", vec![1.0, 0.0]);

        assert_eq!(rec.len(), 5);
        assert!(!rec.is_empty());

        let query = vec![1.0, 0.0, 0.0];
        let top2 = rec.recommend(&query, 2, &[]);
        assert_eq!(top2.len(), 2);
        assert_eq!(top2[0].0, "exact");
        assert!((top2[0].1 - 1.0).abs() < 1e-6);
        assert_eq!(top2[1].0, "close");
        assert!(top2[1].1 < top2[0].1 && top2[1].1 > 0.9);

        let excluded = vec!["exact".to_string()];
        let next2 = rec.recommend(&query, 2, &excluded);
        assert_eq!(next2.len(), 2);
        assert_eq!(next2[0].0, "close");
        assert_eq!(next2[1].0, "orthogonal");
    }
}
