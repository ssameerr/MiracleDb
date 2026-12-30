use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AutoMLModelType {
    LinearRegression,
    LogisticRegression,
    RandomForest,
    GradientBoosting,
    NeuralNetwork,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelVersion {
    pub version: u32,
    pub model_type: AutoMLModelType,
    pub metrics: HashMap<String, f64>, // e.g. {"accuracy": 0.95, "f1": 0.93}
    pub hyperparams: HashMap<String, serde_json::Value>,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutoMLConfig {
    pub max_trials: u32,
    pub time_budget_secs: u64,
    pub target_metric: String,
    pub model_types: Vec<AutoMLModelType>,
}

impl Default for AutoMLConfig {
    fn default() -> Self {
        Self {
            max_trials: 20,
            time_budget_secs: 3600,
            target_metric: "accuracy".to_string(),
            model_types: vec![
                AutoMLModelType::RandomForest,
                AutoMLModelType::GradientBoosting,
            ],
        }
    }
}

pub struct AutoMLPipeline {
    pub config: AutoMLConfig,
    pub best_model: Option<ModelVersion>,
    pub trial_history: Vec<ModelVersion>,
}

impl AutoMLPipeline {
    pub fn new(config: AutoMLConfig) -> Self {
        Self {
            config,
            best_model: None,
            trial_history: vec![],
        }
    }

    /// Simulate a dry-run trial without training on data.
    /// Use `train_and_evaluate` (with feature `ml`) to train a real model.
    pub fn run_trial(
        &mut self,
        model_type: AutoMLModelType,
        hyperparams: HashMap<String, serde_json::Value>,
    ) -> ModelVersion {
        let version = (self.trial_history.len() + 1) as u32;
        let mut metrics = HashMap::new();
        // Placeholder metric — real impl trains on data
        metrics.insert(
            "accuracy".to_string(),
            0.75 + (version as f64 * 0.01).min(0.24),
        );
        let mv = ModelVersion {
            version,
            model_type,
            metrics,
            hyperparams,
            created_at: chrono::Utc::now(),
        };
        self.trial_history.push(mv.clone());
        // Update best model
        if self.best_model.as_ref().map_or(true, |b| {
            mv.metrics.get(&self.config.target_metric).unwrap_or(&0.0)
                > b.metrics.get(&self.config.target_metric).unwrap_or(&0.0)
        }) {
            self.best_model = Some(mv.clone());
        }
        mv
    }

    /// Train and evaluate a real classifier using `smartcore`.
    #[cfg(feature = "ml")]
    pub fn train_and_evaluate(
        &mut self,
        model_type: AutoMLModelType,
        features: &[Vec<f64>],
        targets: &[i32],
        test_fraction: f64,
        hyperparams: HashMap<String, serde_json::Value>,
    ) -> Result<ModelVersion, String> {
        use smartcore::ensemble::random_forest_classifier::{
            RandomForestClassifier, RandomForestClassifierParameters,
        };
        use smartcore::linalg::basic::matrix::DenseMatrix;
        use smartcore::linear::logistic_regression::{
            LogisticRegression, LogisticRegressionParameters,
        };

        let n = features.len();
        if n == 0 {
            return Err("features must not be empty".to_string());
        }
        if n != targets.len() {
            return Err(format!(
                "features length ({}) must equal targets length ({})",
                n,
                targets.len()
            ));
        }
        if n < 4 {
            return Err("at least 4 samples are required for train_and_evaluate".to_string());
        }
        let n_features = features[0].len();
        if n_features == 0 {
            return Err("feature rows must not be empty".to_string());
        }
        if let Some((idx, row)) = features
            .iter()
            .enumerate()
            .find(|(_, r)| r.len() != n_features)
        {
            return Err(format!(
                "feature row {} has length {}, expected {}",
                idx,
                row.len(),
                n_features
            ));
        }
        if features.iter().flatten().any(|v| !v.is_finite()) {
            return Err("features must contain only finite numbers".to_string());
        }
        if !test_fraction.is_finite() {
            return Err("test_fraction must be finite".to_string());
        }

        let frac = test_fraction.clamp(1e-6, 0.5);
        let n_test = ((n as f64 * frac).round() as usize).max(1).min(n - 1);

        // Deterministic evenly spaced split preserves class representation on ordered datasets.
        let mut is_test = vec![false; n];
        for k in 0..n_test {
            let idx = ((k as f64 + 0.5) * n as f64 / n_test as f64).floor() as usize;
            is_test[idx.min(n - 1)] = true;
        }

        let mut train_x = Vec::with_capacity(n - n_test);
        let mut train_y = Vec::with_capacity(n - n_test);
        let mut test_x = Vec::with_capacity(n_test);
        let mut test_y = Vec::with_capacity(n_test);
        for (i, (row, &label)) in features.iter().zip(targets.iter()).enumerate() {
            if is_test[i] {
                test_x.push(row.clone());
                test_y.push(label);
            } else {
                train_x.push(row.clone());
                train_y.push(label);
            }
        }

        let mut train_classes = train_y.clone();
        train_classes.sort_unstable();
        train_classes.dedup();
        if train_classes.len() < 2 {
            return Err("training split must contain at least 2 distinct classes".to_string());
        }

        let x_train = DenseMatrix::from_2d_vec(&train_x);
        let x_test = DenseMatrix::from_2d_vec(&test_x);

        let preds: Vec<i32> = match &model_type {
            AutoMLModelType::LogisticRegression => {
                let mut params = LogisticRegressionParameters::default();
                if let Some(alpha) = hyperparams.get("alpha").and_then(|v| v.as_f64()) {
                    if !alpha.is_finite() || alpha < 0.0 {
                        return Err(
                            "hyperparam 'alpha' must be a finite non-negative number".to_string()
                        );
                    }
                    params = params.with_alpha(alpha);
                }
                let model: LogisticRegression<f64, i32, DenseMatrix<f64>, Vec<i32>> =
                    LogisticRegression::fit(&x_train, &train_y, params)
                        .map_err(|e| format!("LogisticRegression fit failed: {}", e))?;
                model
                    .predict(&x_test)
                    .map_err(|e| format!("LogisticRegression predict failed: {}", e))?
            }
            AutoMLModelType::RandomForest => {
                let mut params = RandomForestClassifierParameters::default();
                if let Some(n_trees) = hyperparams.get("n_trees").and_then(|v| v.as_u64()) {
                    if n_trees == 0 || n_trees > u16::MAX as u64 {
                        return Err(
                            "hyperparam 'n_trees' must be between 1 and 65535".to_string()
                        );
                    }
                    params = params.with_n_trees(n_trees as u16);
                }
                if let Some(max_depth) = hyperparams.get("max_depth").and_then(|v| v.as_u64()) {
                    if max_depth == 0 || max_depth > u16::MAX as u64 {
                        return Err(
                            "hyperparam 'max_depth' must be between 1 and 65535".to_string()
                        );
                    }
                    params = params.with_max_depth(max_depth as u16);
                }
                if let Some(seed) = hyperparams.get("seed").and_then(|v| v.as_u64()) {
                    params = params.with_seed(seed);
                }
                let model: RandomForestClassifier<f64, i32, DenseMatrix<f64>, Vec<i32>> =
                    RandomForestClassifier::fit(&x_train, &train_y, params)
                        .map_err(|e| format!("RandomForestClassifier fit failed: {}", e))?;
                model
                    .predict(&x_test)
                    .map_err(|e| format!("RandomForestClassifier predict failed: {}", e))?
            }
            other => {
                return Err(format!(
                    "Model type {:?} is not supported for classification in train_and_evaluate",
                    other
                ));
            }
        };

        let correct = test_y
            .iter()
            .zip(preds.iter())
            .filter(|(a, b)| a == b)
            .count();
        let accuracy = correct as f64 / test_y.len() as f64;

        let mut classes: Vec<i32> = test_y.iter().chain(preds.iter()).copied().collect();
        classes.sort_unstable();
        classes.dedup();
        let f1_sum: f64 = classes
            .iter()
            .map(|&cls| {
                let mut tp = 0usize;
                let mut fp = 0usize;
                let mut fn_ = 0usize;
                for (&actual, &pred) in test_y.iter().zip(preds.iter()) {
                    match (actual == cls, pred == cls) {
                        (true, true) => tp += 1,
                        (false, true) => fp += 1,
                        (true, false) => fn_ += 1,
                        (false, false) => {}
                    }
                }
                let denom = 2 * tp + fp + fn_;
                if denom == 0 {
                    0.0
                } else {
                    (2 * tp) as f64 / denom as f64
                }
            })
            .sum();
        let f1 = if classes.is_empty() {
            0.0
        } else {
            f1_sum / classes.len() as f64
        };

        let mut metrics = HashMap::new();
        metrics.insert("accuracy".to_string(), accuracy);
        metrics.insert("f1".to_string(), f1);

        let version = (self.trial_history.len() + 1) as u32;
        let mv = ModelVersion {
            version,
            model_type,
            metrics,
            hyperparams,
            created_at: chrono::Utc::now(),
        };
        self.trial_history.push(mv.clone());
        if self.best_model.as_ref().map_or(true, |b| {
            mv.metrics.get(&self.config.target_metric).unwrap_or(&0.0)
                > b.metrics.get(&self.config.target_metric).unwrap_or(&0.0)
        }) {
            self.best_model = Some(mv.clone());
        }
        Ok(mv)
    }
}

#[cfg(all(test, feature = "ml"))]
mod tests {
    use super::*;

    fn linearly_separable_dataset() -> (Vec<Vec<f64>>, Vec<i32>) {
        let mut features = Vec::new();
        let mut targets = Vec::new();
        for i in 0..15 {
            let x = -5.0 + (i as f64) * 0.2;
            let y = -4.0 + ((i % 5) as f64) * 0.3;
            features.push(vec![x, y]);
            targets.push(0);
        }
        for i in 0..15 {
            let x = 3.0 + (i as f64) * 0.2;
            let y = 3.0 + ((i % 5) as f64) * 0.3;
            features.push(vec![x, y]);
            targets.push(1);
        }
        (features, targets)
    }

    #[test]
    fn test_train_and_evaluate_logistic_and_rf() {
        let (features, targets) = linearly_separable_dataset();
        let mut pipeline = AutoMLPipeline::new(AutoMLConfig::default());

        let lr = pipeline
            .train_and_evaluate(
                AutoMLModelType::LogisticRegression,
                &features,
                &targets,
                0.25,
                HashMap::new(),
            )
            .expect("logistic regression should succeed");
        assert!(lr.metrics["accuracy"] >= 0.8);
        assert!(lr.metrics["f1"] >= 0.8);

        let mut rf_params = HashMap::new();
        rf_params.insert("n_trees".to_string(), serde_json::json!(20));
        rf_params.insert("seed".to_string(), serde_json::json!(42));
        let rf = pipeline
            .train_and_evaluate(
                AutoMLModelType::RandomForest,
                &features,
                &targets,
                0.25,
                rf_params,
            )
            .expect("random forest should succeed");
        assert!(rf.metrics["accuracy"] >= 0.8);
        assert!(rf.metrics["f1"] >= 0.8);

        assert_eq!(pipeline.trial_history.len(), 2);
        let best = pipeline.best_model.as_ref().expect("best_model should be set");
        assert!(best.metrics["accuracy"] >= 0.8);
    }

    #[test]
    fn test_train_and_evaluate_validation() {
        let mut pipeline = AutoMLPipeline::new(AutoMLConfig::default());
        assert!(pipeline
            .train_and_evaluate(AutoMLModelType::LogisticRegression, &[], &[], 0.2, HashMap::new())
            .is_err());
        assert!(pipeline
            .train_and_evaluate(
                AutoMLModelType::LogisticRegression,
                &[vec![1.0], vec![2.0], vec![3.0]],
                &[0, 0, 1],
                0.2,
                HashMap::new()
            )
            .is_err());
        assert!(pipeline
            .train_and_evaluate(
                AutoMLModelType::LinearRegression,
                &[vec![1.0], vec![2.0], vec![3.0], vec![4.0]],
                &[0, 0, 1, 1],
                0.25,
                HashMap::new()
            )
            .is_err());
    }
}
