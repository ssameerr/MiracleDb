use std::collections::{HashMap, VecDeque};

const MAX_HISTORY_SAMPLES: usize = 10_000;

#[derive(Clone, Debug)]
pub struct ExecutionSample {
    pub operator_type: String,
    pub input_rows: usize,
    pub actual_latency_ms: f64,
}

#[derive(Clone, Debug)]
pub struct LinearModel {
    pub intercept: f64,
    pub slope: f64,
    pub samples: usize,
}

pub struct LearnedOptimizer {
    history: VecDeque<ExecutionSample>,
    models: HashMap<String, LinearModel>,
}

impl Default for LearnedOptimizer {
    fn default() -> Self {
        Self::new()
    }
}

impl LearnedOptimizer {
    pub fn new() -> Self {
        Self {
            history: VecDeque::new(),
            models: HashMap::new(),
        }
    }

    pub fn record_execution(
        &mut self,
        operator_type: &str,
        input_rows: usize,
        actual_latency_ms: f64,
    ) {
        if !actual_latency_ms.is_finite() {
            return;
        }
        if self.history.len() >= MAX_HISTORY_SAMPLES {
            self.history.pop_front();
        }
        self.history.push_back(ExecutionSample {
            operator_type: operator_type.to_string(),
            input_rows,
            actual_latency_ms: actual_latency_ms.max(0.0),
        });
    }

    pub fn history_len(&self) -> usize {
        self.history.len()
    }

    pub fn fit_from_history(&mut self) {
        let mut grouped: HashMap<String, Vec<(f64, f64)>> = HashMap::new();
        for sample in &self.history {
            grouped
                .entry(sample.operator_type.clone())
                .or_default()
                .push((sample.input_rows as f64, sample.actual_latency_ms));
        }

        self.models.clear();
        for (operator_type, points) in grouped {
            let count = points.len();
            if count == 0 {
                continue;
            }
            let n = count as f64;
            let mean_x = points.iter().map(|(x, _)| *x).sum::<f64>() / n;
            let mean_y = points.iter().map(|(_, y)| *y).sum::<f64>() / n;

            let mut var_x = 0.0;
            let mut cov_xy = 0.0;
            for &(x, y) in &points {
                let dx = x - mean_x;
                var_x += dx * dx;
                cov_xy += dx * (y - mean_y);
            }

            let (intercept, slope) = if var_x > f64::EPSILON {
                let s = cov_xy / var_x;
                (mean_y - s * mean_x, s)
            } else if mean_x > 0.0 {
                (0.0, mean_y / mean_x)
            } else {
                (mean_y, 0.0)
            };

            self.models.insert(
                operator_type,
                LinearModel {
                    intercept,
                    slope,
                    samples: count,
                },
            );
        }
    }

    // Estimate latency of an operator given input cardinality and features
    pub fn predict_cost(&self, operator_type: &str, input_rows: usize) -> f64 {
        if let Some(model) = self.models.get(operator_type) {
            let predicted = model.intercept + model.slope * input_rows as f64;
            return predicted.max(0.001);
        }

        // Heuristic fallback when unfitted
        match operator_type {
            "SeqScan" => input_rows as f64 * 0.01,
            "IndexScan" => input_rows as f64 * 0.002,
            "HashJoin" => input_rows as f64 * 0.05,
            _ => 1.0,
        }
    }

    pub fn train(&mut self, query_history: &[HashMap<String, f64>]) {
        for entry in query_history {
            if let (Some(&input_rows), Some(&latency_ms)) =
                (entry.get("input_rows"), entry.get("latency_ms"))
            {
                if !input_rows.is_finite() || input_rows < 0.0 || !latency_ms.is_finite() {
                    continue;
                }
                let operator_type = match entry.get("op_code").copied() {
                    Some(code) if code == 0.0 => "SeqScan",
                    Some(code) if code == 1.0 => "IndexScan",
                    Some(code) if code == 2.0 => "HashJoin",
                    _ => "SeqScan",
                };
                self.record_execution(operator_type, input_rows.round() as usize, latency_ms);
            }
        }
        self.fit_from_history();
    }

    pub fn choose_cheapest<'a>(
        &self,
        candidates: &[&'a str],
        input_rows: usize,
    ) -> Option<&'a str> {
        candidates.iter().copied().min_by(|&a, &b| {
            self.predict_cost(a, input_rows)
                .total_cmp(&self.predict_cost(b, input_rows))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_learned_optimizer_fits_ols_and_predicts_latency() {
        let mut optimizer = LearnedOptimizer::new();
        let candidates = ["SeqScan", "HashJoin"];

        // Before training, heuristic favors SeqScan (10.0) over HashJoin (50.0)
        assert_eq!(optimizer.choose_cheapest(&candidates, 1000), Some("SeqScan"));

        // Synthetic linear observations where HashJoin is faster than SeqScan
        for rows in [100, 200, 400, 800] {
            optimizer.record_execution("SeqScan", rows, 2.0 + 0.08 * rows as f64);
            optimizer.record_execution("HashJoin", rows, 0.5 + 0.01 * rows as f64);
        }
        assert_eq!(optimizer.history_len(), 8);

        optimizer.fit_from_history();

        let seq_pred = optimizer.predict_cost("SeqScan", 1000);
        let join_pred = optimizer.predict_cost("HashJoin", 1000);
        assert!((seq_pred - 82.0).abs() < 1e-6, "unexpected SeqScan prediction: {seq_pred}");
        assert!((join_pred - 10.5).abs() < 1e-6, "unexpected HashJoin prediction: {join_pred}");

        // After training, choose_cheapest flips to HashJoin
        assert_eq!(optimizer.choose_cheapest(&candidates, 1000), Some("HashJoin"));
    }

    #[test]
    fn test_train_from_history_maps_sets_non_zero_cost() {
        let mut optimizer = LearnedOptimizer::new();

        let mut seq_explicit = HashMap::new();
        seq_explicit.insert("input_rows".to_string(), 100.0);
        seq_explicit.insert("latency_ms".to_string(), 10.0);
        seq_explicit.insert("op_code".to_string(), 0.0);

        let mut seq_default = HashMap::new();
        seq_default.insert("input_rows".to_string(), 300.0);
        seq_default.insert("latency_ms".to_string(), 30.0);

        let mut idx_scan = HashMap::new();
        idx_scan.insert("input_rows".to_string(), 200.0);
        idx_scan.insert("latency_ms".to_string(), 4.0);
        idx_scan.insert("op_code".to_string(), 1.0);

        let mut hash_join = HashMap::new();
        hash_join.insert("input_rows".to_string(), 100.0);
        hash_join.insert("latency_ms".to_string(), 25.0);
        hash_join.insert("op_code".to_string(), 2.0);

        let history = vec![seq_explicit, seq_default, idx_scan, hash_join];
        optimizer.train(&history);

        assert_eq!(optimizer.history_len(), 4);

        let seq_cost = optimizer.predict_cost("SeqScan", 500);
        let idx_cost = optimizer.predict_cost("IndexScan", 500);
        let join_cost = optimizer.predict_cost("HashJoin", 500);

        assert!(seq_cost > 0.0 && (seq_cost - 50.0).abs() < 1e-6);
        assert!(idx_cost > 0.0 && (idx_cost - 10.0).abs() < 1e-6);
        assert!(join_cost > 0.0 && (join_cost - 125.0).abs() < 1e-6);
    }
}
