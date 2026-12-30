use serde::{Deserialize, Serialize};

/// Product Quantizer for Approximate Nearest Neighbor Search
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProductQuantizer {
    pub dimension: usize,
    pub sub_vectors: usize,
    // Codebooks [sub_vector_idx][centroid_idx][value]
    pub codebooks: Vec<Vec<Vec<f32>>>,
}

impl ProductQuantizer {
    pub fn new(dimension: usize, sub_vectors: usize) -> Self {
        assert_eq!(
            dimension % sub_vectors,
            0,
            "Dimension must be divisible by sub_vectors"
        );
        Self {
            dimension,
            sub_vectors,
            codebooks: Vec::new(),
        }
    }

    /// Train sub-space codebooks using deterministic k-means (10 iterations)
    pub fn train(&mut self, data: &[Vec<f32>], clusters: usize) {
        const ITERATIONS: usize = 10;

        let dim_per_sub = self.dimension / self.sub_vectors;
        self.codebooks.clear();

        if clusters == 0 || data.is_empty() {
            for _ in 0..self.sub_vectors {
                self.codebooks.push(vec![vec![0.0; dim_per_sub]; clusters]);
            }
            return;
        }

        let n = data.len();

        for sub_idx in 0..self.sub_vectors {
            let start = sub_idx * dim_per_sub;
            let end = start + dim_per_sub;

            // Deterministic evenly-spaced seed initialization from data
            let mut centroids: Vec<Vec<f32>> = (0..clusters)
                .map(|c| {
                    let seed_idx = if clusters == 1 {
                        0
                    } else if clusters <= n {
                        c * (n - 1) / (clusters - 1)
                    } else {
                        c % n
                    };
                    data[seed_idx][start..end].to_vec()
                })
                .collect();

            let mut sums = vec![vec![0.0_f32; dim_per_sub]; clusters];
            let mut counts = vec![0_usize; clusters];
            let mut best_dists = vec![0.0_f32; n];

            for _ in 0..ITERATIONS {
                for s in &mut sums {
                    s.fill(0.0);
                }
                counts.fill(0);

                // Assign each sub-vector to its nearest centroid
                for (pt_idx, v) in data.iter().enumerate() {
                    let sub_vec = &v[start..end];
                    let mut min_dist = f32::INFINITY;
                    let mut nearest = 0;

                    for (c_idx, centroid) in centroids.iter().enumerate() {
                        let d = squared_euclidean_distance(sub_vec, centroid);
                        if d < min_dist {
                            min_dist = d;
                            nearest = c_idx;
                        }
                    }

                    best_dists[pt_idx] = min_dist;
                    counts[nearest] += 1;
                    for d in 0..dim_per_sub {
                        sums[nearest][d] += sub_vec[d];
                    }
                }

                // Update centroids; re-seed any empty cluster to the farthest point
                for c_idx in 0..clusters {
                    if counts[c_idx] > 0 {
                        let inv = 1.0 / counts[c_idx] as f32;
                        for d in 0..dim_per_sub {
                            centroids[c_idx][d] = sums[c_idx][d] * inv;
                        }
                    } else {
                        let mut farthest_idx = c_idx % n;
                        let mut max_dist = -1.0_f32;
                        for (pt_idx, &dist) in best_dists.iter().enumerate() {
                            if dist > max_dist {
                                max_dist = dist;
                                farthest_idx = pt_idx;
                            }
                        }
                        best_dists[farthest_idx] = 0.0;
                        centroids[c_idx].copy_from_slice(&data[farthest_idx][start..end]);
                    }
                }
            }

            self.codebooks.push(centroids);
        }
    }

    /// Encode a vector into discrete codes
    pub fn encode(&self, vector: &[f32]) -> Vec<u8> {
        let dim_per_sub = self.dimension / self.sub_vectors;
        let mut codes = Vec::with_capacity(self.sub_vectors);

        for i in 0..self.sub_vectors {
            let start = i * dim_per_sub;
            let end = start + dim_per_sub;
            let sub_vec = &vector[start..end];

            // Find nearest centroid
            let mut min_dist = f32::INFINITY;
            let mut nearest_idx = 0;

            if let Some(book) = self.codebooks.get(i) {
                for (idx, centroid) in book.iter().enumerate() {
                    let d = euclidean_distance(sub_vec, centroid);
                    if d < min_dist {
                        min_dist = d;
                        nearest_idx = idx;
                    }
                }
            }
            codes.push(nearest_idx as u8);
        }
        codes
    }

    /// Decode discrete codes back into an approximate vector
    pub fn decode(&self, codes: &[u8]) -> Vec<f32> {
        let dim_per_sub = self.dimension / self.sub_vectors;
        let mut out = Vec::with_capacity(self.dimension);

        for i in 0..self.sub_vectors {
            let code_idx = codes.get(i).copied().unwrap_or(0) as usize;
            if let Some(centroid) = self.codebooks.get(i).and_then(|book| book.get(code_idx)) {
                out.extend_from_slice(centroid);
            } else {
                out.resize(out.len() + dim_per_sub, 0.0);
            }
        }
        out
    }
}

/// Scalar Quantizer (SQ8) mapping each float dimension linearly to `u8` (`0..=255`)
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScalarQuantizer {
    pub dimension: usize,
    pub mins: Vec<f32>,
    pub maxs: Vec<f32>,
}

impl ScalarQuantizer {
    pub fn new(dimension: usize) -> Self {
        Self {
            dimension,
            mins: vec![0.0; dimension],
            maxs: vec![0.0; dimension],
        }
    }

    /// Fit per-dimension `[min, max]` bounds from training vectors
    pub fn train(&mut self, data: &[Vec<f32>]) {
        if data.is_empty() {
            return;
        }

        self.mins = vec![f32::INFINITY; self.dimension];
        self.maxs = vec![f32::NEG_INFINITY; self.dimension];

        for v in data {
            for d in 0..self.dimension.min(v.len()) {
                let val = v[d];
                if val < self.mins[d] {
                    self.mins[d] = val;
                }
                if val > self.maxs[d] {
                    self.maxs[d] = val;
                }
            }
        }

        for d in 0..self.dimension {
            if !self.mins[d].is_finite() || !self.maxs[d].is_finite() {
                self.mins[d] = 0.0;
                self.maxs[d] = 0.0;
            }
        }
    }

    /// Linearly encode each dimension from `[min_d, max_d]` to `0..=255`
    pub fn encode(&self, vector: &[f32]) -> Vec<u8> {
        let mut codes = Vec::with_capacity(self.dimension);

        for d in 0..self.dimension {
            let min = self.mins[d];
            let max = self.maxs[d];
            let val = vector.get(d).copied().unwrap_or(min);
            let range = max - min;

            let q = if range <= 0.0 || !range.is_finite() {
                0u8
            } else {
                let normalized = ((val - min) / range).clamp(0.0, 1.0);
                (normalized * 255.0).round() as u8
            };
            codes.push(q);
        }
        codes
    }

    /// Decode `u8` codes back into approximate `f32` values
    pub fn decode(&self, code: &[u8]) -> Vec<f32> {
        let mut out = Vec::with_capacity(self.dimension);

        for d in 0..self.dimension {
            let min = self.mins[d];
            let max = self.maxs[d];
            let range = max - min;
            let q = code.get(d).copied().unwrap_or(0) as f32;

            let val = if range <= 0.0 || !range.is_finite() {
                min
            } else {
                min + (q / 255.0) * range
            };
            out.push(val);
        }
        out
    }

    /// Compute squared L2 distance between two encoded vectors in decoded space
    pub fn l2_distance_sq(&self, a: &[u8], b: &[u8]) -> f32 {
        let mut sum = 0.0_f32;

        for d in 0..self.dimension {
            let min = self.mins[d];
            let max = self.maxs[d];
            let range = max - min;
            if range <= 0.0 || !range.is_finite() {
                continue;
            }
            let qa = a.get(d).copied().unwrap_or(0) as f32;
            let qb = b.get(d).copied().unwrap_or(0) as f32;
            let diff = ((qa - qb) / 255.0) * range;
            sum += diff * diff;
        }
        sum
    }
}

/// Binary Quantizer (1-bit quantization) packing 8 dimensions per byte
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BinaryQuantizer {
    pub dimension: usize,
    pub thresholds: Vec<f32>,
}

impl BinaryQuantizer {
    pub fn new(dimension: usize) -> Self {
        Self {
            dimension,
            thresholds: vec![0.0; dimension],
        }
    }

    /// Fit per-dimension mean thresholds from training vectors
    pub fn train(&mut self, data: &[Vec<f32>]) {
        if data.is_empty() {
            return;
        }

        let mut sums = vec![0.0_f64; self.dimension];
        let mut counts = vec![0_usize; self.dimension];

        for v in data {
            for d in 0..self.dimension.min(v.len()) {
                sums[d] += v[d] as f64;
                counts[d] += 1;
            }
        }

        self.thresholds = (0..self.dimension)
            .map(|d| {
                if counts[d] > 0 {
                    (sums[d] / counts[d] as f64) as f32
                } else {
                    0.0
                }
            })
            .collect();
    }

    /// Encode a vector into packed bits (bit `d % 8` set iff `vector[d] >= thresholds[d]`)
    pub fn encode(&self, vector: &[f32]) -> Vec<u8> {
        let num_bytes = self.dimension.div_ceil(8);
        let mut bytes = vec![0u8; num_bytes];

        for d in 0..self.dimension {
            let val = vector.get(d).copied().unwrap_or(0.0);
            let threshold = self.thresholds.get(d).copied().unwrap_or(0.0);
            if val >= threshold {
                bytes[d / 8] |= 1u8 << (d % 8);
            }
        }
        bytes
    }

    /// Compute Hamming distance between two packed binary codes
    pub fn hamming_distance(a: &[u8], b: &[u8]) -> u32 {
        a.iter()
            .zip(b.iter())
            .map(|(x, y)| (x ^ y).count_ones())
            .sum()
    }
}

fn squared_euclidean_distance(a: &[f32], b: &[f32]) -> f32 {
    a.iter()
        .zip(b.iter())
        .map(|(x, y)| {
            let diff = x - y;
            diff * diff
        })
        .sum()
}

fn euclidean_distance(a: &[f32], b: &[f32]) -> f32 {
    squared_euclidean_distance(a, b).sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_product_quantizer_kmeans_reconstructs_clusters() {
        let offsets = [-0.08_f32, -0.04, -0.01, 0.01, 0.04, 0.08];
        let centers = [
            [0.0_f32, 0.0, 0.0, 0.0],
            [10.0, 10.0, 10.0, 10.0],
            [-10.0, 10.0, -10.0, 10.0],
        ];

        let mut data = Vec::new();
        for center in &centers {
            for &off in &offsets {
                data.push(vec![
                    center[0] + off,
                    center[1] - off,
                    center[2] + off,
                    center[3] - off,
                ]);
            }
        }

        let mut pq = ProductQuantizer::new(4, 2);
        pq.train(&data, 3);

        assert_eq!(pq.codebooks.len(), 2);
        assert_eq!(pq.codebooks[0].len(), 3);
        assert_eq!(pq.codebooks[1].len(), 3);

        // Each cluster center should reconstruct tightly and map to distinct codes
        let code_a = pq.encode(&centers[0]);
        let code_b = pq.encode(&centers[1]);
        let code_c = pq.encode(&centers[2]);
        assert_ne!(code_a, code_b);
        assert_ne!(code_b, code_c);
        assert_ne!(code_a, code_c);

        for v in &data {
            let reconstructed = pq.decode(&pq.encode(v));
            assert_eq!(reconstructed.len(), 4);
            let err = euclidean_distance(v, &reconstructed);
            assert!(
                err < 0.25,
                "expected small reconstruction error for {v:?}, got {err} ({reconstructed:?})"
            );
        }

        // Duplicate-heavy input triggers empty-cluster re-seeding without NaNs
        let dup_data = vec![
            vec![0.0, 0.0, 0.0, 0.0],
            vec![0.0, 0.0, 0.0, 0.0],
            vec![0.0, 0.0, 0.0, 0.0],
            vec![0.0, 0.0, 0.0, 0.0],
            vec![10.0, 10.0, 10.0, 10.0],
            vec![10.0, 10.0, 10.0, 10.0],
            vec![-10.0, 10.0, -10.0, 10.0],
            vec![-10.0, 10.0, -10.0, 10.0],
        ];
        let mut pq_dup = ProductQuantizer::new(4, 2);
        pq_dup.train(&dup_data, 3);
        for v in &dup_data {
            let dec = pq_dup.decode(&pq_dup.encode(v));
            assert!(dec.iter().all(|x| x.is_finite()));
            assert!(euclidean_distance(v, &dec) < 1e-4);
        }
    }

    #[test]
    fn test_scalar_quantizer_roundtrip_error_bounded() {
        let data = vec![
            vec![-10.0_f32, 0.0, 5.0, 100.0],
            vec![-3.25, 0.37, 5.0, 142.8],
            vec![4.6, 0.73, 5.0, 189.1],
            vec![10.0, 1.0, 5.0, 200.0],
        ];

        let mut sq = ScalarQuantizer::new(4);
        sq.train(&data);

        for v in &data {
            let code = sq.encode(v);
            assert_eq!(code.len(), 4);
            // Constant dimension should always map to 0
            assert_eq!(code[2], 0);

            let decoded = sq.decode(&code);
            assert_eq!(decoded.len(), 4);

            for d in 0..4 {
                let bound = (sq.maxs[d] - sq.mins[d]) / 510.0 + 1e-4;
                let err = (decoded[d] - v[d]).abs();
                assert!(
                    err <= bound,
                    "dim {d}: error {err} exceeded bound {bound} (orig={}, dec={})",
                    v[d],
                    decoded[d]
                );
            }
        }

        let c_min = sq.encode(&data[0]);
        let c_near = sq.encode(&data[1]);
        let c_far = sq.encode(&data[3]);

        assert_eq!(sq.l2_distance_sq(&c_min, &c_min), 0.0);
        assert!(sq.l2_distance_sq(&c_min, &c_near) < sq.l2_distance_sq(&c_min, &c_far));

        let expected = squared_euclidean_distance(&sq.decode(&c_min), &sq.decode(&c_far));
        let got = sq.l2_distance_sq(&c_min, &c_far);
        assert!((got - expected).abs() < 1e-2, "expected {expected}, got {got}");
    }

    #[test]
    fn test_binary_quantizer_hamming_ordering() {
        let anchor = vec![1.0_f32; 16];
        let mut near = vec![1.0_f32; 16];
        near[0] = -1.0;
        near[9] = -1.0;
        let mut mid = vec![1.0_f32; 16];
        for v in mid.iter_mut().take(8) {
            *v = -1.0;
        }
        let far = vec![-1.0_f32; 16];

        let mut bq = BinaryQuantizer::new(16);
        bq.train(&[anchor.clone(), far.clone()]);

        let c_anchor = bq.encode(&anchor);
        let c_near = bq.encode(&near);
        let c_mid = bq.encode(&mid);
        let c_far = bq.encode(&far);

        assert_eq!(c_anchor.len(), 2);

        let d_self = BinaryQuantizer::hamming_distance(&c_anchor, &c_anchor);
        let d_near = BinaryQuantizer::hamming_distance(&c_anchor, &c_near);
        let d_mid = BinaryQuantizer::hamming_distance(&c_anchor, &c_mid);
        let d_far = BinaryQuantizer::hamming_distance(&c_anchor, &c_far);

        assert_eq!(d_self, 0);
        assert_eq!(d_near, 2);
        assert_eq!(d_mid, 8);
        assert_eq!(d_far, 16);
        assert!(d_self < d_near && d_near < d_mid && d_mid < d_far);

        // Non-multiple-of-8 dimension with non-zero mean threshold
        let mut bq10 = BinaryQuantizer::new(10);
        bq10.train(&[vec![10.0; 10], vec![20.0; 10]]);
        let hi = bq10.encode(&vec![15.0; 10]);
        let lo = bq10.encode(&vec![14.9; 10]);
        assert_eq!(hi, vec![0xFF, 0x03]);
        assert_eq!(lo, vec![0x00, 0x00]);
        assert_eq!(BinaryQuantizer::hamming_distance(&hi, &lo), 10);
    }
}
