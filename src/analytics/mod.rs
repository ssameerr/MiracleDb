use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

fn splitmix64(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn hash_with_seed(item: &[u8], seed: u64) -> u64 {
    let mut hasher = DefaultHasher::new();
    seed.hash(&mut hasher);
    item.hash(&mut hasher);
    splitmix64(hasher.finish())
}

pub struct HyperLogLog {
    registers: Vec<u8>,
    m: usize,
    b: u8,
}

impl HyperLogLog {
    pub fn new(b: u8) -> Self {
        let b = b.clamp(4, 16);
        let m = 1usize << b;
        Self {
            registers: vec![0; m],
            m,
            b,
        }
    }

    pub fn add(&mut self, item: &[u8]) {
        let hash = hash_with_seed(item, 0);
        let idx = (hash >> (64 - self.b)) as usize;
        let remaining_bits = (64 - self.b) as u32;
        let w = hash << self.b;
        let rho = (w.leading_zeros().min(remaining_bits) + 1) as u8;
        if rho > self.registers[idx] {
            self.registers[idx] = rho;
        }
    }

    pub fn count(&self) -> f64 {
        let m = self.m as f64;
        let alpha_m = match self.m {
            16 => 0.673,
            32 => 0.697,
            64 => 0.709,
            _ => 0.7213 / (1.0 + 1.079 / m),
        };

        let mut sum = 0.0f64;
        let mut zeros = 0usize;
        for &r in &self.registers {
            if r == 0 {
                zeros += 1;
            }
            sum += 2.0f64.powi(-(r as i32));
        }

        let raw_estimate = alpha_m * m * m / sum;
        if raw_estimate <= 2.5 * m && zeros > 0 {
            m * (m / zeros as f64).ln()
        } else {
            raw_estimate
        }
    }

    pub fn merge(&mut self, other: &HyperLogLog) -> Result<(), String> {
        if self.m != other.m {
            return Err(format!(
                "Cannot merge HyperLogLog sketches with different register counts: {} vs {}",
                self.m, other.m
            ));
        }
        for (dst, &src) in self.registers.iter_mut().zip(other.registers.iter()) {
            if src > *dst {
                *dst = src;
            }
        }
        Ok(())
    }
}

pub struct CountMinSketch {
    width: usize,
    depth: usize,
    table: Vec<Vec<u64>>,
    seeds: Vec<u64>,
}

impl CountMinSketch {
    pub fn new(width: usize, depth: usize) -> Self {
        let width = width.max(1);
        let depth = depth.max(1);
        let seeds = (0..depth)
            .map(|i| splitmix64((i as u64).wrapping_add(0x9e37_79b9_7f4a_7c15)))
            .collect();
        Self {
            width,
            depth,
            table: vec![vec![0u64; width]; depth],
            seeds,
        }
    }

    pub fn add(&mut self, item: &[u8], count: u64) {
        for (row, &seed) in self.seeds.iter().enumerate() {
            let col = (hash_with_seed(item, seed) as usize) % self.width;
            self.table[row][col] = self.table[row][col].saturating_add(count);
        }
    }

    pub fn estimate(&self, item: &[u8]) -> u64 {
        self.seeds
            .iter()
            .enumerate()
            .map(|(row, &seed)| {
                let col = (hash_with_seed(item, seed) as usize) % self.width;
                self.table[row][col]
            })
            .min()
            .unwrap_or(0)
    }

    pub fn merge(&mut self, other: &CountMinSketch) -> Result<(), String> {
        if self.width != other.width || self.depth != other.depth || self.seeds != other.seeds {
            return Err(format!(
                "Cannot merge CountMinSketch instances with incompatible dimensions/seeds: ({}x{}) vs ({}x{})",
                self.width, self.depth, other.width, other.depth
            ));
        }
        for row in 0..self.depth {
            for col in 0..self.width {
                self.table[row][col] = self.table[row][col].saturating_add(other.table[row][col]);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hyperloglog_accuracy_and_merge() {
        let mut hll = HyperLogLog::new(12);
        for i in 0..10_000u64 {
            hll.add(format!("item-{i}").as_bytes());
        }
        let est = hll.count();
        let rel_err = (est - 10_000.0).abs() / 10_000.0;
        assert!(
            rel_err <= 0.15,
            "expected HLL estimate within 15% of 10000, got {est} (rel_err={rel_err:.4})"
        );

        let mut hll_a = HyperLogLog::new(12);
        let mut hll_b = HyperLogLog::new(12);
        for i in 0..5_000u64 {
            hll_a.add(format!("disjoint-{i}").as_bytes());
        }
        for i in 5_000..10_000u64 {
            hll_b.add(format!("disjoint-{i}").as_bytes());
        }
        hll_a.merge(&hll_b).expect("matching precision should merge");
        let merged_est = hll_a.count();
        let merged_err = (merged_est - 10_000.0).abs() / 10_000.0;
        assert!(
            merged_err <= 0.15,
            "expected merged HLL estimate within 15% of 10000, got {merged_est} (rel_err={merged_err:.4})"
        );

        let hll_other = HyperLogLog::new(10);
        assert!(hll_a.merge(&hll_other).is_err());
    }

    #[test]
    fn test_count_min_sketch_estimates_and_never_underestimates() {
        let mut cms = CountMinSketch::new(2048, 5);
        let heavy = vec![
            (b"alpha".as_slice(), 500u64),
            (b"beta".as_slice(), 250),
            (b"gamma".as_slice(), 75),
        ];
        for &(key, count) in &heavy {
            cms.add(key, count);
        }
        for i in 0..500u64 {
            cms.add(format!("noise-{i}").as_bytes(), (i % 5) + 1);
        }

        for &(key, true_count) in &heavy {
            let est = cms.estimate(key);
            assert!(
                est >= true_count,
                "CMS underestimated {key:?}: est={est} < true={true_count}"
            );
            assert!(
                est <= true_count + 5,
                "CMS overestimated heavy hitter {key:?} excessively: est={est}, true={true_count}"
            );
        }
        for i in 0..500u64 {
            let true_count = (i % 5) + 1;
            let key = format!("noise-{i}");
            let est = cms.estimate(key.as_bytes());
            assert!(
                est >= true_count,
                "CMS underestimated {key}: est={est} < true={true_count}"
            );
        }

        let mut cms2 = CountMinSketch::new(2048, 5);
        cms2.add(b"alpha", 100);
        cms.merge(&cms2).expect("matching CMS should merge");
        assert!(cms.estimate(b"alpha") >= 600);

        let incompatible = CountMinSketch::new(1024, 5);
        assert!(cms.merge(&incompatible).is_err());
    }
}
