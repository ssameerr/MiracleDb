use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

pub mod decimal;
use decimal::Decimal;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Money {
    pub amount: Decimal,
    pub currency: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Transaction {
    pub id: String,
    pub date: i64,
    pub description: String,
    pub entries: Vec<Entry>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Entry {
    pub account: String,
    pub debit: Option<Decimal>,
    pub credit: Option<Decimal>,
}

pub struct Ledger {
    transactions: Vec<Transaction>,
}

impl Ledger {
    pub fn new() -> Self {
        Self {
            transactions: Vec::new(),
        }
    }

    pub fn record(&mut self, tx: Transaction) -> Result<(), String> {
        // Validate double entry (Dr == Cr)
        let total_debit: Decimal = tx
            .entries
            .iter()
            .filter_map(|e| e.debit)
            .fold(Decimal::zero(), |a, b| a + b);
        let total_credit: Decimal = tx
            .entries
            .iter()
            .filter_map(|e| e.credit)
            .fold(Decimal::zero(), |a, b| a + b);

        // Difference should be exaclty zero for Decimal
        if (total_debit - total_credit).abs() > Decimal::from_f64(0.0001) {
            return Err(format!(
                "Unbalanced transaction: Dr {} != Cr {}",
                total_debit, total_credit
            ));
        }

        self.transactions.push(tx);
        Ok(())
    }

    pub fn balance(&self, account: &str) -> Decimal {
        let mut balance = Decimal::zero();
        for tx in &self.transactions {
            for entry in &tx.entries {
                if entry.account == account {
                    if let Some(dr) = entry.debit {
                        balance += dr;
                    }
                    if let Some(cr) = entry.credit {
                        balance -= cr;
                    }
                }
            }
        }
        balance
    }
}

pub mod risk;
pub use risk::{max_drawdown, sharpe_ratio, value_at_risk, PortfolioMetrics};

/// Converts `Money` amounts across currencies using rates expressed in USD per 1 unit of currency.
#[derive(Clone, Debug)]
pub struct CurrencyConverter {
    rates_to_usd: HashMap<String, f64>,
}

impl CurrencyConverter {
    pub fn new() -> Self {
        let mut rates_to_usd = HashMap::new();
        rates_to_usd.insert("USD".to_string(), 1.0);
        Self { rates_to_usd }
    }

    pub fn set_rate(&mut self, currency: &str, rate_to_usd: f64) {
        self.rates_to_usd
            .insert(currency.to_uppercase(), rate_to_usd);
    }

    pub fn convert(&self, money: &Money, target_currency: &str) -> Result<Money, String> {
        let source = money.currency.to_uppercase();
        let target = target_currency.to_uppercase();

        if source == target {
            return Ok(Money {
                amount: money.amount,
                currency: target,
            });
        }

        let from_rate = self
            .rates_to_usd
            .get(&source)
            .copied()
            .ok_or_else(|| format!("Unknown source currency: {}", source))?;
        let to_rate = self
            .rates_to_usd
            .get(&target)
            .copied()
            .ok_or_else(|| format!("Unknown target currency: {}", target))?;

        if !from_rate.is_finite() || from_rate <= 0.0 {
            return Err(format!("Invalid exchange rate for {}: {}", source, from_rate));
        }
        if !to_rate.is_finite() || to_rate <= 0.0 {
            return Err(format!("Invalid exchange rate for {}: {}", target, to_rate));
        }

        let usd_amount = money.amount.to_f64() * from_rate;
        let target_amount = usd_amount / to_rate;
        if !target_amount.is_finite() {
            return Err(format!(
                "Conversion overflow from {} to {}",
                source, target
            ));
        }

        Ok(Money {
            amount: Decimal::from_f64(target_amount),
            currency: target,
        })
    }
}

impl Default for CurrencyConverter {
    fn default() -> Self {
        Self::new()
    }
}

/// Net Present Value of cash flows starting at t = 0.
pub fn npv(discount_rate: f64, cash_flows: &[f64]) -> f64 {
    cash_flows
        .iter()
        .enumerate()
        .map(|(t, &cf)| cf / (1.0 + discount_rate).powi(t as i32))
        .sum()
}

/// Internal Rate of Return solved via bounded Newton-Raphson iteration.
pub fn irr(cash_flows: &[f64]) -> Option<f64> {
    if cash_flows.len() < 2 {
        return None;
    }

    let has_pos = cash_flows.iter().any(|&c| c > 0.0);
    let has_neg = cash_flows.iter().any(|&c| c < 0.0);
    if !(has_pos && has_neg) {
        return None;
    }

    const MAX_ITER: usize = 1000;
    const TOL: f64 = 1e-10;
    let mut rate = 0.1_f64;

    for _ in 0..MAX_ITER {
        let base = 1.0 + rate;
        if !base.is_finite() || base <= 0.0 {
            return None;
        }

        let mut npv_val = 0.0_f64;
        let mut d_npv = 0.0_f64;
        for (t, &cf) in cash_flows.iter().enumerate() {
            let denom = base.powi(t as i32);
            npv_val += cf / denom;
            if t > 0 {
                d_npv -= (t as f64) * cf / (denom * base);
            }
        }

        if !npv_val.is_finite() || !d_npv.is_finite() {
            return None;
        }
        if npv_val.abs() < TOL {
            return Some(rate);
        }
        if d_npv.abs() < 1e-14 {
            return None;
        }

        let next_rate = rate - npv_val / d_npv;
        if !next_rate.is_finite() {
            return None;
        }
        if next_rate <= -1.0 {
            rate = (-1.0 + rate) * 0.5;
        } else {
            if (next_rate - rate).abs() < TOL && npv(next_rate, cash_flows).abs() < 1e-6 {
                return Some(next_rate);
            }
            rate = next_rate;
        }
    }

    if rate.is_finite() && npv(rate, cash_flows).abs() < 1e-6 {
        Some(rate)
    } else {
        None
    }
}

/// Periodic payment for a loan/annuity with constant rate and periods (Excel PMT sign convention).
pub fn pmt(rate: f64, periods: usize, present_value: f64) -> f64 {
    if periods == 0 {
        return 0.0;
    }
    if rate == 0.0 {
        return -present_value / periods as f64;
    }
    let factor = (1.0 + rate).powi(periods as i32);
    let denom = factor - 1.0;
    if denom == 0.0 || !factor.is_finite() {
        return -present_value / periods as f64;
    }
    -(present_value * rate * factor) / denom
}

/// Result of reconciling two lists of `(transaction_id, amount)` entries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationReport {
    pub matched: Vec<String>,
    pub missing_in_right: Vec<String>,
    pub missing_in_left: Vec<String>,
    pub mismatched_amounts: Vec<(String, Decimal, Decimal)>,
}

/// Reconciles two transaction ledgers by ID, summing duplicate IDs on each side.
pub fn reconcile_transactions(
    left: &[(String, Decimal)],
    right: &[(String, Decimal)],
) -> ReconciliationReport {
    let mut left_map: BTreeMap<&str, Decimal> = BTreeMap::new();
    for (id, amount) in left {
        left_map
            .entry(id.as_str())
            .and_modify(|v| *v += *amount)
            .or_insert(*amount);
    }

    let mut right_map: BTreeMap<&str, Decimal> = BTreeMap::new();
    for (id, amount) in right {
        right_map
            .entry(id.as_str())
            .and_modify(|v| *v += *amount)
            .or_insert(*amount);
    }

    let mut matched = Vec::new();
    let mut missing_in_right = Vec::new();
    let mut missing_in_left = Vec::new();
    let mut mismatched_amounts = Vec::new();

    for (id, left_amount) in &left_map {
        match right_map.get(id) {
            Some(right_amount) if left_amount == right_amount => {
                matched.push((*id).to_string());
            }
            Some(right_amount) => {
                mismatched_amounts.push(((*id).to_string(), *left_amount, *right_amount));
            }
            None => {
                missing_in_right.push((*id).to_string());
            }
        }
    }

    for id in right_map.keys() {
        if !left_map.contains_key(id) {
            missing_in_left.push((*id).to_string());
        }
    }

    ReconciliationReport {
        matched,
        missing_in_right,
        missing_in_left,
        mismatched_amounts,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decimal_division() {
        // Exact checked i128 path (small values)
        let q = Decimal::from_f64(10.0) / Decimal::from_f64(4.0);
        assert!((q.to_f64() - 2.5).abs() < 1e-12);

        let third = Decimal::from_f64(1.0) / Decimal::from_f64(3.0);
        assert!((third.to_f64() - (1.0 / 3.0)).abs() < 1e-15);

        let neg = Decimal::from_f64(-10.0) / Decimal::from_f64(2.0);
        assert!((neg.to_f64() + 5.0).abs() < 1e-12);

        let both_neg = Decimal::from_f64(-10.0) / Decimal::from_f64(-4.0);
        assert!((both_neg.to_f64() - 2.5).abs() < 1e-12);

        // Overflow fallback path (raw * SCALE overflows i128 above ~170)
        let large = Decimal::from_f64(1000.0) / Decimal::from_f64(4.0);
        assert!((large.to_f64() - 250.0).abs() < 1e-9);

        let very_large = Decimal::from_f64(1_000_000.0) / Decimal::from_f64(8.0);
        assert!((very_large.to_f64() - 125_000.0).abs() < 1e-9);
    }

    #[test]
    #[should_panic(expected = "attempt to divide Decimal by zero")]
    fn test_decimal_division_by_zero() {
        let _ = Decimal::from_f64(10.0) / Decimal::zero();
    }

    #[test]
    fn test_currency_converter() {
        let mut converter = CurrencyConverter::new();
        converter.set_rate("eur", 1.10);
        converter.set_rate("gbp", 1.25);

        let eur = Money {
            amount: Decimal::from_f64(100.0),
            currency: "EUR".to_string(),
        };
        let usd = converter.convert(&eur, "usd").expect("EUR->USD should succeed");
        assert_eq!(usd.currency, "USD");
        assert!((usd.amount.to_f64() - 110.0).abs() < 1e-9);

        let gbp = converter.convert(&eur, "GBP").expect("EUR->GBP should succeed");
        assert_eq!(gbp.currency, "GBP");
        assert!((gbp.amount.to_f64() - 88.0).abs() < 1e-9);

        let same = converter.convert(&eur, "eur").expect("identity should succeed");
        assert_eq!(same.currency, "EUR");
        assert_eq!(same.amount, eur.amount);

        assert!(converter.convert(&eur, "XYZ").is_err());

        let unknown = Money {
            amount: Decimal::from_f64(50.0),
            currency: "XYZ".to_string(),
        };
        assert!(converter.convert(&unknown, "USD").is_err());
    }

    #[test]
    fn test_npv() {
        let cash_flows = [-1000.0, 300.0, 420.0, 680.0];
        let val = npv(0.1, &cash_flows);
        let expected = -1000.0 + 300.0 / 1.1 + 420.0 / 1.21 + 680.0 / 1.331;
        assert!((val - expected).abs() < 1e-9);

        assert!((npv(0.0, &cash_flows) - 400.0).abs() < 1e-9);
        assert_eq!(npv(0.05, &[]), 0.0);
    }

    #[test]
    fn test_irr() {
        let exact = irr(&[-100.0, 110.0]).expect("expected IRR");
        assert!((exact - 0.1).abs() < 1e-9);

        let cash_flows = [-1000.0, 300.0, 420.0, 680.0];
        let rate = irr(&cash_flows).expect("expected IRR for multi-period cash flows");
        assert!(npv(rate, &cash_flows).abs() < 1e-7);

        let negative = irr(&[-100.0, 50.0]).expect("expected negative IRR");
        assert!((negative + 0.5).abs() < 1e-7);

        assert!(irr(&[]).is_none());
        assert!(irr(&[-100.0]).is_none());
        assert!(irr(&[100.0, 200.0]).is_none());
        assert!(irr(&[-100.0, -200.0]).is_none());
    }

    #[test]
    fn test_pmt() {
        // $100,000 loan at 6% APR (0.5%/month) for 360 months
        let payment = pmt(0.005, 360, 100_000.0);
        assert!((payment + 599.5505251527569).abs() < 1e-6);

        // Zero interest rate case
        let zero_rate = pmt(0.0, 12, 1200.0);
        assert!((zero_rate + 100.0).abs() < 1e-12);

        // Zero periods case
        assert_eq!(pmt(0.05, 0, 1000.0), 0.0);
    }

    #[test]
    fn test_reconcile_transactions() {
        let left = vec![
            ("tx-2".to_string(), Decimal::from_f64(50.0)),
            ("tx-1".to_string(), Decimal::from_f64(100.0)),
            ("tx-3".to_string(), Decimal::from_f64(75.0)),
            ("tx-4".to_string(), Decimal::from_f64(20.0)),
        ];
        let right = vec![
            ("tx-1".to_string(), Decimal::from_f64(100.0)),
            ("tx-3".to_string(), Decimal::from_f64(80.0)),
            ("tx-5".to_string(), Decimal::from_f64(10.0)),
            ("tx-4".to_string(), Decimal::from_f64(20.0)),
        ];

        let report = reconcile_transactions(&left, &right);
        assert_eq!(report.matched, vec!["tx-1".to_string(), "tx-4".to_string()]);
        assert_eq!(report.missing_in_right, vec!["tx-2".to_string()]);
        assert_eq!(report.missing_in_left, vec!["tx-5".to_string()]);
        assert_eq!(
            report.mismatched_amounts,
            vec![(
                "tx-3".to_string(),
                Decimal::from_f64(75.0),
                Decimal::from_f64(80.0),
            )]
        );
    }
}
