use chrono::{Datelike, Duration, TimeZone, Timelike, Utc};
use datafusion::arrow::array::{
    Array, ArrayRef, Float64Builder, Int64Array, ListBuilder, TimestampNanosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::cast::{
    as_float64_array, as_int64_array, as_list_array, as_string_array,
    as_timestamp_nanosecond_array,
};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{create_udf, Volatility};
use datafusion::physical_plan::functions::make_scalar_function;
use std::sync::Arc;

// Function: time_bucket('1 hour', timestamp_column) -> timestamp
// MVP: time_bucket(interval_ns, timestamp_ns)

pub fn register_timeseries_functions(ctx: &SessionContext) {
    let time_bucket = create_udf(
        "time_bucket",
        vec![
            DataType::Int64,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        ],
        Arc::new(DataType::Timestamp(TimeUnit::Nanosecond, None)),
        Volatility::Immutable,
        make_scalar_function(time_bucket_impl),
    );

    let time_bucket_sec = create_udf(
        "time_bucket_sec",
        vec![DataType::Int64, DataType::Int64],
        Arc::new(DataType::Int64),
        Volatility::Immutable,
        make_scalar_function(time_bucket_sec_impl),
    );

    let time_trunc = create_udf(
        "time_trunc",
        vec![
            DataType::Utf8,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        ],
        Arc::new(DataType::Timestamp(TimeUnit::Nanosecond, None)),
        Volatility::Immutable,
        make_scalar_function(time_trunc_impl),
    );

    let list_f64_type = DataType::List(Arc::new(Field::new("item", DataType::Float64, true)));

    let ts_moving_avg = create_udf(
        "ts_moving_avg",
        vec![list_f64_type.clone(), DataType::Int64],
        Arc::new(list_f64_type.clone()),
        Volatility::Immutable,
        make_scalar_function(ts_moving_avg_impl),
    );

    let ts_gap_fill = create_udf(
        "ts_gap_fill",
        vec![list_f64_type.clone(), DataType::Utf8],
        Arc::new(list_f64_type),
        Volatility::Immutable,
        make_scalar_function(ts_gap_fill_impl),
    );

    ctx.register_udf(time_bucket);
    ctx.register_udf(time_bucket_sec);
    ctx.register_udf(time_trunc);
    ctx.register_udf(ts_moving_avg);
    ctx.register_udf(ts_gap_fill);
}

fn time_bucket_impl(args: &[ArrayRef]) -> Result<ArrayRef> {
    // args: [interval_ns, timestamp]
    if args.len() != 2 {
        return Err(datafusion::error::DataFusionError::Execution(
            "time_bucket requires 2 arguments".to_string(),
        ));
    }

    // Simplification: Assume constant interval for now or handle array
    // ... implementation ...
    // For now, return stub or simple truncation

    let intervals = datafusion::common::cast::as_int64_array(&args[0])?;
    let timestamps = datafusion::common::cast::as_timestamp_nanosecond_array(&args[1])?;

    let len = timestamps.len();
    let mut result = Vec::with_capacity(len);

    for i in 0..len {
        if timestamps.is_null(i) || intervals.is_null(i) {
            result.push(None);
            continue;
        }

        let ts = timestamps.value(i);
        let interval = intervals.value(i);

        if interval == 0 {
            result.push(Some(ts));
            continue;
        }

        let bucket = (ts / interval) * interval;
        result.push(Some(bucket));
    }

    Ok(Arc::new(TimestampNanosecondArray::from(result)))
}

fn time_bucket_sec_impl(args: &[ArrayRef]) -> Result<ArrayRef> {
    if args.len() != 2 {
        return Err(DataFusionError::Execution(
            "time_bucket_sec requires 2 arguments (interval_secs, timestamp_secs)".to_string(),
        ));
    }

    let intervals = as_int64_array(&args[0])?;
    let timestamps = as_int64_array(&args[1])?;

    let len = timestamps.len();
    let mut result = Vec::with_capacity(len);

    for i in 0..len {
        if timestamps.is_null(i) || intervals.is_null(i) {
            result.push(None);
            continue;
        }

        let interval = intervals.value(i);
        let ts = timestamps.value(i);

        if interval <= 0 {
            result.push(Some(ts));
            continue;
        }

        result.push(Some(ts.div_euclid(interval) * interval));
    }

    Ok(Arc::new(Int64Array::from(result)))
}

fn time_trunc_impl(args: &[ArrayRef]) -> Result<ArrayRef> {
    if args.len() != 2 {
        return Err(DataFusionError::Execution(
            "time_trunc requires 2 arguments (unit, timestamp_ns)".to_string(),
        ));
    }

    let units = as_string_array(&args[0])?;
    let timestamps = as_timestamp_nanosecond_array(&args[1])?;

    let len = timestamps.len();
    let mut result = Vec::with_capacity(len);

    for i in 0..len {
        if units.is_null(i) || timestamps.is_null(i) {
            result.push(None);
            continue;
        }

        let unit = units.value(i);
        let dt = Utc.timestamp_nanos(timestamps.value(i));

        let truncated = match unit.to_ascii_lowercase().as_str() {
            "second" => Utc
                .with_ymd_and_hms(
                    dt.year(),
                    dt.month(),
                    dt.day(),
                    dt.hour(),
                    dt.minute(),
                    dt.second(),
                )
                .single(),
            "minute" => Utc
                .with_ymd_and_hms(dt.year(), dt.month(), dt.day(), dt.hour(), dt.minute(), 0)
                .single(),
            "hour" => Utc
                .with_ymd_and_hms(dt.year(), dt.month(), dt.day(), dt.hour(), 0, 0)
                .single(),
            "day" => Utc
                .with_ymd_and_hms(dt.year(), dt.month(), dt.day(), 0, 0, 0)
                .single(),
            "week" => {
                let days_from_monday = dt.weekday().num_days_from_monday() as i64;
                Utc.with_ymd_and_hms(dt.year(), dt.month(), dt.day(), 0, 0, 0)
                    .single()
                    .map(|day_start| day_start - Duration::days(days_from_monday))
            }
            "month" => Utc.with_ymd_and_hms(dt.year(), dt.month(), 1, 0, 0, 0).single(),
            other => {
                return Err(DataFusionError::Execution(format!(
                    "Unsupported time_trunc unit '{}': expected one of second, minute, hour, day, week, month",
                    other
                )));
            }
        }
        .ok_or_else(|| {
            DataFusionError::Execution("Invalid UTC date encountered in time_trunc".to_string())
        })?;

        let nanos = truncated.timestamp_nanos_opt().ok_or_else(|| {
            DataFusionError::Execution("Timestamp overflow in time_trunc".to_string())
        })?;
        result.push(Some(nanos));
    }

    Ok(Arc::new(TimestampNanosecondArray::from(result)))
}

fn ts_moving_avg_impl(args: &[ArrayRef]) -> Result<ArrayRef> {
    if args.len() != 2 {
        return Err(DataFusionError::Execution(
            "ts_moving_avg requires 2 arguments (values, window)".to_string(),
        ));
    }

    let lists = as_list_array(&args[0])?;
    let windows = as_int64_array(&args[1])?;

    let mut builder = ListBuilder::new(Float64Builder::new());

    for i in 0..lists.len() {
        if lists.is_null(i) || windows.is_null(i) {
            builder.append_null();
            continue;
        }

        let window = windows.value(i);
        if window < 0 {
            return Err(DataFusionError::Execution(
                "ts_moving_avg window must be non-negative".to_string(),
            ));
        }
        let n = window as usize;

        let arr = lists.value(i);
        let vals = as_float64_array(&arr)?;

        if vals.null_count() == 0 {
            let raw: Vec<f64> = (0..vals.len()).map(|j| vals.value(j)).collect();
            for v in moving_average(&raw, n) {
                builder.values().append_value(v);
            }
        } else {
            for j in 0..vals.len() {
                if n == 0 {
                    if vals.is_null(j) {
                        builder.values().append_null();
                    } else {
                        builder.values().append_value(vals.value(j));
                    }
                    continue;
                }
                let start = if j + 1 >= n { j + 1 - n } else { 0 };
                let mut sum = 0.0;
                let mut count = 0usize;
                for k in start..=j {
                    if !vals.is_null(k) {
                        sum += vals.value(k);
                        count += 1;
                    }
                }
                if count == 0 {
                    builder.values().append_null();
                } else {
                    builder.values().append_value(sum / count as f64);
                }
            }
        }

        builder.append(true);
    }

    Ok(Arc::new(builder.finish()))
}

fn ts_gap_fill_impl(args: &[ArrayRef]) -> Result<ArrayRef> {
    if args.len() != 2 {
        return Err(DataFusionError::Execution(
            "ts_gap_fill requires 2 arguments (values, method)".to_string(),
        ));
    }

    let lists = as_list_array(&args[0])?;
    let methods = as_string_array(&args[1])?;

    let mut builder = ListBuilder::new(Float64Builder::new());

    for i in 0..lists.len() {
        if lists.is_null(i) || methods.is_null(i) {
            builder.append_null();
            continue;
        }

        let method = match methods.value(i).to_ascii_lowercase().as_str() {
            "forward" => GapFillMethod::Forward,
            "linear" => GapFillMethod::Linear,
            "zero" => GapFillMethod::Zero,
            other => {
                return Err(DataFusionError::Execution(format!(
                    "Unsupported ts_gap_fill method '{}': expected one of forward, linear, zero",
                    other
                )));
            }
        };

        let arr = lists.value(i);
        let vals = as_float64_array(&arr)?;
        let len = vals.len();

        let points: Vec<(i64, f64)> = (0..len)
            .filter_map(|j| {
                if vals.is_null(j) {
                    None
                } else {
                    Some((j as i64, vals.value(j)))
                }
            })
            .collect();

        if points.is_empty() {
            for _ in 0..len {
                builder.values().append_value(0.0);
            }
        } else {
            let first_idx = points[0].0 as usize;
            let last_idx = points.last().unwrap().0 as usize;
            let last_val = points.last().unwrap().1;
            let filled = gap_fill(&points, 1, method);

            for _ in 0..first_idx {
                builder.values().append_value(0.0);
            }
            for (_, v) in filled {
                builder.values().append_value(v);
            }
            let trailing_val = match method {
                GapFillMethod::Zero => 0.0,
                GapFillMethod::Forward | GapFillMethod::Linear => last_val,
            };
            for _ in (last_idx + 1)..len {
                builder.values().append_value(trailing_val);
            }
        }

        builder.append(true);
    }

    Ok(Arc::new(builder.finish()))
}

// Partitioning Logic
pub struct TimePartitioner {
    pub interval: Duration,
}

impl TimePartitioner {
    pub fn new(interval: Duration) -> Self {
        Self { interval }
    }

    pub fn get_partition(&self, check_time: chrono::DateTime<Utc>) -> String {
        if self.interval >= Duration::days(1) {
            let step = self.interval.num_seconds().max(86_400);
            let bucket = check_time.timestamp().div_euclid(step) * step;
            let aligned = Utc.timestamp_opt(bucket, 0).single().unwrap_or(check_time);
            aligned.format("partition_%Y_%m_%d").to_string()
        } else if self.interval >= Duration::hours(1) {
            let step = self.interval.num_seconds().max(3_600);
            let bucket = check_time.timestamp().div_euclid(step) * step;
            let aligned = Utc.timestamp_opt(bucket, 0).single().unwrap_or(check_time);
            aligned.format("partition_%Y_%m_%d_%H").to_string()
        } else {
            let step = self.interval.num_seconds().max(1);
            let bucket = check_time.timestamp().div_euclid(step) * step;
            format!("partition_{}", bucket)
        }
    }
}

// ===== Time Series Analysis Functions =====

/// Aggregation function for downsampling
#[derive(Clone, Copy, Debug)]
pub enum AggFn {
    Mean,
    Sum,
    Min,
    Max,
    Last,
    First,
    Count,
}

/// Gap-fill interpolation method
#[derive(Clone, Copy, Debug)]
pub enum GapFillMethod {
    /// Last Observation Carried Forward
    Forward,
    /// Linear interpolation between neighbors
    Linear,
    /// Fill with zero
    Zero,
}

/// Downsample time series data into fixed-width buckets.
/// `data`: (timestamp_ms, value) pairs sorted ascending.
/// `bucket_ms`: bucket width in milliseconds.
pub fn downsample(data: &[(i64, f64)], bucket_ms: i64, agg: AggFn) -> Vec<(i64, f64)> {
    if data.is_empty() || bucket_ms <= 0 {
        return vec![];
    }
    let start = (data[0].0 / bucket_ms) * bucket_ms;

    let mut buckets: std::collections::BTreeMap<i64, Vec<f64>> = std::collections::BTreeMap::new();
    for (t, v) in data {
        let bucket = ((*t - start) / bucket_ms) * bucket_ms + start;
        buckets.entry(bucket).or_default().push(*v);
    }

    buckets
        .into_iter()
        .map(|(ts, vals)| {
            let agg_val = match agg {
                AggFn::Mean => vals.iter().sum::<f64>() / vals.len() as f64,
                AggFn::Sum => vals.iter().sum(),
                AggFn::Min => vals.iter().cloned().fold(f64::INFINITY, f64::min),
                AggFn::Max => vals.iter().cloned().fold(f64::NEG_INFINITY, f64::max),
                AggFn::Last => *vals.last().unwrap(),
                AggFn::First => *vals.first().unwrap(),
                AggFn::Count => vals.len() as f64,
            };
            (ts, agg_val)
        })
        .collect()
}

/// Fill gaps in time series data at regular `step_ms` intervals.
pub fn gap_fill(data: &[(i64, f64)], step_ms: i64, method: GapFillMethod) -> Vec<(i64, f64)> {
    if data.is_empty() || step_ms <= 0 {
        return vec![];
    }
    let start = data[0].0;
    let end = data.last().unwrap().0;
    let mut result: Vec<(i64, f64)> = Vec::new();
    let mut data_idx = 0;

    let mut t = start;
    while t <= end {
        if data_idx < data.len() && data[data_idx].0 == t {
            result.push(data[data_idx]);
            data_idx += 1;
        } else {
            let fill_val = match method {
                GapFillMethod::Forward => result.last().map(|&(_, v)| v).unwrap_or(0.0),
                GapFillMethod::Zero => 0.0,
                GapFillMethod::Linear => {
                    let prev = result.last().cloned();
                    let next = data[data_idx..].iter().find(|(nt, _)| *nt > t);
                    match (prev, next) {
                        (Some((pt, pv)), Some((nt, nv))) => {
                            let ratio = (t - pt) as f64 / (*nt - pt) as f64;
                            pv + ratio * (nv - pv)
                        }
                        (Some((_, pv)), None) => pv,
                        _ => 0.0,
                    }
                }
            };
            result.push((t, fill_val));
        }
        t += step_ms;
    }
    result
}

/// Compute N-period simple moving average. Short windows return partial averages.
pub fn moving_average(data: &[f64], n: usize) -> Vec<f64> {
    if n == 0 {
        return data.to_vec();
    }
    data.iter()
        .enumerate()
        .map(|(i, _)| {
            let start = if i + 1 >= n { i + 1 - n } else { 0 };
            let window = &data[start..=i];
            window.iter().sum::<f64>() / window.len() as f64
        })
        .collect()
}

/// Lag: shift values forward by `n` positions. First `n` values are `None`.
pub fn lag(data: &[f64], n: usize) -> Vec<Option<f64>> {
    data.iter()
        .enumerate()
        .map(|(i, _)| if i >= n { Some(data[i - n]) } else { None })
        .collect()
}

/// Lead: shift values backward by `n` positions. Last `n` values are `None`.
pub fn lead(data: &[f64], n: usize) -> Vec<Option<f64>> {
    data.iter()
        .enumerate()
        .map(|(i, _)| {
            if i + n < data.len() {
                Some(data[i + n])
            } else {
                None
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_downsample_mean() {
        let readings = vec![
            (0i64, 1.0f64),
            (10_000, 2.0),
            (20_000, 3.0),
            (30_000, 4.0),
            (40_000, 5.0),
            (50_000, 6.0),
        ];
        let result = downsample(&readings, 30_000, AggFn::Mean);
        assert_eq!(result.len(), 2);
        assert!(
            (result[0].1 - 2.0).abs() < 0.001,
            "bucket 0 mean should be 2.0, got {}",
            result[0].1
        );
        assert!(
            (result[1].1 - 5.0).abs() < 0.001,
            "bucket 1 mean should be 5.0, got {}",
            result[1].1
        );
    }

    #[test]
    fn test_downsample_last() {
        let readings = vec![(0i64, 1.0f64), (10_000, 2.0), (20_000, 3.0)];
        let result = downsample(&readings, 30_000, AggFn::Last);
        assert_eq!(result.len(), 1);
        assert!((result[0].1 - 3.0).abs() < 0.001);
    }

    #[test]
    fn test_gap_fill_forward() {
        let data = vec![(0i64, 1.0f64), (10_000, 2.0), (30_000, 3.0)];
        let filled = gap_fill(&data, 10_000, GapFillMethod::Forward);
        assert!(
            filled.len() >= 3,
            "should have at least 4 entries (0, 10000, 20000, 30000)"
        );
        let t20 = filled.iter().find(|(t, _)| *t == 20_000);
        assert!(t20.is_some(), "gap at 20000 should be filled");
        assert!(
            (t20.unwrap().1 - 2.0).abs() < 0.001,
            "LOCF at 20000 should be 2.0"
        );
    }

    #[test]
    fn test_gap_fill_linear() {
        let data = vec![(0i64, 0.0f64), (20_000, 20.0f64)];
        let filled = gap_fill(&data, 10_000, GapFillMethod::Linear);
        let t10 = filled.iter().find(|(t, _)| *t == 10_000);
        assert!(t10.is_some(), "midpoint should be filled");
        assert!(
            (t10.unwrap().1 - 10.0).abs() < 0.001,
            "linear interp at 10000 should be 10.0, got {}",
            t10.unwrap().1
        );
    }

    #[test]
    fn test_moving_average() {
        let data: Vec<f64> = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let result = moving_average(&data, 3);
        assert_eq!(result.len(), 5);
        assert!(
            (result[2] - 2.0).abs() < 0.001,
            "avg(1,2,3)=2.0, got {}",
            result[2]
        );
        assert!(
            (result[3] - 3.0).abs() < 0.001,
            "avg(2,3,4)=3.0, got {}",
            result[3]
        );
        assert!(
            (result[4] - 4.0).abs() < 0.001,
            "avg(3,4,5)=4.0, got {}",
            result[4]
        );
    }

    #[test]
    fn test_lag() {
        let data = vec![1.0f64, 2.0, 3.0, 4.0];
        let lagged = lag(&data, 1);
        assert!(lagged[0].is_none());
        assert_eq!(lagged[1], Some(1.0));
        assert_eq!(lagged[3], Some(3.0));
    }

    #[test]
    fn test_lead() {
        let data = vec![1.0f64, 2.0, 3.0, 4.0];
        let led = lead(&data, 1);
        assert_eq!(led[0], Some(2.0));
        assert_eq!(led[2], Some(4.0));
        assert!(led[3].is_none());
    }

    #[test]
    fn test_time_partitioner_bucketing() {
        let t1 = Utc.with_ymd_and_hms(2026, 3, 15, 14, 2, 10).unwrap();
        let t2 = Utc.with_ymd_and_hms(2026, 3, 15, 14, 4, 59).unwrap();
        let t3 = Utc.with_ymd_and_hms(2026, 3, 15, 14, 5, 0).unwrap();
        let t_later_day = Utc.with_ymd_and_hms(2026, 3, 15, 23, 59, 59).unwrap();
        let t_next_day = Utc.with_ymd_and_hms(2026, 3, 16, 0, 0, 0).unwrap();

        let daily = TimePartitioner::new(Duration::days(1));
        assert_eq!(daily.get_partition(t1), "partition_2026_03_15");
        assert_eq!(daily.get_partition(t_later_day), "partition_2026_03_15");
        assert_eq!(daily.get_partition(t_next_day), "partition_2026_03_16");

        let hourly = TimePartitioner::new(Duration::hours(1));
        assert_eq!(hourly.get_partition(t1), "partition_2026_03_15_14");
        assert_eq!(hourly.get_partition(t2), "partition_2026_03_15_14");
        assert_eq!(hourly.get_partition(t_later_day), "partition_2026_03_15_23");

        let five_min = TimePartitioner::new(Duration::minutes(5));
        let p1 = five_min.get_partition(t1);
        let p2 = five_min.get_partition(t2);
        let p3 = five_min.get_partition(t3);
        assert_eq!(p1, p2);
        assert_ne!(p1, p3);
        assert_eq!(
            p1,
            format!("partition_{}", t1.timestamp().div_euclid(300) * 300)
        );
        assert_eq!(p3, format!("partition_{}", t3.timestamp()));
    }

    fn make_ts_ctx() -> SessionContext {
        let ctx = SessionContext::new();
        register_timeseries_functions(&ctx);
        ctx
    }

    #[tokio::test]
    async fn test_sql_time_bucket_sec() {
        let ctx = make_ts_ctx();
        let batches = ctx
            .sql("SELECT time_bucket_sec(300, 1000) AS b1, time_bucket_sec(300, -1) AS b2")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let b1 = as_int64_array(batches[0].column(0)).unwrap();
        let b2 = as_int64_array(batches[0].column(1)).unwrap();
        assert_eq!(b1.value(0), 900);
        assert_eq!(b2.value(0), -300);
    }

    #[tokio::test]
    async fn test_sql_time_trunc() {
        let ctx = make_ts_ctx();
        // 2026-03-18 is a Wednesday; ISO week starts Monday 2026-03-16T00:00:00Z.
        let sql = "\
            SELECT \
              time_trunc('second', arrow_cast('2026-03-18T14:37:45.123456789', 'Timestamp(Nanosecond, None)')) AS s, \
              time_trunc('minute', arrow_cast('2026-03-18T14:37:45.123456789', 'Timestamp(Nanosecond, None)')) AS m, \
              time_trunc('hour',   arrow_cast('2026-03-18T14:37:45.123456789', 'Timestamp(Nanosecond, None)')) AS h, \
              time_trunc('day',    arrow_cast('2026-03-18T14:37:45.123456789', 'Timestamp(Nanosecond, None)')) AS d, \
              time_trunc('week',   arrow_cast('2026-03-18T14:37:45.123456789', 'Timestamp(Nanosecond, None)')) AS w, \
              time_trunc('month',  arrow_cast('2026-03-18T14:37:45.123456789', 'Timestamp(Nanosecond, None)')) AS mo";
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let expected = [
            Utc.with_ymd_and_hms(2026, 3, 18, 14, 37, 45).unwrap(),
            Utc.with_ymd_and_hms(2026, 3, 18, 14, 37, 0).unwrap(),
            Utc.with_ymd_and_hms(2026, 3, 18, 14, 0, 0).unwrap(),
            Utc.with_ymd_and_hms(2026, 3, 18, 0, 0, 0).unwrap(),
            Utc.with_ymd_and_hms(2026, 3, 16, 0, 0, 0).unwrap(),
            Utc.with_ymd_and_hms(2026, 3, 1, 0, 0, 0).unwrap(),
        ];
        for (idx, exp) in expected.iter().enumerate() {
            let col = as_timestamp_nanosecond_array(batches[0].column(idx)).unwrap();
            assert_eq!(col.value(0), exp.timestamp_nanos_opt().unwrap());
        }
    }

    #[tokio::test]
    async fn test_sql_ts_moving_avg() {
        let ctx = make_ts_ctx();
        let batches = ctx
            .sql("SELECT ts_moving_avg([1.0, 2.0, 3.0, 4.0, 5.0], 3)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let list = as_list_array(batches[0].column(0)).unwrap();
        let inner = list.value(0);
        let vals = as_float64_array(&inner).unwrap();
        let expected = [1.0, 1.5, 2.0, 3.0, 4.0];
        assert_eq!(vals.len(), expected.len());
        for (i, exp) in expected.iter().enumerate() {
            assert!((vals.value(i) - exp).abs() < 1e-9);
        }
    }

    #[tokio::test]
    async fn test_sql_ts_gap_fill() {
        let ctx = make_ts_ctx();
        let sql = "\
            SELECT \
              ts_gap_fill([1.0, NULL, NULL, 4.0], 'forward') AS fwd, \
              ts_gap_fill([1.0, NULL, NULL, 4.0], 'linear') AS lin, \
              ts_gap_fill([1.0, NULL, NULL, 4.0], 'zero') AS z, \
              ts_gap_fill([NULL, 2.0, NULL, 4.0, NULL], 'linear') AS edge";
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();

        let extract = |col_idx: usize| -> Vec<f64> {
            let list = as_list_array(batches[0].column(col_idx)).unwrap();
            let inner = list.value(0);
            let vals = as_float64_array(&inner).unwrap();
            (0..vals.len()).map(|i| vals.value(i)).collect()
        };

        assert_eq!(extract(0), vec![1.0, 1.0, 1.0, 4.0]);
        assert_eq!(extract(1), vec![1.0, 2.0, 3.0, 4.0]);
        assert_eq!(extract(2), vec![1.0, 0.0, 0.0, 4.0]);
        assert_eq!(extract(3), vec![0.0, 2.0, 3.0, 4.0, 4.0]);
    }
}
