//! Vector search utilities

use datafusion::arrow::array::{Array, ArrayRef, Float64Array};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::cast::{as_float64_array, as_list_array};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{create_udf, Volatility};
use datafusion::physical_plan::functions::make_scalar_function;
use std::sync::Arc;

/// Cosine similarity between two vectors
pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() || a.is_empty() { return 0.0; }
    let dot: f32 = a.iter().zip(b.iter()).map(|(x, y)| x * y).sum();
    let norm_a: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
    let norm_b: f32 = b.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm_a == 0.0 || norm_b == 0.0 { 0.0 } else { dot / (norm_a * norm_b) }
}

/// L2 (Euclidean) distance
pub fn l2_distance(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() { return f32::MAX; }
    a.iter().zip(b.iter()).map(|(x, y)| (x - y).powi(2)).sum::<f32>().sqrt()
}

/// Dot product between two vectors
pub fn dot_product(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    a.iter().zip(b.iter()).map(|(x, y)| x * y).sum()
}

/// Reciprocal Rank Fusion for hybrid search
pub fn rrf(ranks: &[usize], k: f32) -> f32 {
    ranks.iter().map(|&r| 1.0 / (k + r as f32)).sum()
}

/// Normalize vector to unit length
pub fn normalize(v: &mut [f32]) {
    let norm: f32 = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 0.0 { for x in v.iter_mut() { *x /= norm; } }
}

/// Register vector SQL scalar UDFs (`cosine_similarity`, `l2_distance`, `dot_product`)
pub fn register_vector_functions(ctx: &SessionContext) {
    let list_f64_type = DataType::List(Arc::new(Field::new("item", DataType::Float64, true)));

    let cosine_udf = create_udf(
        "cosine_similarity",
        vec![list_f64_type.clone(), list_f64_type.clone()],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        make_scalar_function(cosine_similarity_impl),
    );

    let l2_udf = create_udf(
        "l2_distance",
        vec![list_f64_type.clone(), list_f64_type.clone()],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        make_scalar_function(l2_distance_impl),
    );

    let dot_udf = create_udf(
        "dot_product",
        vec![list_f64_type.clone(), list_f64_type],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        make_scalar_function(dot_product_impl),
    );

    ctx.register_udf(cosine_udf);
    ctx.register_udf(l2_udf);
    ctx.register_udf(dot_udf);
}

fn eval_vector_pair<F>(name: &str, args: &[ArrayRef], op: F) -> Result<ArrayRef>
where
    F: Fn(&Float64Array, &Float64Array) -> f64,
{
    if args.len() != 2 {
        return Err(DataFusionError::Execution(format!(
            "{} requires 2 arguments (vector_a, vector_b)",
            name
        )));
    }

    let lists_a = as_list_array(&args[0])?;
    let lists_b = as_list_array(&args[1])?;
    let len = lists_a.len();
    let mut results: Vec<Option<f64>> = Vec::with_capacity(len);

    for i in 0..len {
        if lists_a.is_null(i) || lists_b.is_null(i) {
            results.push(None);
            continue;
        }

        let arr_a = lists_a.value(i);
        let arr_b = lists_b.value(i);
        let vals_a = as_float64_array(&arr_a)?;
        let vals_b = as_float64_array(&arr_b)?;

        if vals_a.len() != vals_b.len() {
            results.push(Some(f64::NAN));
            continue;
        }

        if vals_a.null_count() > 0 || vals_b.null_count() > 0 {
            results.push(None);
            continue;
        }

        if vals_a.is_empty() {
            results.push(Some(0.0));
            continue;
        }

        results.push(Some(op(vals_a, vals_b)));
    }

    Ok(Arc::new(Float64Array::from(results)))
}

fn cosine_similarity_impl(args: &[ArrayRef]) -> Result<ArrayRef> {
    eval_vector_pair("cosine_similarity", args, |a, b| {
        let mut dot = 0.0_f64;
        let mut norm_a_sq = 0.0_f64;
        let mut norm_b_sq = 0.0_f64;
        for j in 0..a.len() {
            let x = a.value(j);
            let y = b.value(j);
            dot += x * y;
            norm_a_sq += x * x;
            norm_b_sq += y * y;
        }
        let denom = norm_a_sq.sqrt() * norm_b_sq.sqrt();
        if denom == 0.0 {
            0.0
        } else {
            dot / denom
        }
    })
}

fn l2_distance_impl(args: &[ArrayRef]) -> Result<ArrayRef> {
    eval_vector_pair("l2_distance", args, |a, b| {
        let mut sum_sq = 0.0_f64;
        for j in 0..a.len() {
            let d = a.value(j) - b.value(j);
            sum_sq += d * d;
        }
        sum_sq.sqrt()
    })
}

fn dot_product_impl(args: &[ArrayRef]) -> Result<ArrayRef> {
    eval_vector_pair("dot_product", args, |a, b| {
        let mut dot = 0.0_f64;
        for j in 0..a.len() {
            dot += a.value(j) * b.value(j);
        }
        dot
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_vector_ctx() -> SessionContext {
        let ctx = SessionContext::new();
        register_vector_functions(&ctx);
        ctx
    }

    #[test]
    fn test_dot_product_slice() {
        assert!((dot_product(&[1.0, 2.0, 3.0], &[4.0, 5.0, 6.0]) - 32.0).abs() < 1e-6);
        assert_eq!(dot_product(&[1.0, 2.0], &[1.0]), 0.0);
        assert_eq!(dot_product(&[], &[]), 0.0);
    }

    #[tokio::test]
    async fn test_sql_cosine_similarity_identical_and_orthogonal() {
        let ctx = make_vector_ctx();
        let sql = "\
            SELECT \
              cosine_similarity(make_array(1.0, 0.0), make_array(1.0, 0.0)) AS ident, \
              cosine_similarity(make_array(1.0, 0.0), make_array(0.0, 1.0)) AS ortho, \
              cosine_similarity(make_array(1.0, 0.0), make_array(-1.0, 0.0)) AS opp, \
              cosine_similarity(make_array(0.0, 0.0), make_array(1.0, 0.0)) AS zero";
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let ident = as_float64_array(batches[0].column(0)).unwrap();
        let ortho = as_float64_array(batches[0].column(1)).unwrap();
        let opp = as_float64_array(batches[0].column(2)).unwrap();
        let zero = as_float64_array(batches[0].column(3)).unwrap();

        assert!((ident.value(0) - 1.0).abs() < 1e-9);
        assert!(ortho.value(0).abs() < 1e-9);
        assert!((opp.value(0) + 1.0).abs() < 1e-9);
        assert_eq!(zero.value(0), 0.0);
    }

    #[tokio::test]
    async fn test_sql_l2_distance() {
        let ctx = make_vector_ctx();
        let sql = "\
            SELECT \
              l2_distance(make_array(0.0, 0.0), make_array(3.0, 4.0)) AS d345, \
              l2_distance(make_array(1.0, 2.0), make_array(1.0, 2.0)) AS same";
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let d345 = as_float64_array(batches[0].column(0)).unwrap();
        let same = as_float64_array(batches[0].column(1)).unwrap();

        assert!((d345.value(0) - 5.0).abs() < 1e-9);
        assert!(same.value(0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn test_sql_dot_product() {
        let ctx = make_vector_ctx();
        let sql = "\
            SELECT \
              dot_product(make_array(1.0, 2.0, 3.0), make_array(4.0, 5.0, 6.0)) AS dp, \
              dot_product(make_array(1.0, 0.0), make_array(0.0, 1.0)) AS ortho";
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let dp = as_float64_array(batches[0].column(0)).unwrap();
        let ortho = as_float64_array(batches[0].column(1)).unwrap();

        assert!((dp.value(0) - 32.0).abs() < 1e-9);
        assert!(ortho.value(0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn test_sql_vector_nulls_and_mismatch() {
        let ctx = make_vector_ctx();
        let sql = "\
            SELECT \
              cosine_similarity(CASE WHEN false THEN make_array(1.0, 0.0) ELSE NULL END, make_array(1.0, 0.0)) AS cos_null, \
              l2_distance(make_array(1.0, 2.0), make_array(1.0, NULL)) AS l2_elem_null, \
              dot_product(make_array(1.0, 2.0), make_array(1.0)) AS dot_mismatch, \
              cosine_similarity(make_array(1.0, 2.0), make_array(1.0)) AS cos_mismatch, \
              l2_distance(make_array(1.0, 2.0), make_array(1.0)) AS l2_mismatch";
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();

        assert!(as_float64_array(batches[0].column(0)).unwrap().is_null(0));
        assert!(as_float64_array(batches[0].column(1)).unwrap().is_null(0));
        assert!(as_float64_array(batches[0].column(2)).unwrap().value(0).is_nan());
        assert!(as_float64_array(batches[0].column(3)).unwrap().value(0).is_nan());
        assert!(as_float64_array(batches[0].column(4)).unwrap().value(0).is_nan());
    }
}
