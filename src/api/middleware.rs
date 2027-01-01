//! API Middleware - Authentication, rate limiting, tracing, etc.

use axum::{
    body::{to_bytes, Body},
    extract::Request,
    http::{header, HeaderValue, StatusCode},
    middleware::Next,
    response::Response,
    Extension,
};
use flate2::{write::GzEncoder, Compression};
use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

const MIN_COMPRESS_BYTES: usize = 1024;
const MAX_COMPRESS_BUFFER_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Claims {
    pub sub: String,
    pub exp: usize,
    pub roles: Vec<String>,
}

/// Request context extracted by middleware
#[derive(Clone, Debug)]
pub struct RequestContext {
    pub user_id: Option<String>,
    pub roles: Vec<String>,
    pub request_id: String,
    pub client_ip: Option<String>,
}

fn resolve_jwt_secret() -> Result<String, StatusCode> {
    if let Ok(secret) = std::env::var("JWT_SECRET") {
        if !secret.is_empty() {
            return Ok(secret);
        }
    }
    let env_name = std::env::var("MIRACLEDB_ENV")
        .or_else(|_| std::env::var("RUST_ENV"))
        .unwrap_or_default();
    if matches!(env_name.to_ascii_lowercase().as_str(), "production" | "prod") {
        tracing::error!("JWT_SECRET must be set in production mode");
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok("default_secret_do_not_use_in_prod".to_string())
}

fn extract_client_ip(request: &Request) -> String {
    request
        .headers()
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_string()
}

/// JWT authentication middleware
pub async fn auth_middleware(mut request: Request, next: Next) -> Result<Response, StatusCode> {
    let path = request.uri().path();
    let method = request.method().clone();

    // Skip auth for public endpoints (HTML shells, health, metrics, OpenAPI, login)
    let public_paths = [
        "/health",
        "/ready",
        "/metrics",
        "/api/docs",
        "/api/docs/openapi.json",
        "/admin",
        "/admin/",
        "/admin/dashboard",
        "/admin/v2",
        "/admin/v2/",
        "/admin/api/auth/login",
    ];

    // Check exact matches
    if public_paths.contains(&path) {
        return Ok(next.run(request).await);
    }

    // Allow GraphQL playground HTML shell (GET /graphql) while requiring auth for POST /graphql
    if method == axum::http::Method::GET && (path == "/graphql" || path == "/graphql/") {
        return Ok(next.run(request).await);
    }

    // Check prefix matches for public paths
    let public_prefixes = [
        "/ws/",     // WebSocket upgrade happens before auth header is available
        "/events/", // SSE connections
    ];

    for prefix in public_prefixes {
        if path.starts_with(prefix) {
            return Ok(next.run(request).await);
        }
    }

    // Enforce IntrusionDetector IP blocklist if mounted
    let client_ip = extract_client_ip(&request);
    let ids = request
        .extensions()
        .get::<Arc<crate::security::IntrusionDetector>>()
        .cloned();
    if let Some(ref detector) = ids {
        if detector.is_ip_blocked(&client_ip) {
            return Err(StatusCode::TOO_MANY_REQUESTS);
        }
    }

    let api_key_header = request
        .headers()
        .get("X-API-Key")
        .and_then(|v| v.to_str().ok());

    // 1. API Key Auth
    if let Some(key) = api_key_header {
        let sec_mgr = request
            .extensions()
            .get::<Arc<crate::security::SecurityManager>>();
        if let Some(mgr) = sec_mgr {
            if let Some(api_key) = mgr.api_keys.validate(key).await {
                // Return Claims-like object or populate extensions
                let claims = Claims {
                    sub: api_key.user_id,
                    exp: usize::MAX, // API keys don't expire in this JWT sense
                    roles: api_key.roles,
                };
                request.extensions_mut().insert(claims);
                return Ok(next.run(request).await);
            }
        }
    }

    let auth_header = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());

    match auth_header {
        Some(auth) if auth.starts_with("Bearer ") => {
            let token = &auth[7..];
            let secret = resolve_jwt_secret()?;
            let key = DecodingKey::from_secret(secret.as_bytes());

            let validation = Validation::new(Algorithm::HS256);

            match decode::<Claims>(token, &key, &validation) {
                Ok(token_data) => {
                    // Token is valid, insert claims into request extension
                    request.extensions_mut().insert(token_data.claims);
                    Ok(next.run(request).await)
                }
                Err(_) => {
                    if let Some(ref detector) = ids {
                        let _ = detector.record_auth_failure(&client_ip, "bearer");
                    }
                    Err(StatusCode::UNAUTHORIZED)
                }
            }
        }
        _ => {
            if let Some(ref detector) = ids {
                let _ = detector.record_auth_failure(&client_ip, "anonymous");
            }
            Err(StatusCode::UNAUTHORIZED)
        }
    }
}

/// Rate limiter state
pub struct RateLimiter {
    requests: RwLock<HashMap<String, Vec<Instant>>>,
    max_requests: usize,
    window: Duration,
}

impl RateLimiter {
    pub fn new(max_requests: usize, window_seconds: u64) -> Self {
        Self {
            requests: RwLock::new(HashMap::new()),
            max_requests,
            window: Duration::from_secs(window_seconds),
        }
    }

    pub async fn check(&self, key: &str) -> bool {
        let now = Instant::now();
        let mut requests = self.requests.write().await;

        let entry = requests.entry(key.to_string()).or_insert_with(Vec::new);

        // Remove old requests
        entry.retain(|t| now.duration_since(*t) < self.window);

        if entry.len() >= self.max_requests {
            return false;
        }

        entry.push(now);
        true
    }
}

/// Rate limiting middleware (with state)
pub async fn rate_limit_middleware(
    // Access state via Extension
    Extension(limiter): Extension<Arc<RateLimiter>>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    // Extract client IP (simplified, should use X-Forwarded-For in real reverse proxy setup)
    let client_ip = request
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|ci| ci.0.ip().to_string())
        .unwrap_or_else(|| "unknown".to_string());

    if !limiter.check(&client_ip).await {
        tracing::warn!("Rate limit exceeded for {}", client_ip);
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }

    Ok(next.run(request).await)
}

/// Request logging middleware
pub async fn logging_middleware(request: Request, next: Next) -> Result<Response, StatusCode> {
    let method = request.method().clone();
    let uri = request.uri().clone();
    let start = Instant::now();

    let request_id = uuid::Uuid::new_v4().to_string();

    tracing::info!(
        request_id = %request_id,
        method = %method,
        uri = %uri,
        "Request started"
    );

    let response = next.run(request).await;

    let duration = start.elapsed();

    tracing::info!(
        request_id = %request_id,
        method = %method,
        uri = %uri,
        status = %response.status().as_u16(),
        duration_ms = %duration.as_millis(),
        "Request completed"
    );

    Ok(response)
}

/// CORS middleware
pub async fn cors_middleware(request: Request, next: Next) -> Result<Response, StatusCode> {
    let mut response = next.run(request).await;

    let headers = response.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, "*".parse().unwrap());
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        "GET, POST, PUT, DELETE, OPTIONS".parse().unwrap(),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        "Content-Type, Authorization".parse().unwrap(),
    );

    Ok(response)
}

/// Compression middleware
pub async fn compression_middleware(request: Request, next: Next) -> Result<Response, StatusCode> {
    let wants_gzip = request
        .headers()
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.to_ascii_lowercase().contains("gzip"))
        .unwrap_or(false);

    let response = next.run(request).await;

    if !wants_gzip {
        return Ok(response);
    }

    if response.headers().contains_key(header::CONTENT_ENCODING) {
        return Ok(response);
    }

    let is_sse = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|v| {
            v.split(';')
                .next()
                .map(|media| media.trim().eq_ignore_ascii_case("text/event-stream"))
                .unwrap_or(false)
        })
        .unwrap_or(false);
    if is_sse {
        return Ok(response);
    }

    let status = response.status();
    if status == StatusCode::NO_CONTENT
        || status == StatusCode::NOT_MODIFIED
        || status.is_informational()
    {
        return Ok(response);
    }

    let content_length_too_small = response
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<usize>().ok())
        .map(|len| len < MIN_COMPRESS_BYTES)
        .unwrap_or(false);
    if content_length_too_small {
        return Ok(response);
    }

    let (mut parts, body) = response.into_parts();
    let bytes = to_bytes(body, MAX_COMPRESS_BUFFER_BYTES)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    if bytes.len() >= MIN_COMPRESS_BYTES {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder
            .write_all(&bytes)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let compressed = encoder
            .finish()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        if compressed.len() < bytes.len() {
            parts
                .headers
                .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
            match parts.headers.get(header::VARY) {
                Some(existing) => {
                    if let Ok(existing_str) = existing.to_str() {
                        let already_has = existing_str.split(',').any(|v| {
                            let trimmed = v.trim();
                            trimmed.eq_ignore_ascii_case("accept-encoding") || trimmed == "*"
                        });
                        if !already_has {
                            let combined = if existing_str.trim().is_empty() {
                                "accept-encoding".to_string()
                            } else {
                                format!("{}, accept-encoding", existing_str.trim())
                            };
                            if let Ok(val) = HeaderValue::from_str(&combined) {
                                parts.headers.insert(header::VARY, val);
                            }
                        }
                    }
                }
                None => {
                    parts
                        .headers
                        .insert(header::VARY, HeaderValue::from_static("accept-encoding"));
                }
            }
            if let Ok(len_val) = HeaderValue::from_str(&compressed.len().to_string()) {
                parts.headers.insert(header::CONTENT_LENGTH, len_val);
            } else {
                parts.headers.remove(header::CONTENT_LENGTH);
            }
            return Ok(Response::from_parts(parts, Body::from(compressed)));
        }
    }

    Ok(Response::from_parts(parts, Body::from(bytes)))
}

/// Timeout middleware
pub async fn timeout_middleware(request: Request, next: Next) -> Result<Response, StatusCode> {
    let timeout = Duration::from_secs(30);

    match tokio::time::timeout(timeout, next.run(request)).await {
        Ok(response) => Ok(response),
        Err(_) => Err(StatusCode::REQUEST_TIMEOUT),
    }
}

/// Request ID middleware
pub async fn request_id_middleware(
    mut request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let request_id = uuid::Uuid::new_v4().to_string();

    request
        .headers_mut()
        .insert("X-Request-ID", request_id.parse().unwrap());

    let mut response = next.run(request).await;

    response
        .headers_mut()
        .insert("X-Request-ID", request_id.parse().unwrap());

    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{middleware, routing::get, Router};
    use flate2::read::GzDecoder;
    use std::io::Read;
    use tower::ServiceExt;

    fn test_router() -> Router {
        Router::new()
            .route(
                "/large",
                get(|| async { "hello miracledb compression test! ".repeat(100) }),
            )
            .route("/small", get(|| async { "small payload" }))
            .route(
                "/sse",
                get(|| async {
                    let payload = "data: event payload line\n\n".repeat(100);
                    axum::http::Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
                        .body(Body::from(payload))
                        .unwrap()
                }),
            )
            .layer(middleware::from_fn(compression_middleware))
    }

    #[tokio::test]
    async fn compression_compresses_large_gzip_response() {
        let expected = "hello miracledb compression test! ".repeat(100);
        let response = test_router()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/large")
                    .header(header::ACCEPT_ENCODING, "gzip, deflate")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        assert!(response
            .headers()
            .get(header::VARY)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.to_ascii_lowercase().contains("accept-encoding"))
            .unwrap_or(false));

        let content_length_header = response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        let compressed = to_bytes(response.into_body(), MAX_COMPRESS_BUFFER_BYTES)
            .await
            .unwrap();
        assert!(compressed.len() >= 2);
        assert_eq!(compressed[0], 0x1f);
        assert_eq!(compressed[1], 0x8b);
        assert!(compressed.len() < expected.len());
        let compressed_len = compressed.len().to_string();
        assert_eq!(
            content_length_header.as_deref(),
            Some(compressed_len.as_str())
        );

        let mut decoder = GzDecoder::new(&compressed[..]);
        let mut decompressed = Vec::new();
        decoder.read_to_end(&mut decompressed).unwrap();
        assert_eq!(decompressed, expected.as_bytes());
    }

    #[tokio::test]
    async fn compression_skips_small_response() {
        let response = test_router()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/small")
                    .header(header::ACCEPT_ENCODING, "gzip")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(header::CONTENT_ENCODING).is_none());

        let body = to_bytes(response.into_body(), MAX_COMPRESS_BUFFER_BYTES)
            .await
            .unwrap();
        assert_eq!(&body[..], b"small payload");
    }

    #[tokio::test]
    async fn compression_skips_sse_response() {
        let expected = "data: event payload line\n\n".repeat(100);
        let response = test_router()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/sse")
                    .header(header::ACCEPT_ENCODING, "gzip")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(header::CONTENT_ENCODING).is_none());

        let body = to_bytes(response.into_body(), MAX_COMPRESS_BUFFER_BYTES)
            .await
            .unwrap();
        assert_eq!(&body[..], expected.as_bytes());
    }

    #[tokio::test]
    async fn compression_skips_without_accept_encoding_gzip() {
        let expected = "hello miracledb compression test! ".repeat(100);

        for accept in [None, Some("deflate")] {
            let mut builder = axum::http::Request::builder().uri("/large");
            if let Some(enc) = accept {
                builder = builder.header(header::ACCEPT_ENCODING, enc);
            }
            let response = test_router()
                .oneshot(builder.body(Body::empty()).unwrap())
                .await
                .unwrap();

            assert_eq!(response.status(), StatusCode::OK);
            assert!(response.headers().get(header::CONTENT_ENCODING).is_none());

            let body = to_bytes(response.into_body(), MAX_COMPRESS_BUFFER_BYTES)
                .await
                .unwrap();
            assert_eq!(&body[..], expected.as_bytes());
        }
    }

    fn auth_test_router(ids: Arc<crate::security::IntrusionDetector>) -> Router {
        Router::new()
            .route("/health", get(|| async { "OK" }))
            .route("/admin/api/auth/login", axum::routing::post(|| async { "login" }))
            .route("/admin/api/query", axum::routing::post(|| async { "admin_query" }))
            .route("/graphql", get(|| async { "playground" }).post(|| async { "gql_result" }))
            .route("/api/v1/debug/benchmark", axum::routing::post(|| async { "bench" }))
            .layer(axum::middleware::from_fn(auth_middleware))
            .layer(Extension(ids))
    }

    #[tokio::test]
    async fn auth_gates_graphql_post_admin_api_and_benchmark() {
        let ids = Arc::new(crate::security::IntrusionDetector::new());
        let app = auth_test_router(ids.clone());

        // Public health, login, and GET /graphql playground remain accessible
        for (method, uri) in [
            ("GET", "/health"),
            ("POST", "/admin/api/auth/login"),
            ("GET", "/graphql"),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{method} {uri} should be public");
        }

        // Mutating/sensitive endpoints require auth
        for (method, uri) in [
            ("POST", "/graphql"),
            ("POST", "/admin/api/query"),
            ("POST", "/api/v1/debug/benchmark"),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("x-forwarded-for", "10.0.0.1")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::UNAUTHORIZED,
                "{method} {uri} must require auth"
            );
        }

        // Valid JWT succeeds on POST /graphql
        let secret = resolve_jwt_secret().unwrap();
        let claims = Claims {
            sub: "alice".to_string(),
            exp: (chrono::Utc::now().timestamp() + 3600) as usize,
            roles: vec!["admin".to_string()],
        };
        let token = jsonwebtoken::encode(
            &jsonwebtoken::Header::default(),
            &claims,
            &jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()),
        )
        .unwrap();
        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/graphql")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn auth_blocks_brute_force_ip_via_intrusion_detector() {
        let ids = Arc::new(crate::security::IntrusionDetector::new());
        let app = auth_test_router(ids);

        let mut saw_429 = false;
        for _ in 0..8 {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/graphql")
                        .header("x-forwarded-for", "203.0.113.9")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            if resp.status() == StatusCode::TOO_MANY_REQUESTS {
                saw_429 = true;
                break;
            }
        }
        assert!(saw_429, "expected brute-force IP to be blocked with 429");
    }
}
