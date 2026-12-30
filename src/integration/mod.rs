//! Integration Module - CDC, ETL, and data connectors

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::{mpsc, RwLock};

/// Change event for CDC
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChangeEvent {
    pub id: String,
    pub table: String,
    pub operation: ChangeOperation,
    pub before: Option<serde_json::Value>,
    pub after: Option<serde_json::Value>,
    pub timestamp: i64,
    pub transaction_id: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ChangeOperation {
    Insert,
    Update,
    Delete,
}

/// Webhook configuration
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WebhookConfig {
    pub id: String,
    pub url: String,
    pub events: Vec<String>,
    pub headers: HashMap<String, String>,
    pub enabled: bool,
    pub retry_count: u8,
}

/// Data source connector
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DataSource {
    pub id: String,
    pub name: String,
    pub source_type: DataSourceType,
    pub connection_string: String,
    pub enabled: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum DataSourceType {
    PostgreSQL,
    MySQL,
    MongoDB,
    Kafka,
    S3,
    HTTP,
}

/// CDC stream manager
pub struct CDCManager {
    change_log: RwLock<Vec<ChangeEvent>>,
    subscribers: RwLock<Vec<mpsc::Sender<ChangeEvent>>>,
    webhooks: RwLock<Vec<WebhookConfig>>,
    max_log_size: usize,
}

impl CDCManager {
    pub fn new(max_log_size: usize) -> Self {
        Self {
            change_log: RwLock::new(Vec::new()),
            subscribers: RwLock::new(Vec::new()),
            webhooks: RwLock::new(Vec::new()),
            max_log_size,
        }
    }

    /// Record a change event
    pub async fn record_change(&self, event: ChangeEvent) {
        // Add to log
        let mut log = self.change_log.write().await;
        log.push(event.clone());

        // Trim if too large
        while log.len() > self.max_log_size {
            log.remove(0);
        }
        drop(log);

        // Notify subscribers
        let subscribers = self.subscribers.read().await;
        for tx in subscribers.iter() {
            let _ = tx.send(event.clone()).await;
        }

        // Trigger webhooks
        self.trigger_webhooks(&event).await;
    }

    /// Subscribe to changes
    pub async fn subscribe(&self) -> mpsc::Receiver<ChangeEvent> {
        let (tx, rx) = mpsc::channel(1000);
        let mut subscribers = self.subscribers.write().await;
        subscribers.push(tx);
        rx
    }

    /// Add webhook
    pub async fn add_webhook(&self, config: WebhookConfig) {
        let mut webhooks = self.webhooks.write().await;
        webhooks.push(config);
    }

    /// Trigger webhooks for event
    async fn trigger_webhooks(&self, event: &ChangeEvent) {
        let event_type = match event.operation {
            ChangeOperation::Insert => "insert",
            ChangeOperation::Update => "update",
            ChangeOperation::Delete => "delete",
        };

        let targets: Vec<WebhookConfig> = {
            let webhooks = self.webhooks.read().await;
            webhooks
                .iter()
                .filter(|webhook| {
                    webhook.enabled
                        && webhook
                            .events
                            .iter()
                            .any(|e| e == event_type || e == "*")
                })
                .cloned()
                .collect()
        };

        for webhook in &targets {
            if let Err(err) = Self::deliver_webhook(webhook, event).await {
                tracing::warn!(
                    webhook_id = %webhook.id,
                    url = %webhook.url,
                    "CDC webhook delivery failed: {}",
                    err
                );
            }
        }
    }

    /// Deliver a single CDC change event to a webhook endpoint.
    async fn deliver_webhook(webhook: &WebhookConfig, event: &ChangeEvent) -> Result<(), String> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(|e| format!("Failed to build HTTP client: {}", e))?;

        let mut req = client.post(&webhook.url).json(event);
        for (key, value) in &webhook.headers {
            req = req.header(key.as_str(), value.as_str());
        }

        let response = req
            .send()
            .await
            .map_err(|e| format!("Webhook POST to {} failed: {}", webhook.url, e))?;

        if !response.status().is_success() {
            return Err(format!(
                "Webhook POST to {} returned non-2xx status: {}",
                webhook.url,
                response.status()
            ));
        }

        Ok(())
    }

    /// Get recent changes
    pub async fn get_changes(&self, since_id: Option<&str>, limit: usize) -> Vec<ChangeEvent> {
        let log = self.change_log.read().await;

        let iter: Box<dyn Iterator<Item = &ChangeEvent>> = if let Some(id) = since_id {
            let start_idx = log.iter().position(|e| e.id == id).unwrap_or(0);
            Box::new(log.iter().skip(start_idx + 1))
        } else {
            Box::new(log.iter())
        };

        iter.take(limit).cloned().collect()
    }
}

/// ETL pipeline
pub struct ETLPipeline {
    sources: RwLock<HashMap<String, DataSource>>,
    transformers: RwLock<Vec<Box<dyn Transformer + Send + Sync>>>,
}

pub trait Transformer: Send + Sync {
    fn transform(&self, data: serde_json::Value) -> serde_json::Value;
    fn name(&self) -> &str;
}

impl ETLPipeline {
    pub fn new() -> Self {
        Self {
            sources: RwLock::new(HashMap::new()),
            transformers: RwLock::new(Vec::new()),
        }
    }

    /// Register data source
    pub async fn register_source(&self, source: DataSource) {
        let mut sources = self.sources.write().await;
        sources.insert(source.id.clone(), source);
    }

    /// Extract data from source
    pub async fn extract(
        &self,
        source_id: &str,
        query: &str,
    ) -> Result<Vec<serde_json::Value>, String> {
        let sources = self.sources.read().await;
        let source = sources.get(source_id).ok_or("Source not found")?;

        if !source.enabled {
            return Err("Source is disabled".to_string());
        }

        // In production: connect to source and extract data
        // match source.source_type {
        //     DataSourceType::PostgreSQL => {
        //         let pool = PgPool::connect(&source.connection_string).await?;
        //         sqlx::query(query).fetch_all(&pool).await?
        //     }
        //     ...
        // }

        Ok(vec![])
    }

    /// Transform data through pipeline
    pub async fn transform(&self, data: Vec<serde_json::Value>) -> Vec<serde_json::Value> {
        let transformers = self.transformers.read().await;

        data.into_iter()
            .map(|mut row| {
                for transformer in transformers.iter() {
                    row = transformer.transform(row);
                }
                row
            })
            .collect()
    }

    /// List sources
    pub async fn list_sources(&self) -> Vec<DataSource> {
        let sources = self.sources.read().await;
        sources.values().cloned().collect()
    }
}

impl Default for ETLPipeline {
    fn default() -> Self {
        Self::new()
    }
}

impl Default for CDCManager {
    fn default() -> Self {
        Self::new(100000)
    }
}

// Kafka integration module
pub mod kafka;

// CDC event types and webhook delivery
pub mod cdc;

// PostgreSQL logical-replication CDC connector
pub mod postgres;

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn read_http_request(stream: &mut tokio::net::TcpStream) -> String {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        let header_end = loop {
            let n = stream.read(&mut tmp).await.expect("read headers");
            assert!(n > 0, "unexpected EOF while reading headers");
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };

        let headers = String::from_utf8_lossy(&buf[..header_end]);
        let content_length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                if name.eq_ignore_ascii_case("content-length") {
                    value.trim().parse::<usize>().ok()
                } else {
                    None
                }
            })
            .unwrap_or(0);

        while buf.len() < header_end + content_length {
            let n = stream.read(&mut tmp).await.expect("read body");
            assert!(n > 0, "unexpected EOF while reading body");
            buf.extend_from_slice(&tmp[..n]);
        }

        String::from_utf8(buf).expect("valid UTF-8 HTTP request")
    }

    fn sample_event() -> ChangeEvent {
        ChangeEvent {
            id: "evt-1".to_string(),
            table: "orders".to_string(),
            operation: ChangeOperation::Insert,
            before: None,
            after: Some(serde_json::json!({ "id": 42, "total": 19.99 })),
            timestamp: 1700000000,
            transaction_id: Some(7),
        }
    }

    #[tokio::test]
    async fn test_cdc_webhook_delivery_to_local_tcp_listener() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local listener");
        let addr = listener.local_addr().expect("listener addr");

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept connection");
            let req = read_http_request(&mut stream).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .expect("write response");
            stream.flush().await.expect("flush response");
            req
        });

        let mut headers = HashMap::new();
        headers.insert("x-cdc-secret".to_string(), "hook-token".to_string());

        let manager = CDCManager::new(100);
        manager
            .add_webhook(WebhookConfig {
                id: "wh-1".to_string(),
                url: format!("http://{}/cdc", addr),
                events: vec!["insert".to_string()],
                headers,
                enabled: true,
                retry_count: 0,
            })
            .await;

        let event = sample_event();
        manager.record_change(event.clone()).await;

        let captured = server.await.expect("server task join");
        let (raw_head, raw_body) = captured.split_once("\r\n\r\n").expect("HTTP separator");
        assert!(
            raw_head.starts_with("POST /cdc HTTP/1.1\r\n"),
            "unexpected request line: {}",
            raw_head
        );
        assert!(
            raw_head
                .to_ascii_lowercase()
                .contains("x-cdc-secret: hook-token"),
            "missing custom header in: {}",
            raw_head
        );

        let body: serde_json::Value = serde_json::from_str(raw_body).expect("valid JSON body");
        assert_eq!(body["id"], event.id);
        assert_eq!(body["table"], event.table);
        assert_eq!(body["operation"], "Insert");
        assert_eq!(body["after"]["id"], 42);
        assert_eq!(body["transaction_id"], 7);
    }

    #[tokio::test]
    async fn test_cdc_webhook_delivery_returns_err_on_non_2xx() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local listener");
        let addr = listener.local_addr().expect("listener addr");

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept connection");
            let _ = read_http_request(&mut stream).await;
            stream
                .write_all(
                    b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .expect("write response");
            stream.flush().await.expect("flush response");
        });

        let webhook = WebhookConfig {
            id: "wh-err".to_string(),
            url: format!("http://{}/cdc", addr),
            events: vec!["*".to_string()],
            headers: HashMap::new(),
            enabled: true,
            retry_count: 0,
        };

        let result = CDCManager::deliver_webhook(&webhook, &sample_event()).await;
        server.await.expect("server task join");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("500"));
    }
}
