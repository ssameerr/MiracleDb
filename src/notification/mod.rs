//! Notification Module - Alert and notification system

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};

/// Notification priority
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum Priority {
    Low,
    Normal,
    High,
    Critical,
}

/// Notification channel type
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ChannelType {
    Email {
        address: String,
    },
    Webhook {
        url: String,
        headers: HashMap<String, String>,
    },
    Slack {
        webhook_url: String,
        channel: String,
    },
    PagerDuty {
        service_key: String,
    },
    InApp {
        user_id: String,
    },
}

/// Alert rule
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AlertRule {
    pub id: String,
    pub name: String,
    pub condition: AlertCondition,
    pub channels: Vec<String>,
    pub priority: Priority,
    pub enabled: bool,
    pub cooldown_seconds: u64,
    pub last_triggered: Option<i64>,
}

/// Alert condition
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum AlertCondition {
    MetricAbove { metric: String, threshold: f64 },
    MetricBelow { metric: String, threshold: f64 },
    ErrorRate { threshold: f64, window_seconds: u64 },
    Latency { percentile: u8, threshold_ms: u64 },
    Custom { expression: String },
}

/// Notification
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Notification {
    pub id: String,
    pub title: String,
    pub message: String,
    pub priority: Priority,
    pub source: String,
    pub timestamp: i64,
    pub metadata: HashMap<String, String>,
}

/// Channel config
#[derive(Clone, Debug)]
pub struct Channel {
    pub id: String,
    pub channel_type: ChannelType,
    pub enabled: bool,
}

/// Notification manager
pub struct NotificationManager {
    channels: RwLock<HashMap<String, Channel>>,
    rules: RwLock<HashMap<String, AlertRule>>,
    queue: mpsc::Sender<Notification>,
    history: RwLock<Vec<Notification>>,
    in_app_inbox: RwLock<HashMap<String, Vec<Notification>>>,
    max_history: usize,
}

impl NotificationManager {
    pub fn new() -> (Self, mpsc::Receiver<Notification>) {
        let (tx, rx) = mpsc::channel(1000);
        let manager = Self {
            channels: RwLock::new(HashMap::new()),
            rules: RwLock::new(HashMap::new()),
            queue: tx,
            history: RwLock::new(Vec::new()),
            in_app_inbox: RwLock::new(HashMap::new()),
            max_history: 1000,
        };
        (manager, rx)
    }

    /// Register a notification channel
    pub async fn register_channel(&self, id: &str, channel_type: ChannelType) {
        let channel = Channel {
            id: id.to_string(),
            channel_type,
            enabled: true,
        };
        let mut channels = self.channels.write().await;
        channels.insert(id.to_string(), channel);
    }

    /// Create an alert rule
    pub async fn create_rule(&self, rule: AlertRule) {
        let mut rules = self.rules.write().await;
        rules.insert(rule.id.clone(), rule);
    }

    /// Send a notification
    pub async fn send(&self, notification: Notification) -> Result<(), String> {
        // Add to history
        let mut history = self.history.write().await;
        history.push(notification.clone());
        if history.len() > self.max_history {
            history.remove(0);
        }
        drop(history);

        // Queue for delivery
        self.queue
            .send(notification)
            .await
            .map_err(|e| format!("Failed to queue notification: {}", e))
    }

    /// Send to specific channels
    pub async fn send_to_channels(
        &self,
        notification: Notification,
        channel_ids: &[String],
    ) -> Result<(), String> {
        let channels = self.channels.read().await;

        for channel_id in channel_ids {
            if let Some(channel) = channels.get(channel_id) {
                if channel.enabled {
                    self.deliver(&notification, &channel.channel_type).await?;
                }
            }
        }

        Ok(())
    }

    /// Deliver notification to channel
    async fn deliver(
        &self,
        notification: &Notification,
        channel_type: &ChannelType,
    ) -> Result<(), String> {
        match channel_type {
            ChannelType::Email { address } => {
                // Logs only when no external SMTP transport is configured.
                tracing::info!(
                    "Email transport not configured; would send email to {}: {}",
                    address,
                    notification.title
                );
                Ok(())
            }
            ChannelType::Webhook { url, headers } => {
                let client = reqwest::Client::builder()
                    .timeout(std::time::Duration::from_secs(10))
                    .build()
                    .map_err(|e| format!("Failed to build HTTP client: {}", e))?;

                let payload = serde_json::json!({
                    "id": notification.id,
                    "title": notification.title,
                    "message": notification.message,
                    "severity": notification.priority,
                    "source": notification.source,
                    "timestamp": notification.timestamp,
                    "metadata": notification.metadata,
                });

                let mut req = client.post(url).json(&payload);
                for (key, value) in headers {
                    req = req.header(key.as_str(), value.as_str());
                }

                let response = req
                    .send()
                    .await
                    .map_err(|e| format!("Webhook POST to {} failed: {}", url, e))?;

                if !response.status().is_success() {
                    return Err(format!(
                        "Webhook POST to {} returned non-2xx status: {}",
                        url,
                        response.status()
                    ));
                }

                Ok(())
            }
            ChannelType::Slack {
                webhook_url,
                channel,
            } => {
                let client = reqwest::Client::builder()
                    .timeout(std::time::Duration::from_secs(10))
                    .build()
                    .map_err(|e| format!("Failed to build HTTP client: {}", e))?;

                let payload = serde_json::json!({
                    "channel": channel,
                    "text": format!("*{}*\n{}", notification.title, notification.message),
                });

                let response = client
                    .post(webhook_url)
                    .json(&payload)
                    .send()
                    .await
                    .map_err(|e| format!("Slack POST to {} failed: {}", webhook_url, e))?;

                if !response.status().is_success() {
                    return Err(format!(
                        "Slack POST to {} returned non-2xx status: {}",
                        webhook_url,
                        response.status()
                    ));
                }

                Ok(())
            }
            ChannelType::PagerDuty { service_key } => {
                // Logs only when no external PagerDuty credentials/transport are configured.
                let _ = service_key;
                tracing::info!(
                    "PagerDuty transport not configured; would trigger PagerDuty: {}",
                    notification.title
                );
                Ok(())
            }
            ChannelType::InApp { user_id } => {
                let mut inbox = self.in_app_inbox.write().await;
                inbox
                    .entry(user_id.clone())
                    .or_default()
                    .push(notification.clone());
                Ok(())
            }
        }
    }

    /// Check alert rules against metrics
    pub async fn check_rules(&self, metrics: &HashMap<String, f64>) {
        let rules = self.rules.read().await;
        let now = chrono::Utc::now().timestamp();

        for (id, rule) in rules.iter() {
            if !rule.enabled {
                continue;
            }

            // Check cooldown
            if let Some(last) = rule.last_triggered {
                if now - last < rule.cooldown_seconds as i64 {
                    continue;
                }
            }

            let triggered = match &rule.condition {
                AlertCondition::MetricAbove { metric, threshold } => {
                    metrics.get(metric).map(|v| v > threshold).unwrap_or(false)
                }
                AlertCondition::MetricBelow { metric, threshold } => {
                    metrics.get(metric).map(|v| v < threshold).unwrap_or(false)
                }
                _ => false,
            };

            if triggered {
                let notification = Notification {
                    id: uuid::Uuid::new_v4().to_string(),
                    title: format!("Alert: {}", rule.name),
                    message: format!("Rule {} triggered", rule.name),
                    priority: rule.priority,
                    source: "alert_manager".to_string(),
                    timestamp: now,
                    metadata: HashMap::new(),
                };

                let _ = self.send_to_channels(notification, &rule.channels).await;
            }
        }
    }

    /// Get notification history
    pub async fn get_history(&self, limit: usize) -> Vec<Notification> {
        let history = self.history.read().await;
        history.iter().rev().take(limit).cloned().collect()
    }

    /// Get in-app notifications delivered to a user
    pub async fn get_in_app_notifications(&self, user_id: &str) -> Vec<Notification> {
        let inbox = self.in_app_inbox.read().await;
        inbox.get(user_id).cloned().unwrap_or_default()
    }

    /// List alert rules
    pub async fn list_rules(&self) -> Vec<AlertRule> {
        let rules = self.rules.read().await;
        rules.values().cloned().collect()
    }
}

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

    fn sample_notification() -> Notification {
        let mut metadata = HashMap::new();
        metadata.insert("env".to_string(), "test".to_string());
        Notification {
            id: "notif-1".to_string(),
            title: "CPU High".to_string(),
            message: "CPU usage exceeded 90%".to_string(),
            priority: Priority::High,
            source: "monitor".to_string(),
            timestamp: 1700000000,
            metadata,
        }
    }

    #[tokio::test]
    async fn test_in_app_notification_delivery() {
        let (manager, _rx) = NotificationManager::new();
        manager
            .register_channel(
                "inapp-alice",
                ChannelType::InApp {
                    user_id: "alice".to_string(),
                },
            )
            .await;

        let notification = sample_notification();
        manager
            .send_to_channels(notification.clone(), &["inapp-alice".to_string()])
            .await
            .expect("in-app delivery should succeed");

        let alice_inbox = manager.get_in_app_notifications("alice").await;
        assert_eq!(alice_inbox.len(), 1);
        assert_eq!(alice_inbox[0].id, notification.id);
        assert_eq!(alice_inbox[0].title, notification.title);
        assert_eq!(alice_inbox[0].message, notification.message);
        assert_eq!(alice_inbox[0].priority, notification.priority);

        assert!(manager.get_in_app_notifications("bob").await.is_empty());
    }

    #[tokio::test]
    async fn test_webhook_delivery_to_local_tcp_listener() {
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
        headers.insert("x-custom-token".to_string(), "secret-123".to_string());

        let (manager, _rx) = NotificationManager::new();
        manager
            .register_channel(
                "hook-1",
                ChannelType::Webhook {
                    url: format!("http://{}/hook", addr),
                    headers,
                },
            )
            .await;

        let notification = sample_notification();
        manager
            .send_to_channels(notification.clone(), &["hook-1".to_string()])
            .await
            .expect("webhook delivery should succeed");

        let captured = server.await.expect("server task join");
        let (raw_head, raw_body) = captured.split_once("\r\n\r\n").expect("HTTP separator");
        assert!(
            raw_head.starts_with("POST /hook HTTP/1.1\r\n"),
            "unexpected request line: {}",
            raw_head
        );
        assert!(
            raw_head
                .to_ascii_lowercase()
                .contains("x-custom-token: secret-123"),
            "missing custom header in: {}",
            raw_head
        );

        let body: serde_json::Value = serde_json::from_str(raw_body).expect("valid JSON body");
        assert_eq!(body["id"], notification.id);
        assert_eq!(body["title"], notification.title);
        assert_eq!(body["message"], notification.message);
        assert_eq!(body["severity"], "High");
        assert_eq!(body["source"], notification.source);
        assert_eq!(body["timestamp"], notification.timestamp);
        assert_eq!(body["metadata"]["env"], "test");
    }
}
