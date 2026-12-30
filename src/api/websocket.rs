//! WebSocket API - Change Data Capture streams

use crate::engine::MiracleEngine;
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Extension,
    },
    response::IntoResponse,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::broadcast;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CdcEvent {
    pub table: String,
    pub operation: String, // INSERT, UPDATE, DELETE
    pub timestamp: i64,
    pub data: serde_json::Value,
}

pub async fn handler(
    ws: WebSocketUpgrade,
    Extension(engine): Extension<Arc<MiracleEngine>>,
    Extension(nucleus): Extension<Arc<crate::nucleus::NucleusSystem>>,
) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_socket(socket, engine, nucleus))
}

async fn handle_socket(
    mut socket: WebSocket,
    engine: Arc<MiracleEngine>,
    nucleus: Arc<crate::nucleus::NucleusSystem>,
) {
    let mut mutation_rx = engine.subscribe_mutations();
    let mut nucleus_rx = nucleus.subscribe();
    let mut subscriptions: Vec<WsSubscription> = Vec::new();

    // Send welcome message
    let _ = socket
        .send(Message::Text(
            serde_json::json!({
                "type": "connected",
                "message": "Connected to MiracleDb CDC stream"
            })
            .to_string(),
        ))
        .await;

    // Multiplex incoming client messages with SQL mutation and Nucleus change streams.
    loop {
        tokio::select! {
            maybe_msg = socket.recv() => {
                match maybe_msg {
                    Some(Ok(Message::Text(text))) => {
                        if let Ok(cmd) = serde_json::from_str::<SubscribeCommand>(&text) {
                            let sub = WsSubscription {
                                table: cmd.table.clone(),
                                operations: cmd.operations.unwrap_or_default(),
                            };
                            if let Some(existing) =
                                subscriptions.iter_mut().find(|s| s.table == sub.table)
                            {
                                *existing = sub;
                            } else {
                                subscriptions.push(sub);
                            }
                            if socket
                                .send(Message::Text(
                                    serde_json::json!({
                                        "type": "subscribed",
                                        "table": cmd.table
                                    })
                                    .to_string(),
                                ))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        } else if text == "ping" {
                            if socket.send(Message::Text("pong".to_string())).await.is_err() {
                                break;
                            }
                        } else if serde_json::from_str::<serde_json::Value>(&text)
                            .ok()
                            .and_then(|v| {
                                v.get("type").and_then(|t| t.as_str()).map(|s| s == "ping")
                            })
                            .unwrap_or(false)
                        {
                            let pong = serde_json::to_string(&WsMessage::Pong)
                                .unwrap_or_else(|_| r#"{"type":"pong"}"#.to_string());
                            if socket.send(Message::Text(pong)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(_)) => {}
                }
            }
            res = mutation_rx.recv() => {
                match res {
                    Ok(table) => {
                        let interested = subscriptions.is_empty()
                            || subscriptions.iter().any(|s| s.matches_table(&table));
                        if interested {
                            let msg = WsMessage::Event(CdcEvent {
                                table,
                                operation: "MUTATION".to_string(),
                                timestamp: chrono::Utc::now().timestamp(),
                                data: serde_json::json!({ "source": "sql" }),
                            });
                            if let Ok(payload) = serde_json::to_string(&msg) {
                                if socket.send(Message::Text(payload)).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(
                            "WebSocket CDC mutation stream lagged by {} messages",
                            skipped
                        );
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            res = nucleus_rx.recv() => {
                match res {
                    Ok(change) => {
                        let interested = subscriptions.is_empty()
                            || subscriptions.iter().any(|s| {
                                s.matches_table("nucleus") || s.matches_table(&change.atom_id)
                            });
                        if interested {
                            let payload = serde_json::json!({
                                "type": "nucleus_change",
                                "event": change
                            })
                            .to_string();
                            if socket.send(Message::Text(payload)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(
                            "WebSocket nucleus change stream lagged by {} messages",
                            skipped
                        );
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

#[derive(Deserialize)]
struct SubscribeCommand {
    table: String,
    operations: Option<Vec<String>>,
}

/// A message sent over the WebSocket connection.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsMessage {
    /// Server → client: stream is connected.
    Connected { server_version: String },
    /// Server → client: a CDC event.
    Event(CdcEvent),
    /// Server → client: subscription confirmed.
    Subscribed { table: String },
    /// Client → server: ping.
    Ping,
    /// Server → client: pong.
    Pong,
}

/// A client subscription to CDC events for a specific table.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WsSubscription {
    pub table: String,
    /// Filter to specific operations; empty = all operations.
    pub operations: Vec<String>,
}

impl WsSubscription {
    pub fn new(table: &str) -> Self {
        Self {
            table: table.to_string(),
            operations: Vec::new(),
        }
    }

    pub fn with_operations(mut self, ops: Vec<&str>) -> Self {
        self.operations = ops.into_iter().map(String::from).collect();
        self
    }

    pub fn matches_operation(&self, op: &str) -> bool {
        self.operations.is_empty() || self.operations.iter().any(|o| o == op)
    }

    pub fn matches_table(&self, table: &str) -> bool {
        self.table == "*" || self.table == table
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ws_subscription_new() {
        let sub = WsSubscription::new("orders");
        assert_eq!(sub.table, "orders");
        assert!(sub.operations.is_empty());
    }

    #[test]
    fn test_ws_subscription_matches_all_when_empty() {
        let sub = WsSubscription::new("users");
        assert!(sub.matches_operation("INSERT"));
        assert!(sub.matches_operation("DELETE"));
    }

    #[test]
    fn test_ws_subscription_filters_operations() {
        let sub = WsSubscription::new("users").with_operations(vec!["INSERT"]);
        assert!(sub.matches_operation("INSERT"));
        assert!(!sub.matches_operation("DELETE"));
    }

    #[test]
    fn test_ws_subscription_matches_table() {
        let exact = WsSubscription::new("orders");
        assert!(exact.matches_table("orders"));
        assert!(!exact.matches_table("users"));

        let wildcard = WsSubscription::new("*");
        assert!(wildcard.matches_table("orders"));
        assert!(wildcard.matches_table("nucleus"));
        assert!(wildcard.matches_table("atom_1"));
    }

    #[test]
    fn test_cdc_event_serializes() {
        let event = CdcEvent {
            table: "products".to_string(),
            operation: "INSERT".to_string(),
            timestamp: 1700000000,
            data: serde_json::json!({"id": 1, "price": 9.99}),
        };
        let json = serde_json::to_string(&event).unwrap();
        assert!(json.contains("products"));
        assert!(json.contains("INSERT"));
    }

    #[test]
    fn test_ws_message_connected_serializes() {
        let msg = WsMessage::Connected {
            server_version: "1.0.0".to_string(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("connected"));
        assert!(json.contains("1.0.0"));
    }
}
