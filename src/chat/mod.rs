use crate::nlp::NLPEngine;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const DEFAULT_SUMMARY_MAX_SENTENCES: usize = 3;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum UserStatus {
    Online,
    Away,
    Offline,
    Busy,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UserPresence {
    pub user_id: String,
    pub status: UserStatus,
    pub last_seen_ts: u64,
}

pub struct PresenceStore {
    presence: Arc<DashMap<String, UserPresence>>,
    ttl_seconds: u64,
}

impl PresenceStore {
    pub fn new(ttl_seconds: u64) -> Self {
        Self {
            presence: Arc::new(DashMap::new()),
            ttl_seconds,
        }
    }

    pub fn update_status(&self, user_id: &str, status: UserStatus) {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        self.presence.insert(
            user_id.to_string(),
            UserPresence {
                user_id: user_id.to_string(),
                status,
                last_seen_ts: ts,
            },
        );
    }

    pub fn get_status(&self, user_id: &str) -> Option<UserPresence> {
        let presence = self.presence.get(user_id).map(|p| p.clone());
        if let Some(p) = presence {
            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            if ts - p.last_seen_ts > self.ttl_seconds {
                // Expired
                self.presence.remove(user_id);
                return None;
            }
            return Some(p);
        }
        None
    }

    // Stub for pub/sub message (Phase 13 feature)
    pub async fn publish_message(&self, _channel: &str, _message: &str) {
        // Integrate with Redis or internal channel
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChatMessage {
    pub id: String,
    pub role: String,
    pub content: String,
    pub timestamp: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConversationState {
    pub conversation_id: String,
    pub summary: Option<String>,
    pub messages: Vec<ChatMessage>,
    pub total_messages_seen: usize,
}

pub struct ConversationMemory {
    conversations: Arc<DashMap<String, ConversationState>>,
    max_messages: usize,
    summarize_keep_recent: usize,
    nlp: NLPEngine,
}

impl ConversationMemory {
    pub fn new(max_messages: usize, summarize_keep_recent: usize) -> Self {
        Self {
            conversations: Arc::new(DashMap::new()),
            max_messages,
            summarize_keep_recent: summarize_keep_recent.min(max_messages),
            nlp: NLPEngine::new(),
        }
    }

    pub async fn append(&self, conversation_id: &str, role: &str, content: &str) -> ChatMessage {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let message = ChatMessage {
            id: Uuid::new_v4().to_string(),
            role: role.to_string(),
            content: content.to_string(),
            timestamp,
        };

        let mut state = self
            .conversations
            .entry(conversation_id.to_string())
            .or_insert_with(|| ConversationState {
                conversation_id: conversation_id.to_string(),
                summary: None,
                messages: Vec::new(),
                total_messages_seen: 0,
            });

        state.messages.push(message.clone());
        state.total_messages_seen += 1;

        if state.messages.len() > self.max_messages {
            compact_state(
                &self.nlp,
                state.value_mut(),
                self.summarize_keep_recent,
                DEFAULT_SUMMARY_MAX_SENTENCES,
            );
        }

        message
    }

    pub async fn get_context(&self, conversation_id: &str) -> Option<ConversationState> {
        self.conversations
            .get(conversation_id)
            .map(|entry| entry.value().clone())
    }

    pub async fn summarize_older_messages(
        &self,
        conversation_id: &str,
        max_sentences: usize,
    ) -> Option<String> {
        let mut state = self.conversations.get_mut(conversation_id)?;
        compact_state(
            &self.nlp,
            state.value_mut(),
            self.summarize_keep_recent,
            max_sentences,
        )
    }

    pub async fn clear(&self, conversation_id: &str) {
        self.conversations.remove(conversation_id);
    }
}

fn push_sentence(buf: &mut String, segment: &str) {
    let trimmed = segment.trim();
    if trimmed.is_empty() {
        return;
    }
    if !buf.is_empty() {
        buf.push(' ');
    }
    buf.push_str(trimmed);
    if !matches!(
        trimmed.chars().last(),
        Some('.' | '!' | '?' | '。' | '！' | '？')
    ) {
        buf.push('.');
    }
}

fn compact_state(
    nlp: &NLPEngine,
    state: &mut ConversationState,
    keep_recent: usize,
    max_sentences: usize,
) -> Option<String> {
    if max_sentences == 0 {
        return None;
    }

    let keep = keep_recent.min(state.messages.len());
    let split_at = state.messages.len() - keep;
    if split_at == 0 {
        return state
            .summary
            .as_deref()
            .map(|existing| nlp.summarize(existing, max_sentences))
            .filter(|s| !s.is_empty());
    }

    let older: Vec<ChatMessage> = state.messages.drain(..split_at).collect();
    let mut combined = String::new();
    if let Some(existing) = state.summary.as_deref() {
        push_sentence(&mut combined, existing);
    }
    for msg in &older {
        let content = msg.content.trim();
        if content.is_empty() {
            continue;
        }
        let role = msg.role.trim();
        if role.is_empty() {
            push_sentence(&mut combined, content);
        } else {
            push_sentence(&mut combined, &format!("{role}: {content}"));
        }
    }

    let summary = nlp.summarize(&combined, max_sentences);
    if summary.is_empty() {
        state.summary.clone()
    } else {
        state.summary = Some(summary.clone());
        Some(summary)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_conversation_memory_buffers_before_limit() {
        let memory = ConversationMemory::new(4, 2);
        assert!(memory.get_context("missing").await.is_none());

        let m1 = memory.append("conv-1", "user", "Hello database").await;
        let m2 = memory
            .append("conv-1", "assistant", "Hello, how can I help?")
            .await;
        let m3 = memory.append("conv-1", "user", "Show recent orders").await;

        assert!(!m1.id.is_empty());
        assert!(m1.timestamp > 0);

        let ctx = memory.get_context("conv-1").await.unwrap();
        assert_eq!(ctx.conversation_id, "conv-1");
        assert!(ctx.summary.is_none());
        assert_eq!(ctx.total_messages_seen, 3);
        assert_eq!(ctx.messages, vec![m1, m2, m3]);
    }

    #[tokio::test]
    async fn test_conversation_memory_compacts_and_preserves_recent() {
        let memory = ConversationMemory::new(4, 2);

        memory
            .append(
                "conv-2",
                "user",
                "Database indexing improves query latency significantly",
            )
            .await;
        memory
            .append(
                "conv-2",
                "assistant",
                "We should add database indexing on the orders table for query speed",
            )
            .await;
        memory
            .append(
                "conv-2",
                "user",
                "Careful indexing keeps database query execution predictable",
            )
            .await;
        let m4 = memory
            .append("conv-2", "assistant", "Preparing migration plan now")
            .await;

        // Exactly at max_messages: still no compaction.
        let before = memory.get_context("conv-2").await.unwrap();
        assert!(before.summary.is_none());
        assert_eq!(before.messages.len(), 4);
        assert_eq!(before.total_messages_seen, 4);

        // Exceeds max_messages: older 3 messages compacted, last 2 preserved verbatim.
        let m5 = memory
            .append("conv-2", "user", "Check replica lag next")
            .await;
        let after = memory.get_context("conv-2").await.unwrap();
        assert_eq!(after.total_messages_seen, 5);
        assert_eq!(after.messages, vec![m4, m5]);

        let summary = after.summary.expect("expected summary after compaction");
        assert!(!summary.is_empty());
        assert!(summary.to_lowercase().contains("indexing"));
        assert!(!summary.contains("Check replica lag next"));

        // Trigger a second compaction cycle.
        memory
            .append("conv-2", "assistant", "Replica lag is under 5ms")
            .await;
        let m7 = memory
            .append("conv-2", "user", "Run vacuum analyze tonight")
            .await;
        let m8 = memory
            .append("conv-2", "assistant", "Scheduled maintenance window")
            .await;
        let second = memory.get_context("conv-2").await.unwrap();
        assert_eq!(second.total_messages_seen, 8);
        assert_eq!(second.messages, vec![m7, m8]);
        assert!(second
            .summary
            .as_deref()
            .is_some_and(|s| !s.is_empty()));
    }

    #[tokio::test]
    async fn test_conversation_memory_summarize_older_messages() {
        let memory = ConversationMemory::new(10, 2);
        assert!(memory.summarize_older_messages("missing", 2).await.is_none());

        memory
            .append("conv-3", "user", "Schema drift broke the ETL pipeline")
            .await;
        memory
            .append(
                "conv-3",
                "assistant",
                "The ETL pipeline failed because of schema drift in orders",
            )
            .await;
        let m3 = memory
            .append("conv-3", "user", "Rollback migration immediately")
            .await;
        let m4 = memory
            .append("conv-3", "assistant", "Rollback completed cleanly")
            .await;

        assert!(memory.summarize_older_messages("conv-3", 0).await.is_none());
        assert_eq!(memory.get_context("conv-3").await.unwrap().messages.len(), 4);

        let summary = memory
            .summarize_older_messages("conv-3", 2)
            .await
            .expect("expected manual summary");
        assert!(summary.to_lowercase().contains("etl pipeline"));

        let ctx = memory.get_context("conv-3").await.unwrap();
        assert_eq!(ctx.summary, Some(summary));
        assert_eq!(ctx.messages, vec![m3, m4]);
        assert_eq!(ctx.total_messages_seen, 4);
    }

    #[tokio::test]
    async fn test_conversation_memory_clear() {
        let memory = ConversationMemory::new(4, 2);
        memory.append("conv-a", "user", "First conversation").await;
        memory.append("conv-b", "user", "Second conversation").await;

        memory.clear("conv-a").await;
        assert!(memory.get_context("conv-a").await.is_none());
        assert!(memory.get_context("conv-b").await.is_some());
    }

    #[tokio::test]
    async fn test_conversation_memory_clamps_keep_recent() {
        let memory = ConversationMemory::new(3, 10);
        memory.append("conv-clamp", "user", "Message one").await;
        let m2 = memory.append("conv-clamp", "user", "Message two").await;
        let m3 = memory.append("conv-clamp", "user", "Message three").await;
        let m4 = memory.append("conv-clamp", "user", "Message four").await;

        let ctx = memory.get_context("conv-clamp").await.unwrap();
        assert_eq!(ctx.total_messages_seen, 4);
        assert_eq!(ctx.messages, vec![m2, m3, m4]);
        assert!(ctx.summary.as_deref().is_some_and(|s| s.contains("Message one")));
    }
}
