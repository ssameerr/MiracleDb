//! NLP Module - Text processing and semantic search

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// NLP processing result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NLPResult {
    pub tokens: Vec<String>,
    pub entities: Vec<Entity>,
    pub sentiment: Option<Sentiment>,
    pub language: Option<String>,
}

/// Named entity
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Entity {
    pub text: String,
    pub entity_type: EntityType,
    pub start: usize,
    pub end: usize,
    pub confidence: f32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum EntityType {
    Person,
    Organization,
    Location,
    Date,
    Money,
    Email,
    Phone,
    Custom(String),
}

/// Sentiment analysis result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Sentiment {
    pub score: f32, // -1.0 to 1.0
    pub label: SentimentLabel,
    pub confidence: f32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum SentimentLabel {
    Positive,
    Negative,
    Neutral,
}

/// Text chunk for RAG
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TextChunk {
    pub id: String,
    pub text: String,
    pub embedding: Vec<f32>,
    pub metadata: HashMap<String, String>,
}

/// NLP Engine
pub struct NLPEngine {
    stop_words: Vec<String>,
}

impl NLPEngine {
    pub fn new() -> Self {
        let stop_words = vec![
            "the", "a", "an", "is", "are", "was", "were", "be", "been", "being", "have", "has",
            "had", "do", "does", "did", "will", "would", "could", "should", "may", "might", "must",
            "shall", "can", "need", "dare", "ought", "used", "to", "of", "in", "for", "on", "with",
            "at", "by", "from", "as", "into", "through", "during", "before", "after", "above",
            "below",
        ]
        .into_iter()
        .map(String::from)
        .collect();

        Self { stop_words }
    }

    /// Tokenize text
    pub fn tokenize(&self, text: &str) -> Vec<String> {
        text.to_lowercase()
            .split(|c: char| !c.is_alphanumeric())
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect()
    }

    /// Remove stop words
    pub fn remove_stop_words(&self, tokens: &[String]) -> Vec<String> {
        tokens
            .iter()
            .filter(|t| !self.stop_words.contains(t))
            .cloned()
            .collect()
    }

    /// Stem words (simplified Porter stemmer)
    pub fn stem(&self, word: &str) -> String {
        let mut result = word.to_string();

        // Simple suffix removal
        for suffix in &["ing", "ed", "ly", "tion", "ness", "ment", "er", "est"] {
            if result.ends_with(suffix) && result.len() > suffix.len() + 2 {
                result = result[..result.len() - suffix.len()].to_string();
                break;
            }
        }

        result
    }

    /// Extract named entities (rule-based)
    pub fn extract_entities(&self, text: &str) -> Vec<Entity> {
        let mut entities = Vec::new();

        // Email detection
        let email_re =
            regex::Regex::new(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}").unwrap();
        for mat in email_re.find_iter(text) {
            entities.push(Entity {
                text: mat.as_str().to_string(),
                entity_type: EntityType::Email,
                start: mat.start(),
                end: mat.end(),
                confidence: 0.95,
            });
        }

        // Phone detection
        let phone_re =
            regex::Regex::new(r"\+?1?[-.\s]?\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}").unwrap();
        for mat in phone_re.find_iter(text) {
            entities.push(Entity {
                text: mat.as_str().to_string(),
                entity_type: EntityType::Phone,
                start: mat.start(),
                end: mat.end(),
                confidence: 0.90,
            });
        }

        // Money detection
        let money_re = regex::Regex::new(r"\$[\d,]+\.?\d*").unwrap();
        for mat in money_re.find_iter(text) {
            entities.push(Entity {
                text: mat.as_str().to_string(),
                entity_type: EntityType::Money,
                start: mat.start(),
                end: mat.end(),
                confidence: 0.95,
            });
        }

        entities
    }

    /// Analyze sentiment (lexicon-based)
    pub fn analyze_sentiment(&self, text: &str) -> Sentiment {
        let positive_words = vec![
            "good",
            "great",
            "excellent",
            "amazing",
            "wonderful",
            "fantastic",
            "love",
            "happy",
            "joy",
            "best",
        ];
        let negative_words = vec![
            "bad",
            "terrible",
            "awful",
            "horrible",
            "hate",
            "sad",
            "angry",
            "worst",
            "poor",
            "disappointing",
        ];

        let tokens = self.tokenize(text);
        let mut score = 0.0f32;

        for token in &tokens {
            if positive_words.contains(&token.as_str()) {
                score += 1.0;
            } else if negative_words.contains(&token.as_str()) {
                score -= 1.0;
            }
        }

        // Normalize score
        let normalized = (score / (tokens.len() as f32 + 1.0)).clamp(-1.0, 1.0);

        let label = if normalized > 0.1 {
            SentimentLabel::Positive
        } else if normalized < -0.1 {
            SentimentLabel::Negative
        } else {
            SentimentLabel::Neutral
        };

        Sentiment {
            score: normalized,
            label,
            confidence: 0.7,
        }
    }

    /// Detect language using Unicode script inspection and Latin stopword scoring.
    pub fn detect_language(&self, text: &str) -> String {
        let mut cyrillic = 0usize;
        let mut cjk = 0usize;
        let mut kana = 0usize;
        let mut arabic = 0usize;
        let mut hangul = 0usize;
        let mut devanagari = 0usize;
        let mut latin = 0usize;

        for ch in text.chars() {
            let cp = ch as u32;
            match cp {
                0x0400..=0x052F => cyrillic += 1,
                0x3040..=0x30FF | 0x31F0..=0x31FF => kana += 1,
                0x4E00..=0x9FFF | 0x3400..=0x4DBF => cjk += 1,
                0x0600..=0x06FF | 0x0750..=0x077F | 0x08A0..=0x08FF => arabic += 1,
                0xAC00..=0xD7AF | 0x1100..=0x11FF | 0x3130..=0x318F => hangul += 1,
                0x0900..=0x097F => devanagari += 1,
                _ if ch.is_alphabetic() => latin += 1,
                _ => {}
            }
        }

        let ja_score = if kana > 0 { kana + cjk } else { 0 };
        let zh_score = if kana == 0 { cjk } else { 0 };

        let script_scores = [
            ("ja", ja_score),
            ("zh", zh_score),
            ("ru", cyrillic),
            ("ar", arabic),
            ("ko", hangul),
            ("hi", devanagari),
        ];

        if let Some(&(lang, count)) = script_scores.iter().max_by_key(|&&(_, c)| c) {
            if count > 0 && count >= latin {
                return lang.to_string();
            }
        }

        let tokens = self.tokenize(text);
        let stopword_sets: [(&str, &[&str]); 6] = [
            (
                "en",
                &[
                    "the", "and", "is", "are", "was", "were", "have", "has", "that", "this",
                    "with", "for", "from", "not", "but", "you", "they", "will", "would", "can",
                    "of", "to", "in", "on", "it", "be", "at",
                ],
            ),
            (
                "es",
                &[
                    "el", "la", "los", "las", "un", "una", "es", "son", "fue", "que", "y", "en",
                    "por", "para", "con", "del", "al", "como", "pero", "más", "sus", "esta",
                    "este", "no", "se", "su", "de",
                ],
            ),
            (
                "fr",
                &[
                    "le", "la", "les", "un", "une", "des", "est", "sont", "dans", "pour", "avec",
                    "sur", "pas", "plus", "que", "qui", "mais", "vous", "nous", "il", "elle",
                    "ils", "ce", "cette", "et", "du", "au", "aux", "par",
                ],
            ),
            (
                "de",
                &[
                    "der", "die", "das", "ein", "eine", "und", "ist", "sind", "war", "nicht",
                    "mit", "für", "von", "auf", "den", "dem", "des", "zu", "im", "am", "wie",
                    "aber", "auch", "nach", "über", "wir", "sie", "ich", "es",
                ],
            ),
            (
                "pt",
                &[
                    "o", "os", "as", "um", "uma", "é", "são", "foi", "não", "que", "em", "para",
                    "com", "por", "dos", "das", "do", "da", "no", "na", "como", "mas", "mais",
                    "seu", "sua", "isso", "este", "esta", "e", "de",
                ],
            ),
            (
                "it",
                &[
                    "il", "lo", "la", "gli", "le", "un", "uno", "una", "è", "sono", "che", "di",
                    "del", "della", "dei", "delle", "in", "con", "per", "non", "ma", "più",
                    "come", "anche", "questo", "questa", "suo", "sua", "si", "e", "da", "al",
                    "alla",
                ],
            ),
        ];

        let mut best_lang = "en";
        let mut best_score = 0usize;
        for (lang, words) in stopword_sets {
            let score = tokens.iter().filter(|t| words.contains(&t.as_str())).count();
            if score > best_score {
                best_score = score;
                best_lang = lang;
            }
        }

        best_lang.to_string()
    }

    /// Extractive text summarization using term-frequency scoring over non-stopwords.
    /// Returns up to `max_sentences` highest-scoring sentences in their original order.
    pub fn summarize(&self, text: &str, max_sentences: usize) -> String {
        if max_sentences == 0 || text.trim().is_empty() {
            return String::new();
        }

        let mut sentences: Vec<String> = Vec::new();
        let mut current = String::new();
        for ch in text.chars() {
            current.push(ch);
            if matches!(ch, '.' | '!' | '?' | '。' | '！' | '？') {
                let trimmed = current.trim();
                if !trimmed.is_empty() {
                    sentences.push(trimmed.to_string());
                }
                current.clear();
            }
        }
        let tail = current.trim();
        if !tail.is_empty() {
            sentences.push(tail.to_string());
        }

        if sentences.len() <= max_sentences {
            return sentences.join(" ");
        }

        let mut tf: HashMap<String, usize> = HashMap::new();
        let sentence_tokens: Vec<Vec<String>> = sentences
            .iter()
            .map(|s| {
                let tokens = self.remove_stop_words(&self.tokenize(s));
                for token in &tokens {
                    *tf.entry(token.clone()).or_insert(0) += 1;
                }
                tokens
            })
            .collect();

        if tf.is_empty() {
            return sentences[..max_sentences].join(" ");
        }

        let mut scored: Vec<(usize, f32)> = sentence_tokens
            .iter()
            .enumerate()
            .map(|(idx, tokens)| {
                if tokens.is_empty() {
                    (idx, 0.0)
                } else {
                    let total: usize = tokens.iter().map(|t| *tf.get(t).unwrap_or(&0)).sum();
                    (idx, total as f32 / tokens.len() as f32)
                }
            })
            .collect();

        scored.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let mut selected_indices: Vec<usize> = scored
            .into_iter()
            .take(max_sentences)
            .map(|(idx, _)| idx)
            .collect();
        selected_indices.sort_unstable();

        selected_indices
            .into_iter()
            .map(|idx| sentences[idx].as_str())
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Chunk text for RAG (Retrieval Augmented Generation)
    pub fn chunk_text(&self, text: &str, chunk_size: usize, overlap: usize) -> Vec<String> {
        if chunk_size == 0 {
            return Vec::new();
        }
        let step = chunk_size.saturating_sub(overlap).max(1);
        let words: Vec<&str> = text.split_whitespace().collect();
        let mut chunks = Vec::new();
        let mut i = 0;

        while i < words.len() {
            let end = (i + chunk_size).min(words.len());
            let chunk = words[i..end].join(" ");
            chunks.push(chunk);
            if end == words.len() {
                break;
            }
            i += step;
        }

        chunks
    }

    /// Calculate TF-IDF scores
    pub fn tfidf(&self, documents: &[Vec<String>]) -> Vec<HashMap<String, f32>> {
        let n_docs = documents.len() as f32;

        // Calculate document frequency for each term
        let mut df: HashMap<String, u32> = HashMap::new();
        for doc in documents {
            let unique: std::collections::HashSet<_> = doc.iter().collect();
            for term in unique {
                *df.entry(term.clone()).or_insert(0) += 1;
            }
        }

        // Calculate TF-IDF for each document
        documents
            .iter()
            .map(|doc| {
                let mut tfidf_scores = HashMap::new();
                let doc_len = doc.len() as f32;

                // Count term frequency
                let mut tf: HashMap<String, u32> = HashMap::new();
                for term in doc {
                    *tf.entry(term.clone()).or_insert(0) += 1;
                }

                for (term, count) in tf {
                    let tf_score = count as f32 / doc_len;
                    let idf_score = (n_docs / *df.get(&term).unwrap_or(&1) as f32).ln() + 1.0;
                    tfidf_scores.insert(term, tf_score * idf_score);
                }

                tfidf_scores
            })
            .collect()
    }

    /// Full NLP processing
    pub fn process(&self, text: &str) -> NLPResult {
        let tokens = self.tokenize(text);
        let entities = self.extract_entities(text);
        let sentiment = Some(self.analyze_sentiment(text));

        let language = Some(self.detect_language(text));

        NLPResult {
            tokens,
            entities,
            sentiment,
            language,
        }
    }
}

impl Default for NLPEngine {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tokenize() {
        let engine = NLPEngine::new();
        let tokens = engine.tokenize("Hello, World! How are you?");
        assert_eq!(tokens, vec!["hello", "world", "how", "are", "you"]);
    }

    #[test]
    fn test_sentiment() {
        let engine = NLPEngine::new();
        let sentiment = engine.analyze_sentiment("This is great and amazing!");
        assert!(matches!(sentiment.label, SentimentLabel::Positive));
    }

    #[test]
    fn test_entities() {
        let engine = NLPEngine::new();
        let entities = engine.extract_entities("Contact us at test@example.com or $500");
        assert!(entities
            .iter()
            .any(|e| matches!(e.entity_type, EntityType::Email)));
        assert!(entities
            .iter()
            .any(|e| matches!(e.entity_type, EntityType::Money)));
    }

    #[test]
    fn test_text_to_sql_users() {
        let sql = TextToSql::translate("show all users");
        assert_eq!(sql, "SELECT * FROM users");
    }

    #[test]
    fn test_text_to_sql_count_products() {
        let sql = TextToSql::translate("count all products");
        assert_eq!(sql, "SELECT COUNT(*) FROM products");
    }

    #[test]
    fn test_analyze_sentiment_negative() {
        let engine = NLPEngine::new();
        let sentiment =
            engine.analyze_sentiment("This is terrible and awful, the worst experience!");
        assert!(matches!(sentiment.label, SentimentLabel::Negative));
    }

    #[test]
    fn test_detect_language_from_process() {
        let engine = NLPEngine::new();
        let result = engine.process("Hello world");
        assert_eq!(result.language, Some("en".to_string()));
    }

    #[test]
    fn test_detect_language_scripts_and_stopwords() {
        let engine = NLPEngine::new();

        // Unicode scripts
        assert_eq!(engine.detect_language("Привет мир"), "ru");
        assert_eq!(engine.detect_language("你好世界"), "zh");
        assert_eq!(engine.detect_language("日本語のテストです"), "ja");
        assert_eq!(engine.detect_language("مرحبا بالعالم"), "ar");
        assert_eq!(engine.detect_language("안녕하세요 세계"), "ko");
        assert_eq!(engine.detect_language("नमस्ते दुनिया"), "hi");

        // Latin stopwords
        assert_eq!(
            engine.detect_language("The quick brown fox is jumping over the lazy dog"),
            "en"
        );
        assert_eq!(
            engine.detect_language("El sistema es rápido y seguro para los usuarios del banco"),
            "es"
        );
        assert_eq!(
            engine.detect_language("Le moteur est dans les fichiers avec pour nous une bonne vue"),
            "fr"
        );
        assert_eq!(
            engine.detect_language("Der Motor ist nicht mit dem Auto und die Straße war lang"),
            "de"
        );
        assert_eq!(
            engine.detect_language("O sistema não é bom para os dados do usuário e da equipe"),
            "pt"
        );
        assert_eq!(
            engine.detect_language("Il motore non è con gli utenti che sono della città"),
            "it"
        );

        // chunk_text guard against chunk_size <= overlap
        let chunks = engine.chunk_text("one two three four", 2, 2);
        assert_eq!(chunks, vec!["one two", "two three", "three four"]);
        let chunks_over = engine.chunk_text("one two three", 2, 5);
        assert_eq!(chunks_over, vec!["one two", "two three"]);
        assert!(engine.chunk_text("one two", 0, 0).is_empty());
    }

    #[test]
    fn test_extractive_summarize_picks_key_sentences() {
        let engine = NLPEngine::new();
        let text = "Database indexing accelerates query performance significantly. \
                    Bananas grow on tropical plants in warm regions. \
                    Careful indexing keeps query execution fast under heavy database load. \
                    Query performance relies directly on reliable database indexing.";

        let summary = engine.summarize(text, 2);
        assert!(summary.contains("Database indexing"));
        assert!(!summary.contains("Bananas"));
        // Verify original sentence order is preserved
        let pos_first = summary.find("Database indexing").unwrap();
        let pos_later = summary
            .find("Careful indexing")
            .or_else(|| summary.find("Query performance relies"))
            .unwrap();
        assert!(pos_first < pos_later);
        assert_eq!(engine.summarize(text, 0), "");
        assert_eq!(engine.summarize("Single sentence.", 3), "Single sentence.");
    }
}

/// Text-to-SQL Converter (Simulated LLM)
pub struct TextToSql {
    // In production, would hold LLM client (Candle, OpenAI)
}

impl TextToSql {
    pub fn translate(natural_query: &str) -> String {
        // Stub: Simple heuristic
        let lower = natural_query.to_lowercase();
        if lower.contains("show") && lower.contains("users") {
            "SELECT * FROM users".to_string()
        } else if lower.contains("count") && lower.contains("products") {
            "SELECT COUNT(*) FROM products".to_string()
        } else {
            // Default fallback or LLM call
            format!("-- Could not translate: {}", natural_query)
        }
    }
}

/// Semantic Search (Vector Embedding Stub)
pub struct SemanticSearch;

impl SemanticSearch {
    pub fn embed(text: &str) -> Vec<f32> {
        // In production: Use BERT/All-MiniLM via `candle-transformers`
        // Stub: Random 384-d vector based on hash
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        text.hash(&mut hasher);
        let seed = hasher.finish();

        (0..384)
            .map(|i| (seed.wrapping_add(i) % 100) as f32 / 100.0)
            .collect()
    }
}
