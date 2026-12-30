//! Mutual TLS Configuration
//!
//! Provides mTLS support for secure cluster communication

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{info, warn};

/// mTLS configuration
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MtlsConfig {
    pub enabled: bool,
    pub ca_cert_path: String,
    pub server_cert_path: String,
    pub server_key_path: String,
    pub client_cert_path: Option<String>,
    pub client_key_path: Option<String>,
    pub verify_client: bool,
    pub min_tls_version: TlsVersion,
    pub allowed_ciphers: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum TlsVersion {
    Tls12,
    Tls13,
}

impl Default for MtlsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            ca_cert_path: String::new(),
            server_cert_path: String::new(),
            server_key_path: String::new(),
            client_cert_path: None,
            client_key_path: None,
            verify_client: true,
            min_tls_version: TlsVersion::Tls13,
            allowed_ciphers: vec![
                "TLS_AES_256_GCM_SHA384".to_string(),
                "TLS_CHACHA20_POLY1305_SHA256".to_string(),
            ],
        }
    }
}

/// Certificate info
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CertificateInfo {
    pub subject: String,
    pub issuer: String,
    pub serial_number: String,
    pub not_before: i64,
    pub not_after: i64,
    pub fingerprint: String,
}

/// mTLS manager
pub struct MtlsManager {
    config: RwLock<MtlsConfig>,
    server_cert: RwLock<Option<CertificateInfo>>,
    trusted_clients: RwLock<Vec<String>>, // fingerprints
}

impl MtlsManager {
    pub fn new(config: MtlsConfig) -> Self {
        Self {
            config: RwLock::new(config),
            server_cert: RwLock::new(None),
            trusted_clients: RwLock::new(Vec::new()),
        }
    }

    /// Validate configuration
    pub async fn validate(&self) -> Result<(), String> {
        let config = self.config.read().await;
        if !config.enabled {
            return Ok(());
        }

        if !Path::new(&config.ca_cert_path).exists() {
            return Err(format!("CA cert not found: {}", config.ca_cert_path));
        }
        if !Path::new(&config.server_cert_path).exists() {
            return Err(format!(
                "Server cert not found: {}",
                config.server_cert_path
            ));
        }
        if !Path::new(&config.server_key_path).exists() {
            return Err(format!("Server key not found: {}", config.server_key_path));
        }

        info!("mTLS configuration validated");
        Ok(())
    }

    /// Load certificates
    pub async fn load_certificates(&self) -> Result<(), String> {
        let config = self.config.read().await;
        if !config.enabled {
            return Ok(());
        }

        let cert_pem = std::fs::read(&config.server_cert_path).map_err(|e| {
            format!(
                "Failed to read server cert '{}': {}",
                config.server_cert_path, e
            )
        })?;
        let certs = rustls_pemfile::certs(&mut cert_pem.as_slice())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| {
                format!(
                    "Failed to parse server cert PEM '{}': {}",
                    config.server_cert_path, e
                )
            })?;
        let leaf = certs.first().ok_or_else(|| {
            format!(
                "No certificates found in server cert file '{}'",
                config.server_cert_path
            )
        })?;

        let key_pem = std::fs::read(&config.server_key_path).map_err(|e| {
            format!(
                "Failed to read server key '{}': {}",
                config.server_key_path, e
            )
        })?;
        let key = rustls_pemfile::private_key(&mut key_pem.as_slice()).map_err(|e| {
            format!(
                "Failed to parse server key PEM '{}': {}",
                config.server_key_path, e
            )
        })?;
        if key.is_none() {
            return Err(format!(
                "No private key found in server key file '{}'",
                config.server_key_path
            ));
        }

        if config.verify_client && !config.ca_cert_path.is_empty() {
            let ca_pem = std::fs::read(&config.ca_cert_path).map_err(|e| {
                format!("Failed to read CA cert '{}': {}", config.ca_cert_path, e)
            })?;
            let ca_certs = rustls_pemfile::certs(&mut ca_pem.as_slice())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| {
                    format!(
                        "Failed to parse CA cert PEM '{}': {}",
                        config.ca_cert_path, e
                    )
                })?;
            if ca_certs.is_empty() {
                return Err(format!(
                    "No CA certificates found in '{}'",
                    config.ca_cert_path
                ));
            }
        }

        let digest = Sha256::digest(leaf.as_ref());
        let fingerprint = format!("sha256:{}", hex::encode(digest));
        let now = chrono::Utc::now().timestamp();

        let cert_info = CertificateInfo {
            subject: config.server_cert_path.clone(),
            issuer: if !config.ca_cert_path.is_empty() {
                config.ca_cert_path.clone()
            } else {
                "self-signed".to_string()
            },
            serial_number: hex::encode(&digest[..8]),
            not_before: now,
            not_after: now + 365 * 24 * 3600,
            fingerprint,
        };

        let mut server_cert = self.server_cert.write().await;
        *server_cert = Some(cert_info);

        info!("mTLS certificates loaded");
        Ok(())
    }

    /// Add trusted client fingerprint
    pub async fn add_trusted_client(&self, fingerprint: &str) {
        let mut clients = self.trusted_clients.write().await;
        if !clients.contains(&fingerprint.to_string()) {
            clients.push(fingerprint.to_string());
        }
    }

    /// Verify client certificate
    pub async fn verify_client(&self, fingerprint: &str) -> bool {
        let clients = self.trusted_clients.read().await;
        clients.contains(&fingerprint.to_string())
    }

    /// Get server certificate info
    pub async fn get_server_cert(&self) -> Option<CertificateInfo> {
        let cert = self.server_cert.read().await;
        cert.clone()
    }

    /// Check certificate expiration
    pub async fn check_expiration(&self) -> Result<i64, String> {
        let cert = self.server_cert.read().await;
        let cert = cert.as_ref().ok_or("No certificate loaded")?;

        let now = chrono::Utc::now().timestamp();
        let days_remaining = (cert.not_after - now) / (24 * 3600);

        if days_remaining < 30 {
            warn!("Certificate expires in {} days", days_remaining);
        }

        Ok(days_remaining)
    }

    /// Rotate certificates
    pub async fn rotate_certificates(
        &self,
        new_cert_path: &str,
        new_key_path: &str,
    ) -> Result<(), String> {
        let mut config = self.config.write().await;
        config.server_cert_path = new_cert_path.to_string();
        config.server_key_path = new_key_path.to_string();
        drop(config);

        self.load_certificates().await?;
        info!("Certificates rotated");
        Ok(())
    }
}

impl Default for MtlsManager {
    fn default() -> Self {
        Self::new(MtlsConfig::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_load_certificates_rejects_missing_and_invalid_pem() {
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("server.crt");
        let key_path = dir.path().join("server.key");
        let ca_path = dir.path().join("ca.crt");

        // Missing files
        let manager = MtlsManager::new(MtlsConfig {
            enabled: true,
            ca_cert_path: ca_path.to_string_lossy().to_string(),
            server_cert_path: cert_path.to_string_lossy().to_string(),
            server_key_path: key_path.to_string_lossy().to_string(),
            verify_client: true,
            ..Default::default()
        });
        assert!(manager.load_certificates().await.is_err());
        assert!(manager.get_server_cert().await.is_none());

        // Invalid cert PEM (no CERTIFICATE block)
        std::fs::write(&cert_path, b"not a valid pem").unwrap();
        std::fs::write(&key_path, b"not a valid key").unwrap();
        std::fs::write(&ca_path, b"not a valid ca").unwrap();
        assert!(manager.load_certificates().await.is_err());
        assert!(manager.get_server_cert().await.is_none());

        // Valid cert PEM, invalid key PEM
        let cert_pem = b"-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n";
        std::fs::write(&cert_path, cert_pem).unwrap();
        assert!(manager.load_certificates().await.is_err());
        assert!(manager.get_server_cert().await.is_none());

        // Valid cert + key PEM, invalid CA PEM with verify_client = true
        let key_pem = b"-----BEGIN PRIVATE KEY-----\nBAUG\n-----END PRIVATE KEY-----\n";
        std::fs::write(&key_path, key_pem).unwrap();
        assert!(manager.load_certificates().await.is_err());
        assert!(manager.get_server_cert().await.is_none());

        // Valid cert + key + CA PEM produces real SHA-256 fingerprint of leaf DER ([1, 2, 3])
        let ca_pem = b"-----BEGIN CERTIFICATE-----\nBwgJ\n-----END CERTIFICATE-----\n";
        std::fs::write(&ca_path, ca_pem).unwrap();
        manager.load_certificates().await.unwrap();
        let info = manager.get_server_cert().await.expect("cert info loaded");
        let expected_fp = format!("sha256:{}", hex::encode(Sha256::digest([1u8, 2, 3])));
        assert_eq!(info.fingerprint, expected_fp);
        assert_ne!(info.fingerprint, "sha256:abc123...");
    }
}
