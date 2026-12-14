//! Vault collection profile, tenant key material, and shared errors.
//!
//! Field-level encryption lives in [`crate::field_vault`]. This module only
//! defines the profile stored in metadata and the request-scoped key type.

use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine;
use zeroize::Zeroize;

use crate::error::{Error, Result};

/// Collection profile stored in the metadata database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CollectionProfile {
    #[default]
    Standard,
    /// Field-level vault: selected fields are encrypted in `_enc.fields`.
    Vault,
    /// Bucketed, columnar, compressed time-series storage.
    TimeSeries,
    /// General-purpose bucketed columnar storage.
    Columnar,
}

impl CollectionProfile {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "standard" | "" => Ok(Self::Standard),
            "vault" => Ok(Self::Vault),
            "timeseries" | "time-series" => Ok(Self::TimeSeries),
            "columnar" => Ok(Self::Columnar),
            other => Err(Error::Vault {
                code: "invalid_collection_profile",
                message: format!("unknown collection profile `{other}`"),
            }),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Vault => "vault",
            Self::TimeSeries => "timeseries",
            Self::Columnar => "columnar",
        }
    }

    pub fn is_field_vault(self) -> bool {
        matches!(self, Self::Vault)
    }

    pub fn is_timeseries(self) -> bool {
        matches!(self, Self::TimeSeries)
    }

    pub fn is_columnar(self) -> bool {
        matches!(self, Self::Columnar)
    }
}

/// Maximum accepted key id length.
pub const MAX_KEY_ID_LEN: usize = 128;
pub(crate) const KEY_LEN: usize = 32;

/// 32-byte tenant key. The bytes are zeroized on drop and are deliberately
/// not exposed through `Debug`.
#[derive(Clone)]
pub struct VaultKey {
    bytes: [u8; KEY_LEN],
}

impl VaultKey {
    /// Decodes a 32-byte key from standard or URL-safe base64.
    pub fn from_base64(raw: &str) -> Result<Self> {
        let raw = raw.trim();
        let mut decoded = [STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD]
            .iter()
            .find_map(|engine| engine.decode(raw).ok())
            .ok_or_else(|| invalid_key("key is not valid base64"))?;
        if decoded.len() != KEY_LEN {
            decoded.zeroize();
            return Err(invalid_key(format!(
                "key must decode to 32 bytes (got {})",
                decoded.len()
            )));
        }
        let mut bytes = [0u8; KEY_LEN];
        bytes.copy_from_slice(&decoded);
        decoded.zeroize();
        Ok(Self { bytes })
    }

    /// Builds a key from exactly 32 raw bytes.
    pub fn from_bytes(bytes: [u8; KEY_LEN]) -> Self {
        Self { bytes }
    }

    pub(crate) fn bytes(&self) -> &[u8; KEY_LEN] {
        &self.bytes
    }
}

impl std::fmt::Debug for VaultKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VaultKey(<redacted>)")
    }
}

impl Drop for VaultKey {
    fn drop(&mut self) {
        self.bytes.zeroize();
    }
}

fn invalid_key(message: impl Into<String>) -> Error {
    Error::Vault {
        code: "invalid_vault_key",
        message: message.into(),
    }
}

/// Validates a tenant id and key id before any crypto work.
pub fn validate_context(tenant: &str, kid: &str) -> Result<()> {
    if tenant.is_empty() || tenant.len() > 200 || tenant.contains('\0') {
        return Err(invalid_key("invalid tenant id"));
    }
    if kid.is_empty() || kid.len() > MAX_KEY_ID_LEN || kid.contains('\0') {
        return Err(invalid_key("invalid key id"));
    }
    Ok(())
}

/// Error for a standard-only operation attempted on a vault collection.
pub fn unsupported(operation: &str) -> Error {
    Error::Vault {
        code: "unsupported_encrypted_operation",
        message: format!("{operation} is not supported for vault collections"),
    }
}

/// Error for a vault operation attempted without an authenticated key.
pub fn key_required() -> Error {
    Error::Vault {
        code: "vault_key_required",
        message:
            "vault collections require X-NonoDB-Tenant, X-NonoDB-Key-Id, and X-NonoDB-Key headers"
                .into(),
    }
}

/// Error for a key sent to a standard collection.
pub fn key_unexpected() -> Error {
    Error::Vault {
        code: "vault_key_unexpected",
        message: "encryption headers were sent to a standard collection".into(),
    }
}

/// Error when a vault request targets a collection that does not exist or is
/// not a vault collection.
pub fn not_a_vault_collection() -> Error {
    Error::Vault {
        code: "not_a_vault_collection",
        message: "collection does not exist or is not a vault collection".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_length_is_enforced() {
        assert!(VaultKey::from_base64("not base64").is_err());
        assert!(VaultKey::from_base64("Nw==").is_err());
        let raw = base64::engine::general_purpose::STANDARD.encode([7u8; 32]);
        assert!(VaultKey::from_base64(&raw).is_ok());
    }

    #[test]
    fn context_rejects_empty_values() {
        assert!(validate_context("", "kid").is_err());
        assert!(validate_context("acme", "").is_err());
        assert!(validate_context("acme", "acme:v1").is_ok());
    }
}
