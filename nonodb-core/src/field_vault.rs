//! Field-level vault: selected fields are encrypted inside `_enc.fields`.
//!
//! The collection policy decides which fields stay clear and which are
//! encrypted. Fields not listed in the policy are encrypted by default, so a
//! misspelled or new field never becomes plaintext accidentally.

use std::collections::BTreeMap;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use chacha20poly1305::aead::{Aead, Payload};
use chacha20poly1305::{KeyInit, XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use hmac::{Hmac, Mac};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::error::{Error, Result};
use crate::vault::{validate_context, VaultKey};

pub const ENVELOPE_VERSION: u64 = 2;
pub const ALGORITHM: &str = "xchacha20poly1305-hkdf-sha256";
pub const POLICY_VERSION: u32 = 1;
const NONCE_LEN: usize = 24;
const KEY_LEN: usize = 32;
const AAD_PREFIX: &[u8] = b"nonodb:vault-fields:v2\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum FieldType {
    String,
    Int,
    Float,
    Bool,
    Date,
    Bytes,
    #[default]
    Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum SearchMode {
    #[default]
    None,
    Equality,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum NormalizeMode {
    #[default]
    None,
    Lower,
    Casefold,
    Trim,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldPolicy {
    #[serde(default = "default_true")]
    pub encrypted: bool,
    #[serde(rename = "type", default)]
    pub kind: FieldType,
    #[serde(default)]
    pub index: bool,
    #[serde(default)]
    pub unique: bool,
    #[serde(default)]
    pub search: SearchMode,
    #[serde(default)]
    pub normalize: NormalizeMode,
}

fn default_true() -> bool {
    true
}

impl Default for FieldPolicy {
    fn default() -> Self {
        Self {
            encrypted: true,
            kind: FieldType::Json,
            index: false,
            unique: false,
            search: SearchMode::None,
            normalize: NormalizeMode::None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum KeyScope {
    Collection,
    #[default]
    Tenant,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    #[serde(default = "policy_version")]
    pub version: u32,
    #[serde(default)]
    pub key_scope: KeyScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_field: Option<String>,
    #[serde(default)]
    pub fields: BTreeMap<String, FieldPolicy>,
}

fn policy_version() -> u32 {
    POLICY_VERSION
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            version: POLICY_VERSION,
            key_scope: KeyScope::Tenant,
            tenant_field: None,
            fields: BTreeMap::new(),
        }
    }
}

impl Policy {
    pub fn validate(&self) -> Result<()> {
        if self.version != POLICY_VERSION {
            return Err(invalid_policy(format!(
                "unsupported policy version {}",
                self.version
            )));
        }
        let Some(tenant_field) = &self.tenant_field else {
            return Err(invalid_policy("`tenant_field` is required"));
        };
        validate_field_name(tenant_field)?;
        let Some(field) = self.fields.get(tenant_field) else {
            return Err(invalid_policy(format!(
                "`tenant_field` must be declared explicitly as `{tenant_field}` with `encrypted: false`"
            )));
        };
        if field.encrypted {
            return Err(invalid_policy("`tenant_field` must name a clear field"));
        }
        if field.kind != FieldType::String {
            return Err(invalid_policy("`tenant_field` must have type `string`"));
        }
        for (name, field) in &self.fields {
            validate_field_name(name)?;
            if !field.encrypted {
                if field.search != SearchMode::None {
                    return Err(invalid_policy(format!(
                        "clear field `{name}` cannot declare encrypted search"
                    )));
                }
                continue;
            }
            if field.search == SearchMode::Equality && field.unique && !field.index {
                return Err(invalid_policy(format!(
                    "encrypted field `{name}` needs `index: true` for a unique blind index"
                )));
            }
            if field.normalize != NormalizeMode::None && field.kind != FieldType::String {
                return Err(invalid_policy(format!(
                    "normalization is only supported for string field `{name}`"
                )));
            }
        }
        Ok(())
    }

    pub fn field(&self, name: &str) -> Option<&FieldPolicy> {
        self.fields.get(name)
    }

    pub fn is_clear(&self, name: &str) -> bool {
        self.fields.get(name).is_some_and(|field| !field.encrypted)
    }

    pub fn encrypted(&self, name: &str) -> bool {
        !self.is_clear(name)
    }

    pub fn has_equality_index(&self, name: &str) -> bool {
        self.fields
            .get(name)
            .is_some_and(|field| field.encrypted && field.search == SearchMode::Equality)
    }

    pub fn physical_field(&self, name: &str) -> Result<String> {
        if name == "_id" {
            return Ok(name.to_string());
        }
        if self.is_clear(name) {
            return Ok(name.to_string());
        }
        if self.has_equality_index(name) {
            return Ok(blind_index_path(name));
        }
        Err(encrypted_not_searchable(name))
    }

    /// Applies the implicit tenant filter for a policy with a clear tenant field.
    pub fn tenant_filter(&self, tenant: &str) -> Option<(String, Value)> {
        self.tenant_field
            .as_ref()
            .map(|field| (field.clone(), Value::String(tenant.to_string())))
    }
}

/// Per-request key material for a vault collection.
#[derive(Clone)]
pub struct Context {
    key: VaultKey,
    tenant: String,
    kid: String,
}

impl std::fmt::Debug for Context {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FieldVaultContext")
            .field("tenant", &self.tenant)
            .field("kid", &self.kid)
            .finish_non_exhaustive()
    }
}

impl Context {
    pub fn new(key: VaultKey, tenant: impl Into<String>, kid: impl Into<String>) -> Result<Self> {
        let tenant = tenant.into();
        let kid = kid.into();
        validate_context(&tenant, &kid)?;
        Ok(Self { key, tenant, kid })
    }

    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    pub fn kid(&self) -> &str {
        &self.kid
    }

    fn enc_key(&self, field: &str) -> [u8; KEY_LEN] {
        derive(&self.key, field, b"enc")
    }

    fn idx_key(&self, field: &str) -> [u8; KEY_LEN] {
        derive(&self.key, field, b"idx")
    }
}

fn derive(key: &VaultKey, field: &str, purpose: &[u8]) -> [u8; KEY_LEN] {
    let hk = Hkdf::<Sha256>::new(None, key.bytes());
    let mut okm = [0u8; KEY_LEN];
    let mut info = Vec::with_capacity(32 + purpose.len() + field.len());
    info.extend_from_slice(b"nonodb:vault-fields:v2:");
    info.extend_from_slice(purpose);
    info.push(b':');
    info.extend_from_slice(field.as_bytes());
    hk.expand(&info, &mut okm)
        .expect("32 bytes is a valid HKDF output length");
    okm
}

fn cipher(key: &[u8; KEY_LEN]) -> XChaCha20Poly1305 {
    XChaCha20Poly1305::new(key.into())
}

fn blind_index_path(name: &str) -> String {
    format!("_enc.fields.{name}.bidx")
}

fn invalid_policy(message: impl Into<String>) -> Error {
    Error::Vault {
        code: "invalid_encryption_policy",
        message: message.into(),
    }
}

pub fn encrypted_not_searchable(name: &str) -> Error {
    Error::Vault {
        code: "encrypted_field_not_searchable",
        message: format!(
            "field `{name}` is encrypted without an equality blind index; declare `search: \"equality\"` or query a clear field"
        ),
    }
}

fn unsupported_encrypted(operation: &str, name: &str) -> Error {
    Error::Vault {
        code: "unsupported_encrypted_operation",
        message: format!("{operation} is not supported for encrypted field `{name}`"),
    }
}

fn invalid_value(name: &str, message: impl Into<String>) -> Error {
    Error::Vault {
        code: "invalid_encrypted_value",
        message: format!("field `{name}`: {}", message.into()),
    }
}

fn decryption_failed(message: impl Into<String>) -> Error {
    Error::Vault {
        code: "decryption_failed",
        message: message.into(),
    }
}

fn validate_field_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name == "_id"
        || name == "_enc"
        || name.starts_with('$')
        || name.contains('\0')
        || name.contains('.')
    {
        return Err(invalid_policy(format!(
            "invalid encrypted field name `{name}`"
        )));
    }
    Ok(())
}

fn aad(coll: &str, tenant: &str, id: &str, field: &str, kid: &str, policy: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(96 + coll.len() + tenant.len() + id.len() + field.len());
    out.extend_from_slice(AAD_PREFIX);
    out.extend_from_slice(coll.as_bytes());
    out.push(b'\n');
    out.extend_from_slice(tenant.as_bytes());
    out.push(b'\n');
    out.extend_from_slice(id.as_bytes());
    out.push(b'\n');
    out.extend_from_slice(field.as_bytes());
    out.push(b'\n');
    out.extend_from_slice(kid.as_bytes());
    out.push(b'\n');
    out.extend_from_slice(policy.to_string().as_bytes());
    out
}

fn canonical(
    value: &Value,
    kind: FieldType,
    normalize: NormalizeMode,
    field: &str,
) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    match kind {
        FieldType::String => {
            let text = value
                .as_str()
                .ok_or_else(|| invalid_value(field, "expected a string"))?;
            let text = match normalize {
                NormalizeMode::None => text.to_string(),
                NormalizeMode::Trim => text.trim().to_string(),
                NormalizeMode::Lower => text.trim().to_lowercase(),
                NormalizeMode::Casefold => text.trim().to_lowercase(),
            };
            out.push(b's');
            out.extend_from_slice(text.as_bytes());
        }
        FieldType::Int => {
            let n = value
                .as_i64()
                .or_else(|| value.as_u64().and_then(|n| i64::try_from(n).ok()))
                .ok_or_else(|| invalid_value(field, "expected an integer"))?;
            out.push(b'i');
            out.extend_from_slice(&n.to_be_bytes());
        }
        FieldType::Float => {
            let n = value
                .as_f64()
                .ok_or_else(|| invalid_value(field, "expected a number"))?;
            out.push(b'f');
            out.extend_from_slice(&n.to_bits().to_be_bytes());
        }
        FieldType::Bool => {
            let b = value
                .as_bool()
                .ok_or_else(|| invalid_value(field, "expected a boolean"))?;
            out.push(b'b');
            out.push(u8::from(b));
        }
        FieldType::Date => {
            let text = value
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| value.to_string());
            out.push(b'd');
            out.extend_from_slice(text.as_bytes());
        }
        FieldType::Bytes => {
            let text = value
                .as_str()
                .ok_or_else(|| invalid_value(field, "expected a base64 string"))?;
            out.push(b'y');
            out.extend_from_slice(text.as_bytes());
        }
        FieldType::Json => {
            canonical_json(value, &mut out)?;
        }
    }
    Ok(out)
}

fn canonical_json(value: &Value, out: &mut Vec<u8>) -> Result<()> {
    match value {
        Value::Null => out.push(b'n'),
        Value::Bool(b) => {
            out.push(b'b');
            out.push(u8::from(*b));
        }
        Value::Number(n) => {
            out.push(b'#');
            out.extend_from_slice(n.to_string().as_bytes());
        }
        Value::String(s) => {
            out.push(b's');
            out.extend_from_slice(s.as_bytes());
        }
        Value::Array(items) => {
            out.push(b'[');
            for item in items {
                canonical_json(item, out)?;
                out.push(b',');
            }
            out.push(b']');
        }
        Value::Object(map) => {
            out.push(b'{');
            let mut keys: Vec<_> = map.keys().collect();
            keys.sort();
            for key in keys {
                out.extend_from_slice(key.as_bytes());
                out.push(b':');
                canonical_json(&map[key], out)?;
                out.push(b',');
            }
            out.push(b'}');
        }
    }
    Ok(())
}

pub fn blind_index(
    ctx: &Context,
    field: &str,
    policy: &FieldPolicy,
    value: &Value,
) -> Result<String> {
    let data = canonical(value, policy.kind, policy.normalize, field)?;
    let key = ctx.idx_key(field);
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&key)
        .map_err(|_| invalid_value(field, "could not initialize blind index"))?;
    mac.update(b"nonodb:vault-fields:bidx:v2\0");
    mac.update(&data);
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes()))
}

/// Encrypts configured fields and returns the physical document. `_id` must be
/// present before this is called because it is bound into every AAD.
pub fn encrypt_document(
    logical: &Value,
    policy: &Policy,
    ctx: &Context,
    coll: &str,
    id: &str,
) -> Result<Value> {
    policy.validate()?;
    let Some(obj) = logical.as_object() else {
        return Err(Error::Query("document must be an object".into()));
    };
    let mut clear = Map::new();
    let mut encrypted = Map::new();
    for (name, value) in obj {
        if name == "_enc" {
            return Err(invalid_value("_enc", "reserved field"));
        }
        if name == "_id" {
            clear.insert(name.clone(), value.clone());
            continue;
        }
        let field = policy.fields.get(name).cloned().unwrap_or_default();
        if !field.encrypted {
            clear.insert(name.clone(), value.clone());
            continue;
        }
        let mut nonce = [0u8; NONCE_LEN];
        rand::rngs::OsRng.fill_bytes(&mut nonce);
        let plaintext = Zeroizing::new(serde_json::to_vec(value)?);
        let key = ctx.enc_key(name);
        let ciphertext = cipher(&key)
            .encrypt(
                XNonce::from_slice(&nonce),
                Payload {
                    msg: plaintext.as_slice(),
                    aad: &aad(coll, &ctx.tenant, id, name, &ctx.kid, policy.version),
                },
            )
            .map_err(|_| Error::Vault {
                code: "encryption_failed",
                message: format!("could not encrypt field `{name}`"),
            })?;
        let mut entry = Map::new();
        entry.insert("n".into(), Value::String(STANDARD.encode(nonce)));
        entry.insert("ct".into(), Value::String(STANDARD.encode(ciphertext)));
        if field.search == SearchMode::Equality {
            entry.insert(
                "bidx".into(),
                Value::String(blind_index(ctx, name, &field, value)?),
            );
        }
        encrypted.insert(name.clone(), Value::Object(entry));
    }
    if let Some(tenant_field) = &policy.tenant_field {
        match clear.get(tenant_field).and_then(Value::as_str) {
            Some(actual) if actual != ctx.tenant => {
                return Err(Error::Vault {
                    code: "tenant_mismatch",
                    message: "document tenant does not match the request tenant".into(),
                });
            }
            Some(_) => {}
            None => {
                clear.insert(tenant_field.clone(), Value::String(ctx.tenant.clone()));
            }
        }
    }
    let mut out = clear;
    out.insert(
        "_enc".into(),
        serde_json::json!({
            "v": ENVELOPE_VERSION,
            "alg": ALGORITHM,
            "kid": ctx.kid,
            "policy": policy.version,
            "fields": Value::Object(encrypted),
        }),
    );
    Ok(Value::Object(out))
}

/// Decrypts `_enc.fields` into a logical document.
pub fn decrypt_document(
    stored: &Value,
    policy: &Policy,
    ctx: &Context,
    coll: &str,
    id: &str,
) -> Result<Value> {
    policy.validate()?;
    let Some(obj) = stored.as_object() else {
        return Err(decryption_failed("stored document must be an object"));
    };
    let Some(enc) = obj.get("_enc").and_then(Value::as_object) else {
        return Err(decryption_failed("encrypted envelope is missing"));
    };
    if enc.get("v").and_then(Value::as_u64) != Some(ENVELOPE_VERSION) {
        return Err(decryption_failed("unsupported envelope version"));
    }
    if enc.get("alg").and_then(Value::as_str) != Some(ALGORITHM) {
        return Err(decryption_failed("unsupported encryption algorithm"));
    }
    if enc.get("kid").and_then(Value::as_str) != Some(ctx.kid.as_str()) {
        return Err(decryption_failed("key id does not match the envelope"));
    }
    if enc.get("policy").and_then(Value::as_u64) != Some(u64::from(policy.version)) {
        return Err(decryption_failed(
            "policy version does not match the envelope",
        ));
    }
    let Some(fields) = enc.get("fields").and_then(Value::as_object) else {
        return Err(decryption_failed("encrypted field map is missing"));
    };
    let mut out = obj.clone();
    out.remove("_enc");
    for (name, entry) in fields {
        let Some(field) = policy.fields.get(name).cloned().or_else(|| {
            // Unknown fields are encrypted by default; their type is JSON.
            Some(FieldPolicy::default())
        }) else {
            continue;
        };
        if !field.encrypted {
            return Err(decryption_failed(format!(
                "field `{name}` is configured clear but stored encrypted"
            )));
        }
        let Some(entry) = entry.as_object() else {
            return Err(decryption_failed(format!(
                "invalid envelope for field `{name}`"
            )));
        };
        let nonce = entry
            .get("n")
            .and_then(Value::as_str)
            .and_then(|s| STANDARD.decode(s).ok())
            .ok_or_else(|| decryption_failed(format!("invalid nonce for field `{name}`")))?;
        let ciphertext = entry
            .get("ct")
            .and_then(Value::as_str)
            .and_then(|s| STANDARD.decode(s).ok())
            .ok_or_else(|| decryption_failed(format!("invalid ciphertext for field `{name}`")))?;
        if nonce.len() != NONCE_LEN {
            return Err(decryption_failed(format!(
                "invalid nonce length for field `{name}`"
            )));
        }
        let key = ctx.enc_key(name);
        let plaintext = Zeroizing::new(
            cipher(&key)
                .decrypt(
                    XNonce::from_slice(&nonce),
                    Payload {
                        msg: &ciphertext,
                        aad: &aad(coll, &ctx.tenant, id, name, &ctx.kid, policy.version),
                    },
                )
                .map_err(|_| {
                    decryption_failed(format!(
                        "wrong key or corrupted ciphertext for field `{name}`"
                    ))
                })?,
        );
        let value: Value = serde_json::from_slice(plaintext.as_slice()).map_err(|_| {
            decryption_failed(format!("decrypted field `{name}` is not valid JSON"))
        })?;
        out.insert(name.clone(), value);
    }
    if let Some(tenant_field) = &policy.tenant_field {
        match out.get(tenant_field).and_then(Value::as_str) {
            Some(actual) if actual == ctx.tenant => {}
            Some(_) => {
                return Err(Error::Vault {
                    code: "tenant_mismatch",
                    message: "stored document tenant does not match the request tenant".into(),
                })
            }
            None => {
                return Err(decryption_failed(format!(
                    "stored document is missing clear tenant field `{tenant_field}`"
                )))
            }
        }
    }
    Ok(Value::Object(out))
}

fn contains_expr(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.contains_key("$expr") || map.values().any(contains_expr),
        Value::Array(items) => items.iter().any(contains_expr),
        _ => false,
    }
}

/// Rewrites logical filter field names to their physical encrypted paths and
/// computes blind-index values for equality predicates.
pub fn rewrite_filter(filter: &Value, policy: &Policy, ctx: &Context) -> Result<Value> {
    policy.validate()?;
    if contains_expr(filter) {
        return Err(Error::Vault {
            code: "unsupported_encrypted_operation",
            message: "`$expr` is not supported on vault collections".into(),
        });
    }
    let mut out = match filter {
        Value::Null => Map::new(),
        Value::Object(map) => map.clone(),
        _ => {
            return Err(Error::Vault {
                code: "invalid_vault_filter",
                message: "filter must be an object or null".into(),
            })
        }
    };
    if let Some((field, tenant)) = policy.tenant_filter(ctx.tenant()) {
        match out.get(&field) {
            Some(Value::String(value)) if value != ctx.tenant() => {
                return Err(Error::Vault {
                    code: "tenant_mismatch",
                    message: "filter tenant does not match the request tenant".into(),
                })
            }
            Some(Value::Object(inner)) if inner.contains_key("$eq") => {
                let value = inner.get("$eq").and_then(Value::as_str);
                if value != Some(ctx.tenant()) {
                    return Err(Error::Vault {
                        code: "tenant_mismatch",
                        message: "filter tenant does not match the request tenant".into(),
                    });
                }
            }
            _ => {}
        }
        out.insert(field, tenant);
    }
    rewrite_object(&mut out, policy, ctx)
}

fn rewrite_object(map: &mut Map<String, Value>, policy: &Policy, ctx: &Context) -> Result<Value> {
    let mut out = Map::new();
    for (name, value) in std::mem::take(map) {
        match name.as_str() {
            "$and" | "$or" => {
                let arr = value.as_array().ok_or_else(|| Error::Vault {
                    code: "invalid_vault_filter",
                    message: format!("`{name}` requires an array"),
                })?;
                let mut rewritten = Vec::with_capacity(arr.len());
                for item in arr {
                    rewritten.push(rewrite_filter(item, policy, ctx)?);
                }
                out.insert(name, Value::Array(rewritten));
            }
            "$nor" | "$not" if !value.is_object() => {
                return Err(Error::Vault {
                    code: "invalid_vault_filter",
                    message: format!("`{name}` requires an object"),
                });
            }
            "$nor" | "$not" => {
                let obj = value.as_object().ok_or_else(|| Error::Vault {
                    code: "invalid_vault_filter",
                    message: format!("`{name}` requires an object"),
                })?;
                for key in obj.keys() {
                    if policy.encrypted(key) {
                        return Err(unsupported_encrypted(&name, key));
                    }
                }
                out.insert(name, value);
            }
            "_id" => {
                out.insert(name, value);
            }
            _ if name.starts_with("_enc.") || name.starts_with('$') => {
                out.insert(name, value);
            }
            _ if policy.is_clear(&name) => {
                out.insert(name, value);
            }
            _ => {
                let field = policy.fields.get(&name).cloned().unwrap_or_default();
                if !field.encrypted {
                    out.insert(name, value);
                    continue;
                }
                if field.search != SearchMode::Equality {
                    return Err(encrypted_not_searchable(&name));
                }
                let physical = blind_index_path(&name);
                let rewritten = rewrite_encrypted_value(&name, &field, &value, policy, ctx)?;
                out.insert(physical, rewritten);
            }
        }
    }
    Ok(Value::Object(out))
}

fn rewrite_encrypted_value(
    name: &str,
    field: &FieldPolicy,
    value: &Value,
    _policy: &Policy,
    ctx: &Context,
) -> Result<Value> {
    if let Some(obj) = value.as_object() {
        let mut out = Map::new();
        for (op, operand) in obj {
            match op.as_str() {
                "$eq" => {
                    out.insert(
                        "$eq".into(),
                        Value::String(blind_index(ctx, name, field, operand)?),
                    );
                }
                "$in" => {
                    let values = operand.as_array().ok_or_else(|| Error::Vault {
                        code: "invalid_vault_filter",
                        message: format!("`$in` for `{name}` requires an array"),
                    })?;
                    let mut indexes = Vec::with_capacity(values.len());
                    for item in values {
                        indexes.push(Value::String(blind_index(ctx, name, field, item)?));
                    }
                    out.insert("$in".into(), Value::Array(indexes));
                }
                other => {
                    return Err(unsupported_encrypted(other, name));
                }
            }
        }
        Ok(Value::Object(out))
    } else {
        Ok(Value::String(blind_index(ctx, name, field, value)?))
    }
}

/// Rejects sorting on encrypted fields. Clear fields keep normal sort support.
pub fn validate_sort(sort: &[(String, i32)], policy: &Policy) -> Result<()> {
    for (field, _) in sort {
        if field != "_id" && policy.encrypted(field) {
            return Err(unsupported_encrypted("sort", field));
        }
    }
    Ok(())
}

/// Maps a logical index field to its physical path.
pub fn index_field(name: &str, policy: &Policy) -> Result<String> {
    policy.physical_field(name)
}

/// Index specifications implied by a policy: declared indexed/unique clear
/// fields plus `bidx` equality indexes for encrypted fields.
pub fn index_specs(policy: &Policy) -> Vec<crate::IndexSpec> {
    let mut specs = Vec::new();
    for (name, field) in &policy.fields {
        let wanted = if field.encrypted {
            field.search == SearchMode::Equality && (field.index || field.unique)
        } else {
            field.index || field.unique
        };
        if wanted {
            specs.push(crate::IndexSpec {
                fields: vec![name.clone()],
                name: String::new(),
                directions: Vec::new(),
                unique: field.unique,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            });
        }
    }
    specs
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> VaultKey {
        VaultKey::from_bytes([9u8; 32])
    }

    fn ctx() -> Context {
        Context::new(key(), "acme", "acme:v1").unwrap()
    }

    fn policy() -> Policy {
        Policy {
            tenant_field: Some("tenant_id".into()),
            fields: BTreeMap::from([
                (
                    "tenant_id".into(),
                    FieldPolicy {
                        encrypted: false,
                        kind: FieldType::String,
                        ..Default::default()
                    },
                ),
                (
                    "email".into(),
                    FieldPolicy {
                        kind: FieldType::String,
                        index: true,
                        search: SearchMode::Equality,
                        normalize: NormalizeMode::Lower,
                        ..Default::default()
                    },
                ),
            ]),
            ..Default::default()
        }
    }

    #[test]
    fn unknown_fields_are_encrypted_and_round_trip() {
        let p = policy();
        let c = ctx();
        let doc = serde_json::json!({
            "_id": "u-1", "tenant_id": "acme", "email": "Alice@Example.com",
            "nickname": "al", "age": 42
        });
        let stored = encrypt_document(&doc, &p, &c, "users", "u-1").unwrap();
        assert!(stored.get("email").is_none());
        assert!(stored.get("nickname").is_none());
        assert!(stored.get("age").is_none());
        let out = decrypt_document(&stored, &p, &c, "users", "u-1").unwrap();
        assert_eq!(out, doc);
    }

    #[test]
    fn blind_index_is_field_bound_and_normalized() {
        let p = policy();
        let c = ctx();
        let a = blind_index(
            &c,
            "email",
            p.field("email").unwrap(),
            &Value::String("Alice@Example.com".into()),
        )
        .unwrap();
        let b = blind_index(
            &c,
            "email",
            p.field("email").unwrap(),
            &Value::String(" alice@example.com ".into()),
        )
        .unwrap();
        assert_eq!(a, b);
        assert_ne!(
            a,
            blind_index(
                &c,
                "nickname",
                &FieldPolicy::default(),
                &Value::String("alice@example.com".into())
            )
            .unwrap()
        );
    }

    #[test]
    fn aad_binds_key_tenant_id_field_and_kid() {
        let p = policy();
        let c = ctx();
        let doc = serde_json::json!({"_id": "u-1", "tenant_id": "acme", "email": "a@x"});
        let stored = encrypt_document(&doc, &p, &c, "users", "u-1").unwrap();
        let wrong_key = Context::new(VaultKey::from_bytes([8u8; 32]), "acme", "acme:v1").unwrap();
        assert!(decrypt_document(&stored, &p, &wrong_key, "users", "u-1").is_err());
        let wrong_tenant = Context::new(key(), "other", "acme:v1").unwrap();
        assert!(decrypt_document(&stored, &p, &wrong_tenant, "users", "u-1").is_err());
        let wrong_kid = Context::new(key(), "acme", "acme:v2").unwrap();
        assert!(decrypt_document(&stored, &p, &wrong_kid, "users", "u-1").is_err());
        assert!(decrypt_document(&stored, &p, &c, "users", "u-2").is_err());
        let mut moved = stored;
        let email = moved["_enc"]["fields"]["email"].clone();
        moved["_enc"]["fields"]["other"] = email;
        moved["_enc"]["fields"]
            .as_object_mut()
            .unwrap()
            .remove("email");
        assert!(decrypt_document(&moved, &p, &c, "users", "u-1").is_err());
    }

    fn vault_code(error: Error) -> &'static str {
        match error {
            Error::Vault { code, .. } => code,
            _ => "unexpected",
        }
    }

    #[test]
    fn aad_failures_use_decryption_failed_code() {
        let p = policy();
        let c = ctx();
        let doc = serde_json::json!({"_id": "u-1", "tenant_id": "acme", "email": "a@x"});
        let stored = encrypt_document(&doc, &p, &c, "users", "u-1").unwrap();
        let wrong_tenant = Context::new(key(), "other", "acme:v1").unwrap();
        assert_eq!(
            vault_code(decrypt_document(&stored, &p, &wrong_tenant, "users", "u-1").unwrap_err()),
            "decryption_failed"
        );
        let wrong_kid = Context::new(key(), "acme", "acme:v2").unwrap();
        assert_eq!(
            vault_code(decrypt_document(&stored, &p, &wrong_kid, "users", "u-1").unwrap_err()),
            "decryption_failed"
        );
        assert_eq!(
            vault_code(decrypt_document(&stored, &p, &c, "other", "u-1").unwrap_err()),
            "decryption_failed"
        );
        assert_eq!(
            vault_code(decrypt_document(&stored, &p, &c, "users", "u-2").unwrap_err()),
            "decryption_failed"
        );
        let mut moved = stored;
        let email = moved["_enc"]["fields"]["email"].clone();
        moved["_enc"]["fields"]["other"] = email;
        moved["_enc"]["fields"]
            .as_object_mut()
            .unwrap()
            .remove("email");
        assert_eq!(
            vault_code(decrypt_document(&moved, &p, &c, "users", "u-1").unwrap_err()),
            "decryption_failed"
        );
    }

    #[test]
    fn ciphertext_cannot_be_moved_between_documents() {
        let p = policy();
        let c = ctx();
        let a = encrypt_document(
            &serde_json::json!({"_id": "u-1", "tenant_id": "acme", "email": "a@x"}),
            &p,
            &c,
            "users",
            "u-1",
        )
        .unwrap();
        let mut b = encrypt_document(
            &serde_json::json!({"_id": "u-2", "tenant_id": "acme", "email": "b@x"}),
            &p,
            &c,
            "users",
            "u-2",
        )
        .unwrap();
        b["_enc"]["fields"]["email"] = a["_enc"]["fields"]["email"].clone();
        assert_eq!(
            vault_code(decrypt_document(&b, &p, &c, "users", "u-2").unwrap_err()),
            "decryption_failed"
        );
    }

    #[test]
    fn enc_and_idx_subkeys_are_domain_separated() {
        let c = ctx();
        assert_eq!(c.enc_key("email"), c.enc_key("email"));
        assert_eq!(c.idx_key("email"), c.idx_key("email"));
        assert_ne!(c.enc_key("email"), c.idx_key("email"));
        assert_ne!(c.enc_key("email"), c.enc_key("nickname"));
        let other_kid = Context::new(key(), "acme", "acme:v2").unwrap();
        assert_eq!(other_kid.enc_key("email"), c.enc_key("email"));
    }

    fn hex(input: &str) -> Vec<u8> {
        input
            .as_bytes()
            .chunks(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    #[test]
    fn hkdf_sha256_matches_rfc5869_case_1() {
        let ikm = vec![0x0b; 22];
        let salt = hex("000102030405060708090a0b0c");
        let info = hex("f0f1f2f3f4f5f6f7f8f9");
        let hk = Hkdf::<Sha256>::new(Some(&salt), &ikm);
        let mut okm = [0u8; 42];
        hk.expand(&info, &mut okm).unwrap();
        assert_eq!(
            okm.as_slice(),
            hex("3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf34007208d5b887185865")
                .as_slice()
        );
    }

    #[test]
    fn policy_requires_a_clear_string_tenant_field() {
        let mut p = policy();
        p.tenant_field = None;
        assert_eq!(
            vault_code(p.validate().unwrap_err()),
            "invalid_encryption_policy"
        );
        p.tenant_field = Some("missing".into());
        assert_eq!(
            vault_code(p.validate().unwrap_err()),
            "invalid_encryption_policy"
        );
        p.tenant_field = Some("tenant_id".into());
        p.fields.get_mut("tenant_id").unwrap().encrypted = true;
        assert_eq!(
            vault_code(p.validate().unwrap_err()),
            "invalid_encryption_policy"
        );
        p.fields.get_mut("tenant_id").unwrap().encrypted = false;
        p.fields.get_mut("tenant_id").unwrap().kind = FieldType::Int;
        assert_eq!(
            vault_code(p.validate().unwrap_err()),
            "invalid_encryption_policy"
        );
    }

    #[test]
    fn decrypt_rejects_a_different_clear_tenant() {
        let p = policy();
        let c = ctx();
        let doc = serde_json::json!({"_id": "u-1", "tenant_id": "acme", "email": "a@x"});
        let mut stored = encrypt_document(&doc, &p, &c, "users", "u-1").unwrap();
        stored["tenant_id"] = Value::String("other".into());
        assert_eq!(
            vault_code(decrypt_document(&stored, &p, &c, "users", "u-1").unwrap_err()),
            "tenant_mismatch"
        );
        stored.as_object_mut().unwrap().remove("tenant_id");
        assert_eq!(
            vault_code(decrypt_document(&stored, &p, &c, "users", "u-1").unwrap_err()),
            "decryption_failed"
        );
    }

    #[test]
    fn missing_tenant_is_injected() {
        let p = policy();
        let c = ctx();
        let doc = serde_json::json!({"_id": "u-1", "email": "a@x"});
        let stored = encrypt_document(&doc, &p, &c, "users", "u-1").unwrap();
        assert_eq!(stored["tenant_id"], "acme");
    }

    #[test]
    fn rewrite_only_allows_equality_on_blind_index() {
        let p = policy();
        let c = ctx();
        let out = rewrite_filter(
            &serde_json::json!({"tenant_id": "acme", "email": {"$in": ["a@x", "b@x"]}}),
            &p,
            &c,
        )
        .unwrap();
        assert!(out.get("_enc.fields.email.bidx").is_some());
        assert!(rewrite_filter(&serde_json::json!({"email": {"$gt": "a"}}), &p, &c).is_err());
    }
}
