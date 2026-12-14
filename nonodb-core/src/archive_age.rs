//! Age encryption of a whole-root zstd archive (T12b).
//!
//! A sharded backup is one archive plus one sidecar report. The archive is
//! encrypted with the public `age1...` recipient; the private identity is
//! never written into the archive, the sidecar or any backup directory. The
//! sidecar only records the public recipient and the public recipient file
//! path so an operator can tell which key a backup needs.

use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use crate::backup_crypto;

/// True when `path` is an age file (the age v1 header), independent of whether
/// a `.report.json` sidecar exists. Detection by header means a restore still
/// refuses cleanly when the sidecar was lost.
pub fn is_encrypted(path: &Path) -> bool {
    use std::io::Read;
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut header = [0u8; 22];
    match file.read_exact(&mut header) {
        Ok(()) => &header == b"age-encryption.org/v1\n",
        Err(_) => false,
    }
}

/// Encrypts `plain` into `out` and returns the sidecar report block. The
/// recipient file is read as public key material only.
pub fn encrypt(
    plain: &Path,
    out: &Path,
    recipient_file: &Path,
    mut report: Value,
) -> Result<Value, String> {
    let recipient = backup_crypto::read_key_file(recipient_file).map_err(|e| {
        format!(
            "invalid_recipient path={} error={e}",
            recipient_file.display()
        )
    })?;
    backup_crypto::encrypt_file(plain, out, &recipient)
        .map_err(|e| format!("encrypt_failed archive={} error={e}", out.display()))?;
    report["encryption"] = json!({
        "kind": "age",
        "format": "age-x25519-v1",
        "recipient": recipient,
        "recipient_file": recipient_file.display().to_string(),
        "key_inside_archive": false,
    });
    Ok(report)
}

/// Decrypted plaintext archive that removes itself when dropped. The restore
/// path only ever hands this path to the archive reader, so a failed restore
/// leaves no decrypted copy behind.
pub struct PlainArchive {
    path: PathBuf,
}

impl PlainArchive {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for PlainArchive {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Decrypts an encrypted archive with `NONODB_BACKUP_IDENTITY_FILE`.
///
/// Refusals are typed: `missing_identity` when the variable or file is absent,
/// `decrypt_failed` when the identity does not open the archive (wrong key).
pub fn decrypt(image: &Path) -> Result<PlainArchive, String> {
    let key_path = std::env::var_os("NONODB_BACKUP_IDENTITY_FILE")
        .map(PathBuf::from)
        .ok_or_else(|| {
            format!(
                "missing_identity archive={} error=encrypted archive requires NONODB_BACKUP_IDENTITY_FILE",
                image.display()
            )
        })?;
    let identity = backup_crypto::read_key_file(&key_path)
        .map_err(|e| format!("missing_identity path={} error={e}", key_path.display()))?;
    let temp = image.with_file_name(format!(
        ".nonodb-decrypt-{}-{}.tmp",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let _ = std::fs::remove_file(&temp);
    if let Err(error) = backup_crypto::decrypt_file(image, &temp, &identity) {
        let _ = std::fs::remove_file(&temp);
        return Err(format!(
            "decrypt_failed kind=wrong_identity archive={} error={error}",
            image.display()
        ));
    }
    Ok(PlainArchive { path: temp })
}
