//! Pecron / Quectel cloud authentication primitives.

use aes::Aes128;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use cbc::Encryptor;
use cipher::{BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
use md5::Md5;
use rand::{Rng, distributions::Alphanumeric};
use sha2::{Digest, Sha256};

use crate::{PecronError, Result};

/// Generate the 16-character application nonce used by the login endpoint.
pub fn generate_random() -> String {
    rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(16)
        .map(char::from)
        .collect()
}

/// Derive the AES-128 key from the login nonce.
pub fn derive_aes_key(random: &str) -> [u8; 16] {
    let digest = Md5::digest(random.as_bytes());
    let upper_hex = hex::encode_upper(digest);
    let mut key = [0_u8; 16];
    key.copy_from_slice(&upper_hex.as_bytes()[8..24]);
    key
}

/// Encrypt a cloud login password using the Pecron app's AES-CBC scheme.
pub fn encrypt_password(password: &str, random: &str) -> Result<String> {
    let key = derive_aes_key(random);
    let mut iv = [0_u8; 16];
    iv[..8].copy_from_slice(&key[8..]);
    iv[8..].copy_from_slice(&key[..8]);
    let cipher = Encryptor::<Aes128>::new((&key).into(), (&iv).into());
    let ciphertext = cipher.encrypt_padded_vec_mut::<Pkcs7>(password.as_bytes());
    if ciphertext.is_empty() {
        return Err(PecronError::Crypto);
    }
    Ok(STANDARD.encode(ciphertext))
}

/// Sign the login form using SHA-256(email + encrypted password + nonce + secret).
pub fn compute_signature(
    email: &str,
    encrypted_password: &str,
    random: &str,
    secret: &str,
) -> String {
    let mut digest = Sha256::new();
    digest.update(email.as_bytes());
    digest.update(encrypted_password.as_bytes());
    digest.update(random.as_bytes());
    digest.update(secret.as_bytes());
    hex::encode(digest.finalize())
}

#[cfg(test)]
mod tests {
    use super::{compute_signature, derive_aes_key, encrypt_password, generate_random};

    #[test]
    fn random_is_sixteen_alphanumeric_characters() {
        let random = generate_random();
        assert_eq!(random.len(), 16);
        assert!(
            random
                .chars()
                .all(|character| character.is_ascii_alphanumeric())
        );
        assert_ne!(generate_random(), random);
    }

    #[test]
    fn key_derivation_matches_the_upstream_vector() {
        assert_eq!(derive_aes_key("Xt9kMpQr2sWvYzAb"), *b"0D7673BAA78620C8");
    }

    #[test]
    fn password_encryption_matches_the_upstream_vector() {
        assert_eq!(
            encrypt_password("TestPassword123", "Xt9kMpQr2sWvYzAb").unwrap(),
            "zt5V6ttOfZt6T1dGS+fllQ=="
        );
    }

    #[test]
    fn password_ciphertext_changes_when_random_nonce_changes() {
        let first = encrypt_password("mypassword", "AAAAAAAAAAAAAAAA").unwrap();
        let second = encrypt_password("mypassword", "BBBBBBBBBBBBBBBB").unwrap();
        assert_ne!(first, second);
    }

    #[test]
    fn signature_is_lowercase_sha256_hex() {
        let signature = compute_signature("a@b.com", "encpwd", "rand1234567890AB", "secret");
        assert_eq!(signature.len(), 64);
        assert_eq!(
            compute_signature("a@b.com", "encpwd", "rand1234567890AB", "secret"),
            signature
        );
        assert!(
            signature
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
    }
}
