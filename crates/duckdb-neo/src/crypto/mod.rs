//! Cryptography of an instance: its crypto provider and the primitives it serves.
//!
//! A provider serves the AES ciphers and random bytes of encrypted databases and Parquet encryption.
//! Implement [`CryptoProviderCallbacks`] and register it with a [`CryptoProviderBuilder`] before the
//! instance first uses its crypto provider. Hashing and HMAC are optional and enabled with
//! [`with_hash`](CryptoProviderBuilder::with_hash) and [`with_hmac`](CryptoProviderBuilder::with_hmac);
//! DuckDB's built-in implementation serves every function they do not declare.
//!
//! [`AesGcm`], [`AesCtr`] and [`CryptoCipher`] encrypt and decrypt with an instance's provider.

use crate::{Result, builder_helpers::ffi_enum_redeclaration, error::check_api_call, ffi, instance::Instance};

mod crypto_builder;
mod crypto_cipher;
mod hash;
mod hmac;

use crate::raw::RawExt;

pub use crypto_builder::*;
pub use crypto_cipher::*;
pub use hash::{CryptoProviderHashCallbacks, CryptoProviderHashInput};
pub use hmac::{CryptoProviderHmacCallbacks, CryptoProviderHmacInput};

ffi_enum_redeclaration! {
    /// A cipher: an algorithm together with its mode of operation.
    pub enum CryptoCipherType <- ffi::DUCKDB_V2_CRYPTO_CIPHER {
        /// AES-GCM: 12-byte IV, optional additional authenticated data, 16-byte authentication tag.
        AesGcm = DUCKDB_V2_CRYPTO_CIPHER_AES_GCM,
        /// AES-CTR: 16-byte IV (the initial counter block), no authentication tag.
        AesCtr = DUCKDB_V2_CRYPTO_CIPHER_AES_CTR,
    }
}

ffi_enum_redeclaration! {
    /// The direction of a cipher stream.
    pub enum CryptoMode <- ffi::DUCKDB_V2_CRYPTO_MODE {
        Encrypt = DUCKDB_V2_CRYPTO_MODE_ENCRYPT,
        Decrypt = DUCKDB_V2_CRYPTO_MODE_DECRYPT,
    }
}

ffi_enum_redeclaration! {
    /// A hash function, for hashing and HMAC.
    pub enum HashFunction <- ffi::DUCKDB_V2_CRYPTO_HASH_FUNCTION {
        /// MD5. Not collision resistant; for legacy formats only.
        Md5 = DUCKDB_V2_CRYPTO_HASH_MD5,
        /// SHA-1. Not collision resistant; for legacy formats only.
        Sha1 = DUCKDB_V2_CRYPTO_HASH_SHA1,
        Sha256 = DUCKDB_V2_CRYPTO_HASH_SHA256,
    }
}

impl HashFunction {
    /// Return the size in bytes of the function's digest, which is also the size of its HMAC.
    pub fn digest_size(self) -> usize {
        match self {
            HashFunction::Md5 => 16,
            HashFunction::Sha1 => 20,
            HashFunction::Sha256 => 32,
        }
    }
}

/// Return the size in bytes of the digest of `function`, which is also the size of its HMAC.
pub fn hash_digest_size(function: HashFunction) -> Result<usize> {
    check_api_call!(ffi::duckdb_v2_crypto_hash_digest_size, function.into(), RET).map(|x| x as usize)
}

/// Return whether the crypto provider of `instance` can hash with `function`.
pub fn supports_hash(instance: &Instance, function: HashFunction) -> Result<bool> {
    check_api_call!(
        ffi::duckdb_v2_crypto_supports_hash,
        instance.raw(),
        function.into(),
        RET
    )
}

/// Return whether the crypto provider of `instance` can compute HMACs with `function`.
/// DuckDB's built-in provider only supports SHA-256.
pub fn supports_hmac(instance: &Instance, function: HashFunction) -> Result<bool> {
    check_api_call!(
        ffi::duckdb_v2_crypto_supports_hmac,
        instance.raw(),
        function.into(),
        RET
    )
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod cipher_tests;
