use alloc::{vec, vec::Vec};

use crate::{Result, crypto::HashFunction, error::check_api_call, ffi, instance::Instance, raw::RawExt};

/// The cryptographic primitives of an instance's crypto provider; see [`Instance::crypto`].
#[derive(Debug)]
pub struct CryptoClient<'inst> {
    instance: &'inst Instance,
}

impl<'inst> CryptoClient<'inst> {
    pub(crate) fn new(instance: &'inst Instance) -> Self {
        CryptoClient { instance }
    }

    /// Return `len` cryptographically secure random bytes.
    /// Fails when the instance has no provider DuckDB considers secure.
    pub fn random_bytes(&self, len: usize) -> Result<Vec<u8>> {
        let mut bytes = vec![0; len];
        check_api_call!(
            ffi::duckdb_v2_crypto_random_bytes,
            self.instance.raw(),
            bytes.as_mut_ptr(),
            len as ffi::idx_t
        )?;
        Ok(bytes)
    }

    /// Return whether the provider can hash with `function`.
    pub fn supports_hash(&self, function: HashFunction) -> Result<bool> {
        check_api_call!(
            ffi::duckdb_v2_crypto_supports_hash,
            self.instance.raw(),
            function.into(),
            RET
        )
    }

    /// Return whether the provider can compute HMACs with `function`.
    pub fn supports_hmac(&self, function: HashFunction) -> Result<bool> {
        check_api_call!(
            ffi::duckdb_v2_crypto_supports_hmac,
            self.instance.raw(),
            function.into(),
            RET
        )
    }

    /// Return the digest of `data`.
    pub fn hash(&self, function: HashFunction, data: &[u8]) -> Result<Vec<u8>> {
        let mut digest = vec![0; function.digest_size()?];
        let length: ffi::idx_t = check_api_call!(
            ffi::duckdb_v2_crypto_hash,
            self.instance.raw(),
            function.into(),
            data.as_ptr(),
            data.len() as ffi::idx_t,
            digest.as_mut_ptr(),
            digest.len() as ffi::idx_t,
            RET
        )?;
        digest.truncate(length as usize);
        Ok(digest)
    }

    /// Return the HMAC of `data` under `key`.
    pub fn hmac(&self, function: HashFunction, key: &[u8], data: &[u8]) -> Result<Vec<u8>> {
        let mut mac = vec![0; function.digest_size()?];
        let length: ffi::idx_t = check_api_call!(
            ffi::duckdb_v2_crypto_hmac,
            self.instance.raw(),
            function.into(),
            key.as_ptr(),
            key.len() as ffi::idx_t,
            data.as_ptr(),
            data.len() as ffi::idx_t,
            mac.as_mut_ptr(),
            mac.len() as ffi::idx_t,
            RET
        )?;
        mac.truncate(length as usize);
        Ok(mac)
    }
}
