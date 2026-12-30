use core::{ffi::c_void, fmt};

use super::{CryptoProviderBuilder, CryptoProviderCallbacks, HashFunction, crypto_builder::USER_DATA};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, from_raw_parts},
    ffi,
};

/// Hashes for a crypto provider, enabled with [`CryptoProviderBuilder::with_hash`].
pub trait CryptoProviderHashCallbacks: CryptoProviderCallbacks {
    /// **Hash:** write the digest of the input's data into `out`, which is [`HashFunction::digest_size`] bytes long.
    fn hash(&self, input: CryptoProviderHashInput<'_>, out: &mut [u8]) -> Result<()>;
}

/// What [`CryptoProviderHashCallbacks::hash`] works with, valid for the callback.
pub struct CryptoProviderHashInput<'a> {
    function: HashFunction,
    data: &'a [u8],
}

impl<'a> CryptoProviderHashInput<'a> {
    /// The hash function to apply.
    pub fn function(&self) -> HashFunction {
        self.function
    }

    /// The bytes to hash.
    pub fn data(&self) -> &'a [u8] {
        self.data
    }
}

// Data such as key material stays out of logs.
impl fmt::Debug for CryptoProviderHashInput<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CryptoProviderHashInput")
            .field("function", &self.function)
            .finish_non_exhaustive()
    }
}

fn hash_callback<T: CryptoProviderHashCallbacks>(
    user_data: *mut c_void,
    function: ffi::DUCKDB_V2_CRYPTO_HASH_FUNCTION,
    in_: *const u8,
    in_length: ffi::idx_t,
    out: *mut u8,
) -> Result<()> {
    let function = HashFunction::try_from(function)?;
    let out_length = function.digest_size()? as ffi::idx_t;
    // SAFETY: DuckDB passes the provider's user data, the input and a digest-sized output, valid during the call.
    let provider: &T = unsafe { from_raw_parts(user_data, 1, USER_DATA) }?;
    let data = unsafe { from_raw_parts(in_, in_length, "crypto input") }?;
    let out = unsafe { from_raw_parts(out, out_length, "crypto digest") }?;

    T::hash(provider, CryptoProviderHashInput { function, data }, out)
}

impl<T: CryptoProviderHashCallbacks> CryptoProviderBuilder<T> {
    /// Hash with [`CryptoProviderHashCallbacks`] for the functions in `supports`.
    pub fn with_hash(mut self, supports: &[HashFunction]) -> Self {
        self.hash_supports = supports.to_vec();
        self.hash_callback = callback_trampoline!(
            T = CryptoProviderHashCallbacks,
            context = none,
            args = (
                user_data: *mut c_void,
                function: ffi::DUCKDB_V2_CRYPTO_HASH_FUNCTION,
                in_: *const u8,
                in_length: ffi::idx_t,
                out: *mut u8,
            ),
            exec = hash_callback,
        );
        self
    }
}
