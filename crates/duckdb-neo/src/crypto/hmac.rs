use core::{ffi::c_void, fmt};

use super::{CryptoProviderBuilder, CryptoProviderCallbacks, HashFunction, crypto_builder::USER_DATA};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, from_raw_parts},
    ffi,
};

/// HMACs for a crypto provider, enabled with [`CryptoProviderBuilder::with_hmac`].
pub trait CryptoProviderHmacCallbacks: CryptoProviderCallbacks {
    /// **HMAC:** write the HMAC of the input's data under its key into `out`, which is
    /// [`HashFunction::digest_size`] bytes long.
    fn hmac(&self, input: CryptoProviderHmacInput<'_>, out: &mut [u8]) -> Result<()>;
}

/// What [`CryptoProviderHmacCallbacks::hmac`] works with, valid for the callback.
pub struct CryptoProviderHmacInput<'a> {
    function: HashFunction,
    key: &'a [u8],
    data: &'a [u8],
}

impl<'a> CryptoProviderHmacInput<'a> {
    /// The hash function of the HMAC.
    pub fn function(&self) -> HashFunction {
        self.function
    }

    /// The HMAC key.
    pub fn key(&self) -> &'a [u8] {
        self.key
    }

    /// The bytes to authenticate.
    pub fn data(&self) -> &'a [u8] {
        self.data
    }
}

// Keys, and data such as key material, stay out of logs.
impl fmt::Debug for CryptoProviderHmacInput<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CryptoProviderHmacInput")
            .field("function", &self.function)
            .finish_non_exhaustive()
    }
}

fn hmac_callback<T: CryptoProviderHmacCallbacks>(
    user_data: *mut c_void,
    function: ffi::DUCKDB_V2_CRYPTO_HASH_FUNCTION,
    key: *const u8,
    key_length: ffi::idx_t,
    in_: *const u8,
    in_length: ffi::idx_t,
    out: *mut u8,
) -> Result<()> {
    let function = HashFunction::try_from(function)?;
    let out_length = function.digest_size()? as ffi::idx_t;
    // SAFETY: DuckDB passes the provider's user data, a key, the input and a digest-sized output, valid
    // during the call.
    let provider: &T = unsafe { from_raw_parts(user_data, 1, USER_DATA) }?;
    let key = unsafe { from_raw_parts(key, key_length, "crypto key") }?;
    let data = unsafe { from_raw_parts(in_, in_length, "crypto input") }?;
    let out = unsafe { from_raw_parts(out, out_length, "crypto MAC") }?;

    T::hmac(provider, CryptoProviderHmacInput { function, key, data }, out)
}

impl<T: CryptoProviderHmacCallbacks> CryptoProviderBuilder<T> {
    /// Compute HMACs with [`CryptoProviderHmacCallbacks`] for the functions in `supports`.
    pub fn with_hmac(mut self, supports: &[HashFunction]) -> Self {
        self.hmac_supports = supports.to_vec();
        self.hmac_callback = callback_trampoline!(
            T = CryptoProviderHmacCallbacks,
            context = none,
            args = (
                user_data: *mut c_void,
                function: ffi::DUCKDB_V2_CRYPTO_HASH_FUNCTION,
                key: *const u8,
                key_length: ffi::idx_t,
                in_: *const u8,
                in_length: ffi::idx_t,
                out: *mut u8,
            ),
            exec = hmac_callback,
        );
        self
    }
}
