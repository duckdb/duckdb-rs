use alloc::{boxed::Box, vec, vec::Vec};
use core::{ffi::c_void, fmt, ptr};

use crate::{
    Result,
    builder_helpers::{OpaqueHandle, drop_opaque, from_raw_parts, handle_unwind, register_callback},
    crypto::{CryptoCipherType, CryptoMode, HashFunction},
    error::{Error, check_api_call},
    ffi,
    handles::{CryptoProviderBuilderHandle, CryptoProviderBuilderLink},
    raw::RawExt,
};

pub(super) const USER_DATA: &str = "crypto provider user data";
const STREAM: &str = "crypto stream";

/// Serves the ciphers and random bytes of a crypto provider.
///
/// DuckDB calls the callbacks from any thread, concurrently, but uses each stream from one thread at a time.
/// A stream is created and initialized, updated any number of times, finalized, and then dropped.
/// An error fails the operation that needed the cryptography, after which DuckDB only drops the stream.
pub trait CryptoProviderCallbacks: Send + Sync + 'static {
    /// The state of one cipher stream.
    type Stream: Send + 'static;

    /// **Create:** start a stream of the input's cipher, mode and key.
    /// Every cipher and key length must be supported.
    fn create(&self, input: CryptoProviderCreateInput<'_>) -> Result<Self::Stream>;

    /// **Init:** set the IV and, for AES-GCM, the additional authenticated data, which may be empty.
    /// GCM IVs are 12 bytes, or 16 for databases in the legacy v0 format; CTR IVs are 16 bytes.
    fn init(&self, input: CryptoProviderInitInput<'_>, stream: &mut Self::Stream) -> Result<()>;

    /// **Update:** encrypt or decrypt the next part of the stream in place.
    fn update(&self, stream: &mut Self::Stream, data: &mut [u8]) -> Result<()>;

    /// **Finalize:** for AES-GCM, write the 16-byte tag when encrypting, or fail when it does not match when
    /// decrypting, e.g. with [`Error::invalid_input`]. `tag` is empty for AES-CTR.
    fn finalize(&self, stream: &mut Self::Stream, tag: &mut [u8]) -> Result<()>;

    /// **Random:** fill `out` with cryptographically secure random bytes, e.g. for IVs and salts.
    fn random(&self, out: &mut [u8]) -> Result<()>;
}

/// What [`CryptoProviderCallbacks::create`] works with, valid for the callback.
pub struct CryptoProviderCreateInput<'a> {
    cipher: CryptoCipherType,
    mode: CryptoMode,
    key: &'a [u8],
}

impl<'a> CryptoProviderCreateInput<'a> {
    /// The cipher of the stream.
    pub fn cipher(&self) -> CryptoCipherType {
        self.cipher
    }

    /// Whether the stream encrypts or decrypts.
    pub fn mode(&self) -> CryptoMode {
        self.mode
    }

    /// The key: 16, 24 or 32 bytes for AES-128, AES-192 or AES-256.
    pub fn key(&self) -> &'a [u8] {
        self.key
    }
}

// Keep keys out of logs.
impl fmt::Debug for CryptoProviderCreateInput<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CryptoProviderCreateInput")
            .field("cipher", &self.cipher)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

/// What [`CryptoProviderCallbacks::init`] works with, valid for the callback.
#[derive(Debug)]
pub struct CryptoProviderInitInput<'a> {
    iv: &'a [u8],
    aad: &'a [u8],
}

impl<'a> CryptoProviderInitInput<'a> {
    /// The initialization vector.
    pub fn iv(&self) -> &'a [u8] {
        self.iv
    }

    /// The additional authenticated data, empty for AES-CTR.
    pub fn aad(&self) -> &'a [u8] {
        self.aad
    }
}

fn create_callback<T: CryptoProviderCallbacks>(
    user_data: *mut c_void,
    cipher: ffi::DUCKDB_V2_CRYPTO_CIPHER,
    mode: ffi::DUCKDB_V2_CRYPTO_MODE,
    key: *const u8,
    key_length: ffi::idx_t,
    stream: *mut *mut c_void,
) -> Result<()> {
    // SAFETY: DuckDB passes the provider's user data, a stream slot and a key, all valid during the call.
    let provider: &T = unsafe { from_raw_parts(user_data, 1, USER_DATA) }?;
    let slot: &mut *mut c_void = unsafe { from_raw_parts(stream, 1, "crypto stream slot") }?;
    let key = unsafe { from_raw_parts(key, key_length, "crypto key") }?;

    let input = CryptoProviderCreateInput {
        cipher: cipher.try_into()?,
        mode: mode.try_into()?,
        key,
    };
    let created = T::create(provider, input)?;
    // `destroy_callback` frees the box.
    *slot = Box::into_raw(Box::new(created)).cast();
    Ok(())
}

fn init_callback<T: CryptoProviderCallbacks>(
    user_data: *mut c_void,
    stream: *mut c_void,
    iv: *const u8,
    iv_length: ffi::idx_t,
    aad: *const u8,
    aad_length: ffi::idx_t,
) -> Result<()> {
    // SAFETY: `create_callback` boxed the stream, which DuckDB never uses concurrently, and the buffers
    // are valid during the call.
    let provider: &T = unsafe { from_raw_parts(user_data, 1, USER_DATA) }?;
    let stream = unsafe { from_raw_parts(stream, 1, STREAM) }?;
    let iv = unsafe { from_raw_parts(iv, iv_length, "crypto IV") }?;
    let aad = unsafe { from_raw_parts(aad, aad_length, "crypto AAD") }?;

    T::init(provider, CryptoProviderInitInput { iv, aad }, stream)
}

fn update_callback<T: CryptoProviderCallbacks>(
    user_data: *mut c_void,
    stream: *mut c_void,
    in_: *const u8,
    in_length: ffi::idx_t,
    out: *mut u8,
    out_capacity: ffi::idx_t,
    out_length: *mut ffi::idx_t,
) -> Result<()> {
    if out_capacity < in_length {
        return Err(Error::invalid_parameter(
            "crypto output buffer is smaller than the input",
        ));
    }
    if in_length > 0 && (in_.is_null() || out.is_null()) {
        return Err(Error::internal("crypto callback received a NULL buffer"));
    }
    // DuckDB mostly encrypts in place; otherwise move the input to the output, which may overlap it.
    if in_length > 0 && in_ != out.cast_const() {
        // SAFETY: both buffers hold at least `in_length` bytes, and `copy` allows them to overlap.
        unsafe { ptr::copy(in_, out, in_length as usize) };
    }

    // SAFETY: as in `init_callback`; the input is no longer read once it is in `out`.
    let provider: &T = unsafe { from_raw_parts(user_data, 1, USER_DATA) }?;
    let stream = unsafe { from_raw_parts(stream, 1, STREAM) }?;
    let data = unsafe { from_raw_parts(out, in_length, "crypto output") }?;
    let out_length: &mut ffi::idx_t = unsafe { from_raw_parts(out_length, 1, "crypto output length") }?;

    T::update(provider, stream, data)?;
    *out_length = in_length;
    Ok(())
}

fn finalize_callback<T: CryptoProviderCallbacks>(
    user_data: *mut c_void,
    stream: *mut c_void,
    tag: *mut u8,
    tag_length: ffi::idx_t,
) -> Result<()> {
    // SAFETY: as in `init_callback`.
    let provider: &T = unsafe { from_raw_parts(user_data, 1, USER_DATA) }?;
    let stream = unsafe { from_raw_parts(stream, 1, STREAM) }?;
    let tag = unsafe { from_raw_parts(tag, tag_length, "crypto tag") }?;

    T::finalize(provider, stream, tag)
}

unsafe extern "C" fn destroy_callback<T: CryptoProviderCallbacks>(_user_data: *mut c_void, stream: *mut c_void) {
    // A panic while dropping has no error to be reported on, but must not unwind into DuckDB.
    handle_unwind(
        || {
            // SAFETY: `create_callback` boxed a `T::Stream`, and DuckDB destroys each stream once.
            unsafe { drop_opaque::<T::Stream>(stream) };
            Ok(())
        },
        ptr::null_mut(),
    );
}

fn random_callback<T: CryptoProviderCallbacks>(user_data: *mut c_void, out: *mut u8, length: ffi::idx_t) -> Result<()> {
    // SAFETY: DuckDB passes the provider's user data and a buffer of `length` bytes, valid during the call.
    let provider: &T = unsafe { from_raw_parts(user_data, 1, USER_DATA) }?;
    let out = unsafe { from_raw_parts(out, length, "crypto output") }?;

    T::random(provider, out)
}

/// Builds a crypto provider and registers it on an instance.
///
/// Registration fails when the instance already has a provider, e.g. when httpfs is loaded.
/// The `force_mbedtls_unsafe` setting still overrides a registered provider.
#[derive(Debug)]
pub struct CryptoProviderBuilder<T: CryptoProviderCallbacks> {
    user_data: OpaqueHandle<T>,
    pub(super) hash_callback: ffi::duckdb_v2_crypto_provider_hash_callback_fn,
    pub(super) hash_supports: Vec<HashFunction>,
    pub(super) hmac_callback: ffi::duckdb_v2_crypto_provider_hmac_callback_fn,
    pub(super) hmac_supports: Vec<HashFunction>,
}

impl<T: CryptoProviderCallbacks> CryptoProviderBuilder<T> {
    /// Create a builder that serves the ciphers and random bytes with `implementation`.
    pub fn new(implementation: T) -> Self {
        CryptoProviderBuilder {
            user_data: OpaqueHandle::new(implementation),
            hash_callback: None,
            hash_supports: vec![],
            hmac_callback: None,
            hmac_supports: vec![],
        }
    }

    fn build(&self, handle: &CryptoProviderBuilderHandle) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_crypto_provider_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        register_callback!(
            T = CryptoProviderCallbacks,
            cb = ffi::duckdb_v2_crypto_provider_set_cipher_create_callback,
            handle = handle.raw(),
            context = none,
            args = (
                user_data: *mut c_void,
                cipher: ffi::DUCKDB_V2_CRYPTO_CIPHER,
                mode: ffi::DUCKDB_V2_CRYPTO_MODE,
                key: *const u8,
                key_length: ffi::idx_t,
                stream: *mut *mut c_void,
            ),
            exec = create_callback,
        )?;

        register_callback!(
            T = CryptoProviderCallbacks,
            cb = ffi::duckdb_v2_crypto_provider_set_cipher_init_callback,
            handle = handle.raw(),
            context = none,
            args = (
                user_data: *mut c_void,
                stream: *mut c_void,
                iv: *const u8,
                iv_length: ffi::idx_t,
                aad: *const u8,
                aad_length: ffi::idx_t,
            ),
            exec = init_callback,
        )?;

        register_callback!(
            T = CryptoProviderCallbacks,
            cb = ffi::duckdb_v2_crypto_provider_set_cipher_update_callback,
            handle = handle.raw(),
            context = none,
            args = (
                user_data: *mut c_void,
                stream: *mut c_void,
                in_: *const u8,
                in_length: ffi::idx_t,
                out: *mut u8,
                out_capacity: ffi::idx_t,
                out_length: *mut ffi::idx_t,
            ),
            exec = update_callback,
        )?;

        register_callback!(
            T = CryptoProviderCallbacks,
            cb = ffi::duckdb_v2_crypto_provider_set_cipher_finalize_callback,
            handle = handle.raw(),
            context = none,
            args = (
                user_data: *mut c_void,
                stream: *mut c_void,
                tag: *mut u8,
                tag_length: ffi::idx_t,
            ),
            exec = finalize_callback,
        )?;

        check_api_call!(
            ffi::duckdb_v2_crypto_provider_set_cipher_destroy_callback,
            handle.raw(),
            Some(destroy_callback::<T>)
        )?;

        register_callback!(
            T = CryptoProviderCallbacks,
            cb = ffi::duckdb_v2_crypto_provider_set_random_callback,
            handle = handle.raw(),
            context = none,
            args = (
                user_data: *mut c_void,
                out: *mut u8,
                length: ffi::idx_t,
            ),
            exec = random_callback,
        )?;

        if self.hash_callback.is_some() {
            let functions: Vec<ffi::DUCKDB_V2_CRYPTO_HASH_FUNCTION> =
                self.hash_supports.iter().map(|&function| function.into()).collect();
            check_api_call!(
                ffi::duckdb_v2_crypto_provider_set_hash_callback,
                handle.raw(),
                self.hash_callback,
                functions.as_ptr(),
                functions.len() as ffi::idx_t
            )?;
        }

        if self.hmac_callback.is_some() {
            let functions: Vec<ffi::DUCKDB_V2_CRYPTO_HASH_FUNCTION> =
                self.hmac_supports.iter().map(|&function| function.into()).collect();
            check_api_call!(
                ffi::duckdb_v2_crypto_provider_set_hmac_callback,
                handle.raw(),
                self.hmac_callback,
                functions.as_ptr(),
                functions.len() as ffi::idx_t
            )?;
        }

        Ok(())
    }

    /// Register the provider as the crypto provider of the instance, for the instance's lifetime.
    #[allow(private_bounds)] // Keep the handle factory private.
    pub fn register<C: CryptoProviderBuilderLink>(self, link: &C) -> Result<()> {
        let handle = link.create_crypto_provider_handle()?;
        self.build(&handle)?;
        link.register_crypto_provider_handle(handle)
    }
}
