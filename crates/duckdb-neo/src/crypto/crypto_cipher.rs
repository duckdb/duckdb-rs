use alloc::format;
use core::marker::PhantomData;

use crate::raw::RawExt;
use crate::{
    Result,
    crypto::{CryptoCipherType, CryptoMode},
    error::{Error, check_api_call},
    ffi,
    instance::Instance,
};
use duckdb_loadable_macros::{AsRaw, DropHandle, FromRaw};

/// A stream cipher that encrypts or decrypts data one part at a time.
pub trait Cipher {
    /// Encrypt or decrypt the next part of the stream from `input` into `output`, which must be as long.
    fn update(&mut self, input: &[u8], output: &mut [u8]) -> Result<()>;
}

mod sealed {
    pub trait Sealed {}
}

/// An AES key: 16, 24 or 32 bytes for AES-128, AES-192 or AES-256.
pub trait AesKey: AsRef<[u8]> + sealed::Sealed {}

impl sealed::Sealed for [u8; 16] {}
impl sealed::Sealed for [u8; 24] {}
impl sealed::Sealed for [u8; 32] {}
impl AesKey for [u8; 16] {}
impl AesKey for [u8; 24] {}
impl AesKey for [u8; 32] {}

/// The direction of a typed cipher: [`Encrypt`] or [`Decrypt`].
pub trait CipherDirection: sealed::Sealed {
    const MODE: CryptoMode;
}

/// Marks a cipher that encrypts.
#[derive(Debug, Clone, Copy)]
pub struct Encrypt;

/// Marks a cipher that decrypts.
#[derive(Debug, Clone, Copy)]
pub struct Decrypt;

impl sealed::Sealed for Encrypt {}
impl sealed::Sealed for Decrypt {}

impl CipherDirection for Encrypt {
    const MODE: CryptoMode = CryptoMode::Encrypt;
}

impl CipherDirection for Decrypt {
    const MODE: CryptoMode = CryptoMode::Decrypt;
}

/// A cipher stream on an instance's crypto provider, with the checks of the C API left to runtime.
///
/// Prefer [`AesGcm`] and [`AesCtr`], which check IV, AAD and tag sizes at compile time.
/// Encrypting needs a provider DuckDB considers secure; decrypting does not.
#[derive(Debug, AsRaw, FromRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_crypto_cipher_destroy)]
pub struct CryptoCipher {
    pub(crate) handle: ffi::duckdb_v2_crypto_cipher_handle,
}

// SAFETY: a cipher is not tied to the thread that created it, and `&mut self` rules out concurrent use.
unsafe impl Send for CryptoCipher {}

impl CryptoCipher {
    /// Create a cipher with `key`, which must be 16, 24 or 32 bytes long; [`init`](Self::init) it before use.
    pub fn create(
        instance: &Instance,
        cipher: CryptoCipherType,
        mode: CryptoMode,
        key: impl AsRef<[u8]>,
    ) -> Result<Self> {
        let key = key.as_ref();
        check_api_call!(
            ffi::duckdb_v2_crypto_cipher_create,
            instance.raw(),
            cipher.into(),
            mode.into(),
            key.as_ptr(),
            key.len() as ffi::idx_t,
            RET
        )
        .map(|handle| CryptoCipher { handle })
    }

    /// Start the stream, once. AES-GCM takes a 12-byte IV and optional AAD, AES-CTR a 16-byte IV and no AAD.
    pub fn init(&mut self, iv: impl AsRef<[u8]>, aad: impl AsRef<[u8]>) -> Result<()> {
        let (iv, aad) = (iv.as_ref(), aad.as_ref());
        let aad_ptr = if aad.is_empty() {
            core::ptr::null()
        } else {
            aad.as_ptr()
        };
        check_api_call!(
            ffi::duckdb_v2_crypto_cipher_init,
            self.raw(),
            iv.as_ptr(),
            iv.len() as ffi::idx_t,
            aad_ptr,
            aad.len() as ffi::idx_t
        )
    }

    /// Complete the stream. AES-GCM writes the 16-byte tag into `tag` when encrypting and verifies it when
    /// decrypting; AES-CTR takes an empty `tag`.
    pub fn finalize(&mut self, tag: &mut [u8]) -> Result<()> {
        let tag_ptr = if tag.is_empty() {
            core::ptr::null_mut()
        } else {
            tag.as_mut_ptr()
        };
        check_api_call!(
            ffi::duckdb_v2_crypto_cipher_finalize,
            self.raw(),
            tag_ptr,
            tag.len() as ffi::idx_t
        )
    }
}

impl Cipher for CryptoCipher {
    fn update(&mut self, input: &[u8], output: &mut [u8]) -> Result<()> {
        if output.len() != input.len() {
            return Err(Error::invalid_parameter(format!(
                "cipher output is {} bytes, but the input is {}",
                output.len(),
                input.len()
            )));
        }
        let written: ffi::idx_t = check_api_call!(
            ffi::duckdb_v2_crypto_cipher_update,
            self.raw(),
            input.as_ptr(),
            input.len() as ffi::idx_t,
            output.as_mut_ptr(),
            output.len() as ffi::idx_t,
            RET
        )?;
        // Finalizing outputs nothing, so a stream that holds back bytes would lose them.
        if written as usize != input.len() {
            return Err(Error::api_error(format!(
                "cipher wrote {written} of {} bytes",
                input.len()
            )));
        }
        Ok(())
    }
}

/// An AES-GCM stream: a 12-byte IV, optional additional authenticated data and a 16-byte authentication tag.
///
/// When decrypting, the plaintext must not be trusted before `finalize` verifies the tag.
#[derive(Debug)]
pub struct AesGcm<M: CipherDirection> {
    raw: CryptoCipher,
    _direction: PhantomData<M>,
}

impl<M: CipherDirection> AesGcm<M> {
    /// Start a stream with `key`, `iv` and the additional authenticated data `aad`, which may be empty.
    /// Never reuse an IV with the same key.
    pub fn new(instance: &Instance, key: &impl AesKey, iv: &[u8; 12], aad: &[u8]) -> Result<Self> {
        let mut raw = CryptoCipher::create(instance, CryptoCipherType::AesGcm, M::MODE, key)?;
        raw.init(iv, aad)?;
        Ok(AesGcm {
            raw,
            _direction: PhantomData,
        })
    }
}

impl AesGcm<Encrypt> {
    /// Complete the stream and return its authentication tag.
    pub fn finalize(mut self) -> Result<[u8; 16]> {
        let mut tag = [0; 16];
        self.raw.finalize(&mut tag)?;
        Ok(tag)
    }
}

impl AesGcm<Decrypt> {
    /// Complete the stream, failing when `tag` does not authenticate the data.
    pub fn finalize(mut self, tag: &[u8; 16]) -> Result<()> {
        let mut tag = *tag;
        self.raw.finalize(&mut tag)
    }
}

impl<M: CipherDirection> Cipher for AesGcm<M> {
    fn update(&mut self, input: &[u8], output: &mut [u8]) -> Result<()> {
        self.raw.update(input, output)
    }
}

/// An AES-CTR stream: a 16-byte IV, the initial counter block, and no authentication.
#[derive(Debug)]
pub struct AesCtr<M: CipherDirection> {
    raw: CryptoCipher,
    _direction: PhantomData<M>,
}

impl<M: CipherDirection> AesCtr<M> {
    /// Start a stream with `key` and `iv`. Never reuse an IV with the same key.
    pub fn new(instance: &Instance, key: &impl AesKey, iv: &[u8; 16]) -> Result<Self> {
        let mut raw = CryptoCipher::create(instance, CryptoCipherType::AesCtr, M::MODE, key)?;
        raw.init(iv, b"")?;
        Ok(AesCtr {
            raw,
            _direction: PhantomData,
        })
    }

    /// Complete the stream.
    pub fn finalize(mut self) -> Result<()> {
        self.raw.finalize(&mut [])
    }
}

impl<M: CipherDirection> Cipher for AesCtr<M> {
    fn update(&mut self, input: &[u8], output: &mut [u8]) -> Result<()> {
        self.raw.update(input, output)
    }
}
