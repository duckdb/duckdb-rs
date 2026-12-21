use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use crate::{
    Parameters, Result,
    connection::Connection,
    environment::{Environment, StorageLocation},
    error::{DuckDBError, Error},
    instance::{AttachBuilder, Instance, InstanceBuilder},
};

use super::*;

const KEY: [u8; 16] = [0x42; 16];

/// What [`XorProvider`] saw, shared with the test as the instance owns the provider.
#[derive(Debug, Default)]
struct Stats {
    creates: AtomicUsize,
    drops: AtomicUsize,
    hash_calls: AtomicUsize,
    hmac_calls: AtomicUsize,
    random_calls: AtomicUsize,
    streams: Mutex<Vec<(CryptoCipherType, CryptoMode)>>,
    iv_lengths: Mutex<Vec<usize>>,
    aad_lengths: Mutex<Vec<usize>>,
    fail_init: AtomicBool,
    panic_update: AtomicBool,
    provider_dropped: AtomicBool,
}

/// A toy cipher that XORs with the first key and IV bytes, so results are recognizable.
struct XorProvider(Arc<Stats>);

impl Drop for XorProvider {
    fn drop(&mut self) {
        self.0.provider_dropped.store(true, Ordering::SeqCst);
    }
}

struct XorStream {
    mode: CryptoMode,
    mask: u8,
    stats: Arc<Stats>,
}

impl Drop for XorStream {
    fn drop(&mut self) {
        self.stats.drops.fetch_add(1, Ordering::SeqCst);
    }
}

impl CryptoProviderCallbacks for XorProvider {
    type Stream = XorStream;

    fn create(&self, input: CryptoProviderCreateInput<'_>) -> Result<XorStream> {
        self.0.creates.fetch_add(1, Ordering::SeqCst);
        self.0.streams.lock().unwrap().push((input.cipher(), input.mode()));
        Ok(XorStream {
            mode: input.mode(),
            mask: input.key()[0],
            stats: self.0.clone(),
        })
    }

    fn init(&self, input: CryptoProviderInitInput<'_>, stream: &mut XorStream) -> Result<()> {
        self.0.iv_lengths.lock().unwrap().push(input.iv().len());
        self.0.aad_lengths.lock().unwrap().push(input.aad().len());
        if self.0.fail_init.load(Ordering::SeqCst) {
            return Err(Error::invalid_input("init failed"));
        }
        stream.mask ^= input.iv()[0];
        Ok(())
    }

    fn update(&self, stream: &mut XorStream, data: &mut [u8]) -> Result<()> {
        if self.0.panic_update.load(Ordering::SeqCst) {
            panic!("update panicked");
        }
        data.iter_mut().for_each(|byte| *byte ^= stream.mask);
        Ok(())
    }

    fn finalize(&self, stream: &mut XorStream, tag: &mut [u8]) -> Result<()> {
        match stream.mode {
            CryptoMode::Encrypt => tag.fill(0xAB),
            CryptoMode::Decrypt if tag.iter().any(|&byte| byte != 0xAB) => {
                return Err(Error::invalid_input("tag mismatch"));
            }
            CryptoMode::Decrypt => {}
        }
        Ok(())
    }

    fn random(&self, out: &mut [u8]) -> Result<()> {
        self.0.random_calls.fetch_add(1, Ordering::SeqCst);
        out.fill(0x5A);
        Ok(())
    }
}

impl CryptoProviderHashCallbacks for XorProvider {
    fn hash(&self, input: CryptoProviderHashInput<'_>, out: &mut [u8]) -> Result<()> {
        assert_eq!(out.len(), input.function().digest_size().unwrap());
        self.0.hash_calls.fetch_add(1, Ordering::SeqCst);
        out.fill(0x11);
        Ok(())
    }
}

impl CryptoProviderHmacCallbacks for XorProvider {
    fn hmac(&self, input: CryptoProviderHmacInput<'_>, out: &mut [u8]) -> Result<()> {
        assert_eq!(out.len(), input.function().digest_size().unwrap());
        assert_eq!(input.key(), b"k");
        assert_eq!(input.data(), b"data");
        self.0.hmac_calls.fetch_add(1, Ordering::SeqCst);
        out.fill(0x22);
        Ok(())
    }
}

/// An instance without autoloaded extensions: probing its crypto provider would otherwise install and
/// load httpfs, whose provider takes the slot. A linked httpfs takes it at startup regardless.
pub(super) fn open_instance(env: &Environment) -> Result<Instance> {
    let instance = InstanceBuilder::new()
        .option("autoinstall_known_extensions", "false")
        .option("autoload_known_extensions", "false")
        .build(env)?;
    instance.attach(AttachBuilder::new(StorageLocation::InMemory).make_default())?;
    Ok(instance)
}

/// An instance with an [`XorProvider`].
fn setup() -> Result<(Environment, Instance, Arc<Stats>)> {
    let env = Environment::new()?;
    let instance = open_instance(&env)?;
    let stats = Arc::new(Stats::default());
    CryptoProviderBuilder::new(XorProvider(stats.clone()))
        .with_hash(&[HashFunction::Sha256])
        .with_hmac(&[HashFunction::Sha1])
        .register(&instance)?;
    Ok((env, instance, stats))
}

/// Runs `input` through any cipher, in two parts so the stream is continued.
fn apply(cipher: &mut impl Cipher, input: &[u8]) -> Result<Vec<u8>> {
    let mut output = vec![0; input.len()];
    let (first_in, second_in) = input.split_at(input.len() / 2);
    let (first_out, second_out) = output.split_at_mut(input.len() / 2);
    cipher.update(first_in, first_out)?;
    cipher.update(second_in, second_out)?;
    Ok(output)
}

fn query_string(conn: &Connection, sql: &str) -> Result<Option<String>> {
    let mut result = conn.query(sql, Parameters::None)?;
    let chunk = result.next_chunk()?.expect("expected a result chunk");
    Ok(chunk.get_vector_at::<String>(0)?.reader()?.get(0)?.map(str::to_owned))
}

#[test]
#[cfg_attr(
    feature = "bundled-cmake-httpfs",
    ignore = "linked httpfs registers its own crypto provider"
)]
fn test_gcm_round_trip() -> Result<()> {
    let (_env, instance, stats) = setup()?;
    let iv = [5_u8; 12];
    let plaintext = b"hello crypto provider";

    let mut encrypt = AesGcm::<Encrypt>::new(&instance, &KEY, &iv, b"aad")?;
    let ciphertext = apply(&mut encrypt, plaintext)?;
    let tag = encrypt.finalize()?;
    assert_eq!(ciphertext[0], b'h' ^ 0x42 ^ 5);
    assert_eq!(tag, [0xAB; 16]);

    let mut decrypt = AesGcm::<Decrypt>::new(&instance, &KEY, &iv, b"aad")?;
    assert_eq!(apply(&mut decrypt, &ciphertext)?, plaintext);
    decrypt.finalize(&tag)?;

    assert_eq!(stats.creates.load(Ordering::SeqCst), 2);
    assert_eq!(stats.drops.load(Ordering::SeqCst), 2);
    assert_eq!(*stats.iv_lengths.lock().unwrap(), [12, 12]);
    assert_eq!(*stats.aad_lengths.lock().unwrap(), [3, 3]);
    assert_eq!(
        *stats.streams.lock().unwrap(),
        [
            (CryptoCipherType::AesGcm, CryptoMode::Encrypt),
            (CryptoCipherType::AesGcm, CryptoMode::Decrypt)
        ]
    );
    Ok(())
}

#[test]
#[cfg_attr(
    feature = "bundled-cmake-httpfs",
    ignore = "linked httpfs registers its own crypto provider"
)]
fn test_ctr_has_no_tag() -> Result<()> {
    let (_env, instance, stats) = setup()?;
    let iv = [3_u8; 16];

    let mut encrypt = AesCtr::<Encrypt>::new(&instance, &KEY, &iv)?;
    let ciphertext = apply(&mut encrypt, b"counter")?;
    encrypt.finalize()?;

    let mut decrypt = AesCtr::<Decrypt>::new(&instance, &KEY, &iv)?;
    assert_eq!(apply(&mut decrypt, &ciphertext)?, b"counter");
    decrypt.finalize()?;

    assert_eq!(*stats.iv_lengths.lock().unwrap(), [16, 16]);
    assert_eq!(*stats.aad_lengths.lock().unwrap(), [0, 0]);
    assert_eq!(
        *stats.streams.lock().unwrap(),
        [
            (CryptoCipherType::AesCtr, CryptoMode::Encrypt),
            (CryptoCipherType::AesCtr, CryptoMode::Decrypt)
        ]
    );
    Ok(())
}

#[test]
#[cfg_attr(
    feature = "bundled-cmake-httpfs",
    ignore = "linked httpfs registers its own crypto provider"
)]
fn test_raw_cipher_reaches_provider() -> Result<()> {
    let (_env, instance, stats) = setup()?;

    // The raw cipher can pass sizes the typed ones rule out; DuckDB rejects them before the provider
    // creates a stream, which only happens on init.
    let mut raw = CryptoCipher::create(&instance, CryptoCipherType::AesGcm, CryptoMode::Encrypt, KEY)?;
    assert!(raw.init([5_u8; 11], b"").is_err());
    drop(raw);
    assert_eq!(stats.creates.load(Ordering::SeqCst), 0);

    let mut raw = CryptoCipher::create(&instance, CryptoCipherType::AesGcm, CryptoMode::Encrypt, KEY)?;
    raw.init([5_u8; 12], b"")?;
    assert_eq!(apply(&mut raw, b"hi")?, [b'h' ^ 0x42 ^ 5, b'i' ^ 0x42 ^ 5]);
    let mut tag = [0_u8; 16];
    raw.finalize(&mut tag)?;
    assert_eq!(tag, [0xAB; 16]);
    drop(raw);

    assert_eq!(stats.creates.load(Ordering::SeqCst), 1);
    assert_eq!(stats.drops.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
#[cfg_attr(
    feature = "bundled-cmake-httpfs",
    ignore = "linked httpfs registers its own crypto provider"
)]
fn test_callback_errors_and_panics_surface() -> Result<()> {
    let (_env, instance, stats) = setup()?;
    let iv = [5_u8; 12];

    let mut decrypt = AesGcm::<Decrypt>::new(&instance, &KEY, &iv, &[])?;
    apply(&mut decrypt, b"data")?;
    let error = decrypt.finalize(&[0; 16]).unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert!(error.message.contains("tag mismatch"), "{}", error.message);

    // A failing init still drops the stream that create made.
    stats.fail_init.store(true, Ordering::SeqCst);
    let error = AesGcm::<Encrypt>::new(&instance, &KEY, &iv, &[]).unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert!(error.message.contains("init failed"), "{}", error.message);
    stats.fail_init.store(false, Ordering::SeqCst);

    stats.panic_update.store(true, Ordering::SeqCst);
    let mut encrypt = AesGcm::<Encrypt>::new(&instance, &KEY, &iv, &[])?;
    let error = apply(&mut encrypt, b"data").unwrap_err();
    assert_eq!(error.code, DuckDBError::RuntimeInternal);
    assert!(error.message.contains("update panicked"), "{}", error.message);
    drop(encrypt);

    assert_eq!(stats.creates.load(Ordering::SeqCst), 3);
    assert_eq!(stats.drops.load(Ordering::SeqCst), 3);
    Ok(())
}

#[test]
#[cfg_attr(
    feature = "bundled-cmake-httpfs",
    ignore = "linked httpfs registers its own crypto provider"
)]
fn test_hash_hmac_and_random() -> Result<()> {
    let (_env, instance, stats) = setup()?;

    // Declared functions go to the provider, the others to the built-in implementation.
    assert_eq!(instance.crypto().hash(HashFunction::Sha256, b"abc")?, [0x11; 32]);
    assert_eq!(instance.crypto().hash(HashFunction::Sha256, &[])?, [0x11; 32]);
    assert_eq!(
        instance.crypto().hash(HashFunction::Md5, b"abc")?,
        [
            0x90, 0x01, 0x50, 0x98, 0x3c, 0xd2, 0x4f, 0xb0, 0xd6, 0x96, 0x3f, 0x7d, 0x28, 0xe1, 0x7f, 0x72
        ]
    );
    assert_eq!(stats.hash_calls.load(Ordering::SeqCst), 2);

    assert_eq!(instance.crypto().hmac(HashFunction::Sha1, b"k", b"data")?, [0x22; 20]);
    assert_eq!(instance.crypto().hmac(HashFunction::Sha256, b"k", b"data")?.len(), 32);
    assert_eq!(stats.hmac_calls.load(Ordering::SeqCst), 1);

    assert_eq!(instance.crypto().random_bytes(8)?, [0x5A; 8]);
    assert_eq!(stats.random_calls.load(Ordering::SeqCst), 1);

    // SQL hashes through the provider as well.
    let conn = instance.connect()?;
    assert_eq!(query_string(&conn, "SELECT sha256('abc')")?, Some("11".repeat(32)));
    assert_eq!(stats.hash_calls.load(Ordering::SeqCst), 3);
    Ok(())
}

#[test]
#[cfg_attr(
    feature = "bundled-cmake-httpfs",
    ignore = "linked httpfs registers its own crypto provider"
)]
fn test_encrypted_database_round_trip() -> Result<()> {
    let (_env, instance, stats) = setup()?;
    let conn = instance.connect()?;
    let dir = tempfile::tempdir().unwrap();

    for cipher in ["GCM", "CTR"] {
        let path = dir.path().join(format!("encrypted_{cipher}.db"));
        let attach = format!(
            "ATTACH '{}' AS enc (ENCRYPTION_KEY 'secret', ENCRYPTION_CIPHER '{cipher}')",
            path.display()
        );
        let random_calls = stats.random_calls.load(Ordering::SeqCst);
        conn.execute(attach.as_str(), Parameters::None)?;
        conn.execute(
            "CREATE TABLE enc.t AS SELECT range i FROM range(1000)",
            Parameters::None,
        )?;
        conn.execute("CHECKPOINT enc", Parameters::None)?;
        conn.execute("DETACH enc", Parameters::None)?;
        assert!(stats.random_calls.load(Ordering::SeqCst) > random_calls);

        conn.execute(attach.as_str(), Parameters::None)?;
        assert_eq!(
            query_string(&conn, "SELECT sum(i)::VARCHAR FROM enc.t")?.as_deref(),
            Some("499500")
        );
        conn.execute("DETACH enc", Parameters::None)?;
    }

    let streams = stats.streams.lock().unwrap();
    for cipher in [CryptoCipherType::AesGcm, CryptoCipherType::AesCtr] {
        for mode in [CryptoMode::Encrypt, CryptoMode::Decrypt] {
            assert!(streams.contains(&(cipher, mode)), "{cipher:?} {mode:?} unused");
        }
    }
    Ok(())
}

#[test]
#[cfg_attr(
    feature = "bundled-cmake-httpfs",
    ignore = "linked httpfs registers its own crypto provider"
)]
fn test_registration_rules() -> Result<()> {
    let (_env, instance, stats) = setup()?;

    // Only one provider can be registered; the rejected one is dropped with its handle.
    let rejected = Arc::new(Stats::default());
    assert!(
        CryptoProviderBuilder::new(XorProvider(rejected.clone()))
            .register(&instance)
            .is_err()
    );
    assert!(rejected.provider_dropped.load(Ordering::SeqCst));

    // Without `with_hash`, hashing falls back to the built-in implementation.
    let env = Environment::new()?;
    let other = open_instance(&env)?;
    let plain = Arc::new(Stats::default());
    CryptoProviderBuilder::new(XorProvider(plain.clone())).register(&other)?;
    assert_eq!(
        other.crypto().hash(HashFunction::Sha256, b"abc")?[..4],
        [0xba, 0x78, 0x16, 0xbf]
    );
    assert_eq!(plain.hash_calls.load(Ordering::SeqCst), 0);

    // The registered provider lives as long as its instance.
    drop(other);
    assert!(plain.provider_dropped.load(Ordering::SeqCst));
    assert!(!stats.provider_dropped.load(Ordering::SeqCst));
    Ok(())
}

#[test]
#[cfg(feature = "bundled-cmake-httpfs")]
fn test_linked_httpfs_takes_the_provider_slot() -> Result<()> {
    let env = Environment::new()?;
    let instance = open_instance(&env)?;
    let rejected = Arc::new(Stats::default());
    let error = CryptoProviderBuilder::new(XorProvider(rejected.clone()))
        .register(&instance)
        .unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert!(error.message.contains("already registered"), "{}", error.message);
    assert!(rejected.provider_dropped.load(Ordering::SeqCst));

    // Its provider is secure, so encrypting needs no opt-in.
    assert_eq!(instance.crypto().random_bytes(16)?.len(), 16);
    let mut encrypt = AesGcm::<Encrypt>::new(&instance, &KEY, &[5; 12], &[])?;
    apply(&mut encrypt, b"data")?;
    encrypt.finalize()?;
    Ok(())
}

const HASH_FUNCTIONS: [HashFunction; 3] = [HashFunction::Md5, HashFunction::Sha1, HashFunction::Sha256];

#[test]
fn test_hash_digest_size() -> Result<()> {
    let sizes = HASH_FUNCTIONS
        .into_iter()
        .map(HashFunction::digest_size)
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(sizes, [16, 20, 32]);
    Ok(())
}

#[test]
fn test_built_in_support() -> Result<()> {
    let env = Environment::new()?;
    let instance = open_instance(&env)?;
    for function in HASH_FUNCTIONS {
        assert!(instance.crypto().supports_hash(function)?, "{function:?}");
        assert_eq!(
            instance.crypto().supports_hmac(function)?,
            function == HashFunction::Sha256,
            "{function:?}"
        );
    }
    Ok(())
}

#[test]
#[cfg_attr(
    feature = "bundled-cmake-httpfs",
    ignore = "linked httpfs registers its own crypto provider"
)]
fn test_provider_adds_support() -> Result<()> {
    let (_env, instance, _stats) = setup()?;
    // The provider serves HMAC-SHA1, the built-in fallback HMAC-SHA256.
    assert!(instance.crypto().supports_hmac(HashFunction::Sha1)?);
    assert!(instance.crypto().supports_hmac(HashFunction::Sha256)?);
    assert!(!instance.crypto().supports_hmac(HashFunction::Md5)?);
    for function in HASH_FUNCTIONS {
        assert!(instance.crypto().supports_hash(function)?, "{function:?}");
    }

    // A provider without `with_hmac` adds nothing.
    let env = Environment::new()?;
    let other = open_instance(&env)?;
    CryptoProviderBuilder::new(XorProvider(Arc::default())).register(&other)?;
    assert!(!other.crypto().supports_hmac(HashFunction::Sha1)?);
    Ok(())
}
