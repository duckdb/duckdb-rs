use crate::{
    Parameters, Result,
    crypto::{
        AesCtr, AesGcm, Cipher, CryptoCipher, CryptoCipherType, CryptoMode, Decrypt, Encrypt, tests::open_instance,
    },
    environment::Environment,
    error::{DuckDBError, check_api_call},
    ffi,
    instance::Instance,
    raw::RawExt,
};

fn unhex<const N: usize>(hex: &str) -> [u8; N] {
    let mut bytes = [0; N];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap();
    }
    bytes
}

/// An instance whose built-in provider may encrypt, as tests run without a secure one.
fn setup() -> Result<(Environment, Instance)> {
    let env = Environment::new()?;
    let instance = open_instance(&env)?;
    instance
        .connect()?
        .execute("SET force_mbedtls_unsafe = true", Parameters::None)?;
    Ok((env, instance))
}

/// Runs `input` through any cipher in parts of `chunk` bytes.
fn apply(cipher: &mut impl Cipher, input: &[u8], chunk: usize) -> Result<Vec<u8>> {
    let mut output = vec![0; input.len()];
    for (input, output) in input.chunks(chunk).zip(output.chunks_mut(chunk)) {
        cipher.update(input, output)?;
    }
    Ok(output)
}

#[test]
fn test_ciphers_are_send() {
    fn assert_send<T: Send>() {}
    assert_send::<CryptoCipher>();
    assert_send::<AesGcm<Encrypt>>();
    assert_send::<AesCtr<Decrypt>>();
}

#[test]
fn test_aes_gcm_known_answer() -> Result<()> {
    let (_env, instance) = setup()?;
    // Test case 2 of the GCM specification.
    let key = [0; 16];
    let iv = [0; 12];
    let plaintext = [0; 16];

    let mut encrypt = AesGcm::<Encrypt>::new(&instance, &key, &iv, &[])?;
    let ciphertext = apply(&mut encrypt, &plaintext, 16)?;
    let tag = encrypt.finalize()?;
    assert_eq!(ciphertext, unhex::<16>("0388dace60b6a392f328c2b971b2fe78"));
    assert_eq!(tag, unhex::<16>("ab6e47d42cec13bdf53a67b21257bddf"));

    let mut decrypt = AesGcm::<Decrypt>::new(&instance, &key, &iv, &[])?;
    assert_eq!(apply(&mut decrypt, &ciphertext, 16)?, plaintext);
    decrypt.finalize(&tag)
}

#[test]
fn test_aes_gcm_authenticates() -> Result<()> {
    let (_env, instance) = setup()?;
    let key = [0x24; 32];
    let iv = [7; 12];
    let plaintext = b"the quick brown fox jumps over the lazy dog";

    let mut encrypt = AesGcm::<Encrypt>::new(&instance, &key, &iv, b"header")?;
    let ciphertext = apply(&mut encrypt, plaintext, 10)?;
    let tag = encrypt.finalize()?;

    let decrypt = |aad: &[u8], tag: &[u8; 16]| -> Result<Vec<u8>> {
        let mut decrypt = AesGcm::<Decrypt>::new(&instance, &key, &iv, aad)?;
        let decrypted = apply(&mut decrypt, &ciphertext, 7)?;
        decrypt.finalize(tag)?;
        Ok(decrypted)
    };
    assert_eq!(decrypt(b"header", &tag)?, plaintext);

    let mut tampered = tag;
    tampered[0] ^= 1;
    assert!(decrypt(b"header", &tampered).is_err());
    assert!(decrypt(b"other!", &tag).is_err());
    Ok(())
}

#[test]
fn test_aes_ctr_known_answer() -> Result<()> {
    let (_env, instance) = setup()?;
    // F.5.1 of NIST SP 800-38A.
    let key = unhex::<16>("2b7e151628aed2a6abf7158809cf4f3c");
    let iv = unhex::<16>("f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff");
    let plaintext = unhex::<16>("6bc1bee22e409f96e93d7e117393172a");
    let expected = unhex::<16>("874d6191b620e3261bef6864990db6ce");

    let mut encrypt = AesCtr::<Encrypt>::new(&instance, &key, &iv)?;
    assert_eq!(apply(&mut encrypt, &plaintext, 5)?, expected);
    encrypt.finalize()?;

    let mut decrypt = AesCtr::<Decrypt>::new(&instance, &key, &iv)?;
    assert_eq!(apply(&mut decrypt, &expected, 16)?, plaintext);
    decrypt.finalize()
}

#[test]
fn test_raw_cipher_matches_typed() -> Result<()> {
    let (_env, instance) = setup()?;
    let key = [0x42; 24];
    let iv = [3; 16];
    let plaintext = b"counter mode needs no tag and no padding";

    let mut typed = AesCtr::<Encrypt>::new(&instance, &key, &iv)?;
    let expected = apply(&mut typed, plaintext, 64)?;

    let mut raw = CryptoCipher::create(&instance, CryptoCipherType::AesCtr, CryptoMode::Encrypt, key)?;
    raw.init(iv, [0_u8; 0])?;
    assert_eq!(apply(&mut raw, plaintext, 3)?, expected);
    raw.finalize(&mut [])?;

    // The raw cipher leaves the size checks to runtime.
    let mut gcm = CryptoCipher::create(&instance, CryptoCipherType::AesGcm, CryptoMode::Encrypt, key)?;
    assert!(gcm.init(iv, [0_u8; 0]).is_err());
    assert!(CryptoCipher::create(&instance, CryptoCipherType::AesGcm, CryptoMode::Encrypt, [0_u8; 15]).is_err());
    Ok(())
}

#[test]
fn test_update_needs_equal_lengths() -> Result<()> {
    let (_env, instance) = setup()?;
    let mut cipher = AesCtr::<Encrypt>::new(&instance, &[0; 16], &[0; 16])?;
    for output_length in [3, 5] {
        let error = cipher.update(&[0; 4], &mut vec![0; output_length]).unwrap_err();
        assert_eq!(error.code, DuckDBError::InputParameterInvalid);
    }
    cipher.update(&[], &mut [])
}

#[test]
fn test_encrypting_needs_a_secure_provider() -> Result<()> {
    let env = Environment::new()?;
    let instance = open_instance(&env)?;
    let mut byte = 0_u8;
    assert!(check_api_call!(ffi::duckdb_v2_crypto_random_bytes, instance.raw(), &raw mut byte, 1).is_err());
    assert!(AesGcm::<Encrypt>::new(&instance, &[0; 16], &[0; 12], &[]).is_err());
    AesGcm::<Decrypt>::new(&instance, &[0; 16], &[0; 12], &[])?;
    Ok(())
}
