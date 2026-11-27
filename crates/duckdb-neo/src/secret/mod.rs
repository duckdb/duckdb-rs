//! Key/value secrets and the secret functions that create them.
//!
//! A [`Secret`] holds credentials: a type, a provider, a name, scopes (the path prefixes it applies
//! to) and keys with values, some of them redacted. Look secrets up for a path with
//! [`Secret::lookup`], fetch one by name with [`Secret::find`], or build one with [`Secret::new`] and
//! store it with [`Secret::create`], through a [`Connection`](crate::connection::Connection) or a
//! callback's [`Context`](crate::connection::Context).
//!
//! A [`SecretFunctionBuilder`] registers a provider of a secret type, which fills the secret of every
//! `CREATE SECRET` statement naming that type and provider.

mod secret_function;

pub use secret_function::*;

use core::marker::PhantomData;

use crate::{
    Result,
    builder_helpers::ffi_enum_redeclaration,
    connection::HasFactory,
    error::check_api_call,
    ffi,
    ffi_str::DuckDBStr,
    links::{SecretByNameLink, SecretCreateLink, SecretLookupLink},
    raw::RawExt,
    value::Value,
};
use duckdb_loadable_macros::{AsRaw, FromRaw};

ffi_enum_redeclaration! {
    /// A string property of a secret, next to its keys.
    pub enum Property <- ffi::DUCKDB_V2_SECRET_PROPERTY {
        /// The secret type, e.g. `s3`.
        Type = DUCKDB_V2_SECRET_PROPERTY_TYPE,
        /// The provider the secret is created with, e.g. `config`.
        Provider = DUCKDB_V2_SECRET_PROPERTY_PROVIDER,
        /// The name; a secret created without one is named `__default_<type>`.
        Name = DUCKDB_V2_SECRET_PROPERTY_NAME,
        /// The storage the secret lives in, e.g. `memory`; empty when DuckDB chooses.
        Storage = DUCKDB_V2_SECRET_PROPERTY_STORAGE,
        /// One of `default`, `temporary`, `persistent` or `transaction`, matched case-insensitively.
        PersistType = DUCKDB_V2_SECRET_PROPERTY_PERSIST_TYPE,
    }
}

ffi_enum_redeclaration! {
    /// What [`Secret::create`] does when a secret of the same name exists.
    pub enum OnConflict <- ffi::DUCKDB_V2_SECRET_ON_CONFLICT {
        /// Fail.
        Error = DUCKDB_V2_SECRET_ON_CONFLICT_ERROR,
        /// Keep the existing secret, as `CREATE SECRET IF NOT EXISTS` does.
        Ignore = DUCKDB_V2_SECRET_ON_CONFLICT_IGNORE,
        /// Replace the existing secret, as `CREATE OR REPLACE SECRET` does.
        Replace = DUCKDB_V2_SECRET_ON_CONFLICT_REPLACE,
    }
}

/// A key/value secret.
///
/// Secrets built with [`Secret::new`] or returned by a lookup are owned copies, independent of the
/// stored secret. The secrets a create callback receives are borrowed for the duration of the call,
/// as is a secret wrapped with [`FromRaw::from_raw`](crate::FromRaw::from_raw).
#[derive(Debug, AsRaw, FromRaw)]
pub struct Secret<'a> {
    pub(crate) handle: ffi::duckdb_v2_secret_handle,
    _marker: PhantomData<&'a ()>,
    owned: bool,
}

// SAFETY: an owned secret is a self-contained copy that references no connection or instance; borrowed
// secrets only reach callbacks as a non-`'static` `Secret<'_>`, so they cannot be sent.
unsafe impl Send for Secret<'static> {}

impl Drop for Secret<'_> {
    fn drop(&mut self) {
        if self.owned {
            // SAFETY: an owned handle is not used after drop.
            let code = unsafe { ffi::duckdb_v2_secret_destroy(&mut self.handle) };
            assert!(
                code == ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE,
                "Failed to destroy Secret: {code:?}"
            );
        }
    }
}

impl Secret<'static> {
    fn owned_or_none(handle: ffi::duckdb_v2_secret_handle) -> Option<Self> {
        (!handle.is_null()).then(|| Secret {
            handle,
            _marker: PhantomData,
            owned: true,
        })
    }

    /// Find the secret of `secret_type` whose scope best matches `path`, with its score: the length of
    /// the longest matching scope prefix.
    #[allow(private_bounds)]
    pub fn lookup<C: SecretLookupLink>(link: &C, path: &str, secret_type: &str) -> Result<Option<(Self, i64)>> {
        let mut score = 0;
        link.lookup_secret(path, secret_type, &mut score)
            .map(|handle| Self::owned_or_none(handle).map(|secret| (secret, score)))
    }

    /// Find the secret named `name`.
    #[allow(private_bounds)]
    pub fn find<C: SecretByNameLink>(link: &C, name: &str) -> Result<Option<Self>> {
        link.get_secret_by_name(name).map(Self::owned_or_none)
    }

    /// Create `secret` through its type's provider and return the secret that now exists, the existing one with
    /// [`OnConflict::Ignore`]. `None` when an ignored conflict's secret lives in another storage than requested.
    #[allow(private_bounds)]
    pub fn create<C: SecretCreateLink>(link: &C, secret: &Secret<'_>, on_conflict: OnConflict) -> Result<Option<Self>> {
        link.create_secret(secret, on_conflict).map(Self::owned_or_none)
    }
}

impl Secret<'_> {
    /// Create an empty secret, to fill in and store with [`Secret::create`].
    pub fn new<C: HasFactory>(link: &C) -> Result<Self> {
        check_api_call!(ffi::duckdb_v2_secret_create, link.factory()?.raw(), RET).map(|handle| Secret {
            handle,
            _marker: PhantomData,
            owned: true,
        })
    }

    /// Set a property; fails on the secret a create callback fills, whose properties the statement fixes.
    pub fn set_property(&mut self, property: Property, value: &str) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_secret_set_property,
            self.handle,
            property.into(),
            value.as_ptr().cast(),
            value.len() as u64
        )
    }

    /// Read a property; empty when unset, except [`Property::PersistType`], which reads `default`.
    pub fn property(&self, property: Property) -> Result<&str> {
        check_api_call!(
            ffi::duckdb_v2_secret_get_property,
            self.handle,
            property.into(),
            RET,
            RET_2
        )
        .map(|raw| DuckDBStr::from_raw(raw).as_str().unwrap_or_default())
    }

    /// The value of `key`, unredacted; `None` when the secret has no such key.
    pub fn value(&self, key: &str) -> Result<Option<Value>> {
        check_api_call!(
            ffi::duckdb_v2_secret_get_value,
            self.handle,
            key.as_ptr().cast(),
            key.len() as u64,
            RET
        )
        .map(|handle| (!handle.is_null()).then(|| Value { handle }))
    }

    /// Add a path prefix the secret applies to; a secret without scope applies to every path.
    pub fn add_scope(&mut self, scope: &str) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_secret_add_scope,
            self.handle,
            scope.as_ptr().cast(),
            scope.len() as u64
        )
    }

    /// Remove every scope, including those a `CREATE SECRET` statement gave.
    pub fn clear_scopes(&mut self) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_secret_clear_scope, self.handle)
    }

    /// The number of scopes.
    pub fn scope_count(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_secret_get_scope_count, self.handle, RET).map(|count| count as usize)
    }

    /// The scope at `index`, in the order added.
    pub fn scope(&self, index: usize) -> Result<&str> {
        check_api_call!(ffi::duckdb_v2_secret_get_scope, self.handle, index as u64, RET, RET_2)
            .map(|raw| DuckDBStr::from_raw(raw).as_str().unwrap_or_default())
    }

    /// The number of keys.
    pub fn key_count(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_secret_get_key_count, self.handle, RET).map(|count| count as usize)
    }

    /// The key at `index`, in an unspecified but stable order.
    pub fn key(&self, index: usize) -> Result<&str> {
        check_api_call!(ffi::duckdb_v2_secret_get_key, self.handle, index as u64, RET, RET_2)
            .map(|raw| DuckDBStr::from_raw(raw).as_str().unwrap_or_default())
    }

    /// Iterate the scopes, yielding a count or lookup error as an item.
    pub fn scopes(&self) -> impl Iterator<Item = Result<&str>> + '_ {
        let (count, error) = split_count(self.scope_count());
        error.into_iter().chain((0..count).map(move |i| self.scope(i)))
    }

    /// Iterate the keys, yielding a count or lookup error as an item.
    pub fn keys(&self) -> impl Iterator<Item = Result<&str>> + '_ {
        let (count, error) = split_count(self.key_count());
        error.into_iter().chain((0..count).map(move |i| self.key(i)))
    }

    /// Whether `key` holds a value that is redacted when the secret is displayed.
    pub fn is_redacted(&self, key: &str) -> Result<bool> {
        check_api_call!(
            ffi::duckdb_v2_secret_is_key_redacted,
            self.handle,
            key.as_ptr().cast(),
            key.len() as u64,
            RET
        )
    }

    /// Set the value of `key`; keys match case-insensitively and keep the casing given first.
    pub fn set_value(&mut self, key: &str, value: &Value) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_secret_set_value,
            self.handle,
            key.as_ptr().cast(),
            key.len() as u64,
            value.raw()
        )
    }

    /// Hide the value of `key` when the secret is displayed; the key need not hold a value yet.
    pub fn add_redacted_key(&mut self, key: &str) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_secret_add_redacted_key,
            self.handle,
            key.as_ptr().cast(),
            key.len() as u64
        )
    }
}

fn split_count<T>(count: Result<usize>) -> (usize, Option<Result<T>>) {
    match count {
        Ok(count) => (count, None),
        Err(error) => (0, Some(Err(error))),
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
