//! The object cache of an instance: data shared across connections and queries, e.g. parsed file footers.
//!
//! Entries are looked up by a type and a key; name types after the extension, e.g. `my_extension.footer`,
//! as the cache is shared by everything on the instance. Obtain the cache with
//! [`Instance::object_cache`](crate::instance::Instance::object_cache) or
//! [`Context::object_cache`](crate::connection::Context::object_cache).
//!
//! The type of an entry's data is only checked for entries this crate created. Reading an entry that other code
//! created through the C API under the same type and key is undefined behavior.

use core::ffi::c_void;
use core::marker::PhantomData;
use core::ops::Deref;
use core::ptr::NonNull;

use crate::builder_helpers::{downcast_stored, handle_unwind, into_stored_opaque};
use crate::error::check_api_call;
use crate::ffi;
use crate::raw::RawExt;
use crate::{Error, Result};
use duckdb_loadable_macros::{AsRaw, FromRaw};

/// The object cache of an instance, borrowed for as long as the instance or context it came from.
#[derive(Debug, AsRaw, FromRaw)]
pub struct ObjectCache<'conn> {
    pub(crate) handle: ffi::duckdb_v2_object_cache_handle,
    pub(crate) conn: PhantomData<&'conn ()>,
}

// SAFETY: the handle points to the instance's cache, which locks its own state and outlives `'conn`.
unsafe impl Send for ObjectCache<'_> {}
// SAFETY: as above.
unsafe impl Sync for ObjectCache<'_> {}

/// A hold on the data of a cache entry, like an [`Arc`](std::sync::Arc).
///
/// Holding it keeps the data alive, but not in the cache: the cache may still evict, replace or delete the
/// entry, and the data is dropped once the last handle is.
#[derive(Debug)]
pub struct CacheEntry<T> {
    handle: ffi::duckdb_v2_object_cache_entry_handle,
    data: NonNull<T>,
}

// SAFETY: the handle is a reference-counted hold on data that is `Send + Sync`, released from any thread.
unsafe impl<T: Send + Sync> Send for CacheEntry<T> {}
// SAFETY: as above; shared access only reads `T`.
unsafe impl<T: Send + Sync> Sync for CacheEntry<T> {}

impl<T: 'static> CacheEntry<T> {
    fn from_handle(
        handle: ffi::duckdb_v2_object_cache_entry_handle,
        object_type: &str,
        key: &str,
    ) -> Result<Option<Self>> {
        if handle.is_null() {
            return Ok(None);
        }
        // Owns the handle from here, so an error below releases it.
        let mut entry = CacheEntry {
            handle,
            data: NonNull::dangling(),
        };
        let data = check_api_call!(ffi::duckdb_v2_object_cache_entry_get_data, handle, RET)?;
        // SAFETY: entries of this API store a `Stored`, which lives as long as the handle does.
        let data = unsafe { downcast_stored::<T>(data, format_args!("object cache entry '{object_type}' '{key}'")) }?;
        entry.data = NonNull::from(data);
        Ok(Some(entry))
    }
}

impl<T> Deref for CacheEntry<T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: the data lives as long as the handle does.
        unsafe { self.data.as_ref() }
    }
}

impl<T> Drop for CacheEntry<T> {
    fn drop(&mut self) {
        // SAFETY: the handle is owned and not used after this.
        unsafe { ffi::duckdb_v2_object_cache_entry_destroy(&mut self.handle) };
    }
}

unsafe extern "C" fn create_callback<T: Send + Sync + 'static, F: FnOnce() -> Result<T>>(
    user_data: *mut c_void,
    data: *mut ffi::duckdb_v2_opaque,
    size_bytes: *mut ffi::idx_t,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    handle_unwind(
        || {
            // SAFETY: `get_or_create` passes its `Option<F>`, borrowed for the duration of the call.
            let create = unsafe { user_data.cast::<Option<F>>().as_mut() }
                .ok_or_else(|| Error::internal("object cache create callback without a closure"))?
                .take()
                .ok_or_else(|| Error::internal("object cache create callback called twice"))?;

            let created = create()?;

            // SAFETY: DuckDB hands out valid slots for the duration of the callback.
            unsafe {
                data.write(into_stored_opaque(created));
                size_bytes.write(size_of::<T>() as ffi::idx_t);
            }
            Ok(())
        },
        err,
    );
}

impl ObjectCache<'_> {
    /// Put `data` under the type and key, replacing any entry there.
    /// Accounted as `size_of::<T>()` bytes, which ignores heap data and pins zero-sized types.
    pub fn put<T: Send + Sync + 'static>(&self, object_type: &str, key: &str, data: T) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_object_cache_put,
            self.raw(),
            object_type.as_ptr().cast(),
            object_type.len() as ffi::idx_t,
            key.as_ptr().cast(),
            key.len() as ffi::idx_t,
            &mut into_stored_opaque(data),
            size_of::<T>() as ffi::idx_t,
        )
    }

    /// Delete the entry under the type and key; holders keep its data until they drop their handle.
    pub fn delete(&self, object_type: &str, key: &str) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_object_cache_delete,
            self.raw(),
            object_type.as_ptr().cast(),
            object_type.len() as ffi::idx_t,
            key.as_ptr().cast(),
            key.len() as ffi::idx_t
        )
    }

    /// Look up the entry under the type and key; `None` if there is none or it was evicted.
    /// Fails if the entry holds data of another type than `T`.
    pub fn get<T: Send + Sync + 'static>(&self, object_type: &str, key: &str) -> Result<Option<CacheEntry<T>>> {
        check_api_call!(
            ffi::duckdb_v2_object_cache_get,
            self.raw(),
            object_type.as_ptr().cast(),
            object_type.len() as ffi::idx_t,
            key.as_ptr().cast(),
            key.len() as ffi::idx_t,
            RET
        )
        .and_then(|handle| CacheEntry::from_handle(handle, object_type, key))
    }

    /// Look up the entry under the type and key, creating it as [`put`](Self::put) does if there is none; like `get`,
    /// fails on another type than `T`. Racing callers wait for `create`, which deadlocks if it waits on this entry.
    pub fn get_or_create<T: Send + Sync + 'static, F: FnOnce() -> Result<T>>(
        &self,
        object_type: &str,
        key: &str,
        create: F,
    ) -> Result<CacheEntry<T>> {
        let mut create = Some(create);
        let handle = check_api_call!(
            ffi::duckdb_v2_object_cache_get_or_create,
            self.raw(),
            object_type.as_ptr().cast(),
            object_type.len() as ffi::idx_t,
            key.as_ptr().cast(),
            key.len() as ffi::idx_t,
            Some(create_callback::<T, F>),
            (&mut create as *mut Option<F>).cast::<c_void>(),
            RET
        )?;
        CacheEntry::from_handle(handle, object_type, key)?
            .ok_or_else(|| Error::internal("object cache returned no entry"))
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use std::sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;
    use crate::{
        Parameters,
        connection::Context,
        environment::{Environment, StorageLocation},
        error::DuckDBError,
        instance::Instance,
        pragma_function::{PragmaExecCallbacks, PragmaExecInput, PragmaFunctionBuilder},
        signature::SignatureBuilder,
    };

    const TYPE: &str = "duckdb_neo.test";

    fn open() -> Result<(Environment, Instance)> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        Ok((env, instance))
    }

    /// Counts its drops.
    struct Tracked(Arc<AtomicUsize>);

    impl Drop for Tracked {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn test_put_get_delete() -> Result<()> {
        let (_env, instance) = open()?;
        let cache = instance.object_cache()?;

        assert!(cache.get::<String>(TYPE, "k")?.is_none());
        cache.put(TYPE, "k", "one".to_owned())?;
        assert_eq!(*cache.get::<String>(TYPE, "k")?.expect("put"), "one");

        // Replacing, and the type and key together identify an entry.
        cache.put(TYPE, "k", "two".to_owned())?;
        cache.put("duckdb_neo.other", "k", 7_u64)?;
        assert_eq!(*cache.get::<String>(TYPE, "k")?.unwrap(), "two");
        assert_eq!(*cache.get::<u64>("duckdb_neo.other", "k")?.unwrap(), 7);

        cache.delete(TYPE, "k")?;
        assert!(cache.get::<String>(TYPE, "k")?.is_none());
        cache.delete(TYPE, "never there")?;
        Ok(())
    }

    #[test]
    fn test_type_mismatch_is_an_error() -> Result<()> {
        let (_env, instance) = open()?;
        let cache = instance.object_cache()?;
        cache.put(TYPE, "k", 1_u32)?;

        let error = cache.get::<u64>(TYPE, "k").unwrap_err();
        assert_eq!(error.code, DuckDBError::InputInvalid);
        assert_eq!(
            error.message,
            "object cache entry 'duckdb_neo.test' 'k' does not hold a `u64`"
        );
        let error = cache.get_or_create(TYPE, "k", || Ok(1_i32)).unwrap_err();
        assert_eq!(error.code, DuckDBError::InputInvalid);
        assert_eq!(*cache.get::<u32>(TYPE, "k")?.unwrap(), 1);
        Ok(())
    }

    #[test]
    fn test_get_or_create_runs_once() -> Result<()> {
        let (_env, instance) = open()?;
        let cache = instance.object_cache()?;
        let mut calls = 0;
        let first = cache.get_or_create(TYPE, "k", || {
            calls += 1;
            Ok(vec![1, 2, 3])
        })?;
        let second = cache.get_or_create(TYPE, "k", || {
            calls += 1;
            Ok(vec![])
        })?;
        assert_eq!(calls, 1);
        assert_eq!(*second, [1, 2, 3]);
        assert!(std::ptr::eq(&*first, &*second), "both handles share the data");
        Ok(())
    }

    #[test]
    fn test_get_or_create_races_on_one_key() -> Result<()> {
        const THREADS: usize = 8;
        let (_env, instance) = open()?;
        let cache = instance.object_cache()?;
        let calls = AtomicUsize::new(0);
        let barrier = Barrier::new(THREADS);
        let values = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..THREADS)
                .map(|thread| {
                    let (cache, calls, barrier) = (&cache, &calls, &barrier);
                    scope.spawn(move || -> Result<usize> {
                        barrier.wait();
                        let entry = cache.get_or_create(TYPE, "shared", || {
                            calls.fetch_add(1, Ordering::SeqCst);
                            std::thread::sleep(std::time::Duration::from_millis(20));
                            Ok(thread)
                        })?;
                        Ok(*entry)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect::<Result<Vec<_>>>()
        })?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(values.iter().all(|value| *value == values[0]), "{values:?}");
        Ok(())
    }

    #[test]
    fn test_failing_create_leaves_no_entry() -> Result<()> {
        let (_env, instance) = open()?;
        let cache = instance.object_cache()?;

        let error = cache
            .get_or_create::<u64, _>(TYPE, "k", || Err(Error::invalid_input("cannot create")))
            .unwrap_err();
        assert!(error.message.contains("cannot create"), "{error}");
        assert!(cache.get::<u64>(TYPE, "k")?.is_none());

        let error = cache
            .get_or_create::<u64, _>(TYPE, "k", || panic!("create panicked"))
            .unwrap_err();
        assert!(error.message.contains("create panicked"), "{error}");
        assert!(cache.get::<u64>(TYPE, "k")?.is_none());

        // A later creation succeeds.
        assert_eq!(*cache.get_or_create(TYPE, "k", || Ok(5_u64))?, 5);
        Ok(())
    }

    #[test]
    fn test_handles_keep_data_alive() -> Result<()> {
        let (_env, instance) = open()?;
        let cache = instance.object_cache()?;
        let drops = Arc::new(AtomicUsize::new(0));
        cache.put(TYPE, "k", Tracked(drops.clone()))?;

        let held = cache.get::<Tracked>(TYPE, "k")?.unwrap();
        cache.delete(TYPE, "k")?;
        assert!(cache.get::<Tracked>(TYPE, "k")?.is_none());
        assert_eq!(drops.load(Ordering::SeqCst), 0, "the handle keeps the data");

        // The last handle drops the data, here on another thread.
        std::thread::spawn(move || drop(held)).join().unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 1);

        // Replacing an entry nobody holds drops its data right away.
        cache.put(TYPE, "k", Tracked(drops.clone()))?;
        cache.put(TYPE, "k", Tracked(drops.clone()))?;
        assert_eq!(drops.load(Ordering::SeqCst), 2);
        Ok(())
    }

    /// `PRAGMA rs_read_cache` reads the entry through its context.
    struct ReadCache(Arc<AtomicUsize>);

    impl PragmaExecCallbacks for ReadCache {
        fn exec(&self, context: &Context, _input: PragmaExecInput<'_>) -> Result<()> {
            let value = *context
                .object_cache()?
                .get::<usize>(TYPE, "k")?
                .expect("put through the instance");
            self.0.store(value, Ordering::SeqCst);
            Ok(())
        }
    }

    #[test]
    fn test_context_and_instance_share_the_cache() -> Result<()> {
        let (_env, instance) = open()?;
        instance.object_cache()?.put(TYPE, "k", 3_usize)?;
        let conn = instance.connect()?;
        let seen = Arc::new(AtomicUsize::new(0));
        PragmaFunctionBuilder::exec("rs_read_cache", SignatureBuilder::new(), ReadCache(seen.clone()))
            .register(&conn)?;
        conn.execute("PRAGMA rs_read_cache", Parameters::None)?;
        assert_eq!(seen.load(Ordering::SeqCst), 3);
        Ok(())
    }
}
