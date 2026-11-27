//! User-defined index types for `CREATE INDEX ... USING`.
//!
//! Implement [`IndexTypeCallbacks`] to maintain an index, and register it with [`IndexTypeBuilder`].
//! DuckDB passes it the rows of the table when the index is created and the rows that are committed
//! or deleted from then on. What one index holds is its [`State`](IndexTypeCallbacks::State), which
//! every callback receives next to its input: exclusively when it changes the index, shared otherwise.
//!
//! Each further capability is a trait of its own, enabled by a `with_*` method on the builder:
//! [`IndexTypeScanCallbacks`] answers filters from the index, and [`IndexTypeSizeCallback`] reports
//! the memory it holds.
//!
//! DuckDB cannot store these indexes yet, so they only work on tables of an in-memory database and on
//! temporary tables. They cannot enforce `UNIQUE` or `PRIMARY KEY` either.
//!
//! ```
//! use std::collections::BTreeMap;
//!
//! use duckdb_neo::{
//!     Parameters, Result,
//!     connection::Context,
//!     environment::{Environment, StorageLocation},
//!     index::*,
//! };
//!
//! struct Lookup;
//!
//! impl IndexTypeCallbacks for Lookup {
//!     type State = BTreeMap<i32, Vec<i64>>;
//!
//!     fn create(&self, _input: IndexCreateInput<'_>) -> Result<Self::State> {
//!         Ok(BTreeMap::new())
//!     }
//!
//!     fn append(&self, input: IndexAppendInput<'_>, state: &mut Self::State) -> Result<()> {
//!         let keys = input.keys().get_vector_at::<i32>(0)?.reader()?;
//!         for (key, row_id) in keys.iter().flatten().zip(input.row_ids().reader()?.iter().flatten()) {
//!             state.entry(*key).or_default().push(*row_id);
//!         }
//!         Ok(())
//!     }
//!
//!     fn delete(&self, input: IndexDeleteInput<'_>, state: &mut Self::State) -> Result<()> {
//!         let keys = input.keys().get_vector_at::<i32>(0)?.reader()?;
//!         for (key, row_id) in keys.iter().flatten().zip(input.row_ids().reader()?.iter().flatten()) {
//!             state.entry(*key).or_default().retain(|held| held != row_id);
//!         }
//!         Ok(())
//!     }
//!
//!     fn clear(&self, _input: IndexClearInput<'_>, state: &mut Self::State) -> Result<()> {
//!         state.clear();
//!         Ok(())
//!     }
//! }
//!
//! impl IndexTypeScanCallbacks for Lookup {
//!     type ScanState = std::vec::IntoIter<i64>;
//!
//!     fn scan_init(
//!         &self,
//!         _context: &Context,
//!         input: IndexScanInitInput<'_>,
//!         state: &Self::State,
//!     ) -> Result<Option<Self::ScanState>> {
//!         // Any one scan key will do, as DuckDB checks every filter again on the rows found.
//!         let Some(scan_key) = input.scan_keys()?.next() else {
//!             return Ok(None);
//!         };
//!         let key: Option<i32> = scan_key.argument(0)?.get()?;
//!         let rows = key.and_then(|key| state.get(&key)).cloned().unwrap_or_default();
//!         Ok(Some(rows.into_iter()))
//!     }
//!
//!     fn scan(
//!         &self,
//!         _context: &Context,
//!         _input: IndexScanInput<'_>,
//!         _state: &Self::State,
//!         scan_state: &mut Self::ScanState,
//!         output: &mut IndexScanOutput<'_>,
//!     ) -> Result<()> {
//!         output.write_iter(scan_state);
//!         Ok(())
//!     }
//! }
//!
//! # fn main() -> Result<()> {
//! let instance = Environment::new()?.open(StorageLocation::InMemory)?;
//! IndexTypeBuilder::new("lookup", Lookup)
//!     .with_scan([IndexFilterStrategy::new(0, "=")])
//!     .register(&instance)?;
//!
//! let conn = instance.connect()?;
//! conn.execute("CREATE TABLE ducks AS SELECT i::INTEGER AS id FROM range(100) t(i)", Parameters::None)?;
//! conn.execute("CREATE INDEX ducks_id ON ducks USING lookup (id)", Parameters::None)?;
//!
//! let mut result = conn.query("SELECT id FROM ducks WHERE id = 42", Parameters::None)?;
//! let chunk = result.next_chunk()?.unwrap();
//! assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
//! # Ok(())
//! # }
//! ```

mod append;
mod builder;
mod delete;
mod info;
mod scan;
mod size;
mod strategy;

use alloc::boxed::Box;

pub use append::IndexAppendInput;
pub use builder::IndexTypeBuilder;
pub use delete::IndexDeleteInput;
pub use scan::{IndexScanInitInput, IndexScanInput, IndexScanKey, IndexScanOutput, IndexTypeScanCallbacks};
pub use size::{IndexSizeInput, IndexTypeSizeCallback};
pub use strategy::IndexFilterStrategy;

use crate::{
    Result,
    builder_helpers::{drop_opaque, handle_unwind},
    check_api_call, ffi,
};
use info::{IndexInfo, index_input};

/// Creates indexes and keeps them in step with their table.
///
/// Callbacks run on any thread, and concurrently for different indexes. DuckDB runs nothing else on an
/// index while it changes, so those callbacks get its state exclusively.
pub trait IndexTypeCallbacks: Send + Sync + 'static {
    /// What one index holds, dropped with the index.
    type State: Send + Sync + 'static;

    /// Create an empty index for `CREATE INDEX`; the rows of the table are appended afterwards.
    /// Return an error for keys or options that are not supported.
    fn create(&self, input: IndexCreateInput<'_>) -> Result<Self::State>;

    /// Add rows. An error fails the statement or commit, and must leave the index as it was:
    /// DuckDB does not delete the rows of a failed append.
    fn append(&self, input: IndexAppendInput<'_>, state: &mut Self::State) -> Result<()>;

    /// Remove rows, which can be appended again when a transaction rolls back.
    /// An error is fatal to the instance, as the delete is already being committed.
    fn delete(&self, input: IndexDeleteInput<'_>, state: &mut Self::State) -> Result<()>;

    /// Remove every row, before the rows are appended anew or the index is dropped. Errors are ignored.
    fn clear(&self, input: IndexClearInput<'_>, state: &mut Self::State) -> Result<()>;
}

index_input! {
    /// What [`IndexTypeCallbacks::create`] works with, valid for the callback.
    pub struct IndexCreateInput<'a>(ffi::duckdb_v2_index_info_handle) {}
}

index_input! {
    /// What [`IndexTypeCallbacks::clear`] works with, valid for the callback.
    pub struct IndexClearInput<'a>(ffi::duckdb_v2_index_info_handle) {}
}

fn create_callback<T: IndexTypeCallbacks>(handle: ffi::duckdb_v2_index_info_handle) -> Result<()> {
    let info = IndexInfo::new(handle);
    let state = T::create(info.user_data()?, IndexCreateInput { handle, info })?;

    // `destroy_callback` frees the box.
    let state = Box::into_raw(Box::new(state)).cast();
    check_api_call!(ffi::duckdb_v2_index_info_set_state, handle, state).inspect_err(|_| {
        // SAFETY: DuckDB did not take the box.
        unsafe { drop_opaque::<T::State>(state) }
    })
}

fn clear_callback<T: IndexTypeCallbacks>(handle: ffi::duckdb_v2_index_info_handle) -> Result<()> {
    let info = IndexInfo::new(handle);
    // SAFETY: `create_callback` set the state, and DuckDB runs no other callback on the index.
    let state = unsafe { info.state_mut::<T::State>() }?;

    T::clear(info.user_data()?, IndexClearInput { handle, info }, state)
}

unsafe extern "C" fn destroy_callback<T: IndexTypeCallbacks>(info: ffi::duckdb_v2_index_info_handle) {
    // A panic while dropping has no error to be reported on, but must not unwind into DuckDB.
    handle_unwind(
        || {
            let state = check_api_call!(ffi::duckdb_v2_index_info_get_state, info, RET)?;
            // SAFETY: `create_callback` boxed a `T::State`, and DuckDB destroys each index once.
            unsafe { drop_opaque::<T::State>(state) };
            Ok(())
        },
        core::ptr::null_mut(),
    );
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
