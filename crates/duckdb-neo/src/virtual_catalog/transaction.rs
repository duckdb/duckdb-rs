use super::{VirtualCatalogBuilder, VirtualCatalogCallbacks};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data, into_opaque},
    check_api_call, ffi,
};

/// What [`VirtualCatalogTransactionCallbacks::begin`] works with: whether a beginning transaction can write
/// and commits on its own. Valid for the callback.
#[derive(Debug)]
pub struct TransactionBeginInput<'a>(&'a ffi::duckdb_v2_vcatalog_transaction_begin_info_handle);

impl TransactionBeginInput<'_> {
    /// Return whether the transaction cannot write, because the database or the transaction is read-only.
    pub fn is_read_only(&self) -> Result<bool> {
        check_api_call!(ffi::duckdb_v2_vcatalog_transaction_begin_is_read_only, *self.0, RET)
    }

    /// Return whether the transaction commits after the statement that began it, rather than at `COMMIT`.
    pub fn is_auto_commit(&self) -> Result<bool> {
        check_api_call!(ffi::duckdb_v2_vcatalog_transaction_begin_is_auto_commit, *self.0, RET)
    }
}

fn begin_callback<T: VirtualCatalogTransactionCallbacks>(
    info: ffi::duckdb_v2_vcatalog_transaction_begin_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let catalog_state = get_callback_data!(
        &T::CatalogState,
        ffi::duckdb_v2_vcatalog_database_get_catalog_state,
        database
    )?;
    let state = T::begin(user_data, catalog_state, TransactionBeginInput(&info))?;

    check_api_call!(
        ffi::duckdb_v2_vcatalog_transaction_begin_set_transaction_state,
        info,
        &mut into_opaque(state)
    )
}

fn end_transaction<T: VirtualCatalogTransactionCallbacks>(
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    end: impl FnOnce(&T, &T::CatalogState, &T::TransactionState) -> Result<()>,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let catalog_state = get_callback_data!(
        &T::CatalogState,
        ffi::duckdb_v2_vcatalog_database_get_catalog_state,
        database
    )?;
    let state = get_callback_data!(
        &T::TransactionState,
        ffi::duckdb_v2_vcatalog_transaction_get_state,
        transaction
    )?;

    end(user_data, catalog_state, state)
}

fn commit_callback<T: VirtualCatalogTransactionCallbacks>(
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
) -> Result<()> {
    end_transaction::<T>(transaction, database, T::commit)
}

fn rollback_callback<T: VirtualCatalogTransactionCallbacks>(
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
) -> Result<()> {
    end_transaction::<T>(transaction, database, T::rollback)
}

impl<T: VirtualCatalogTransactionCallbacks> VirtualCatalogBuilder<T> {
    /// Begin, commit and roll back transactions through [`VirtualCatalogTransactionCallbacks`].
    ///
    /// Without this transactions have no transaction state.
    pub fn with_transactions(mut self) -> Self {
        self.begin_callback = callback_trampoline! {
            T = VirtualCatalogTransactionCallbacks,
            context = none,
            args = (
                info: ffi::duckdb_v2_vcatalog_transaction_begin_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
            ),
            exec = begin_callback,
        };
        self.commit_callback = callback_trampoline! {
            T = VirtualCatalogTransactionCallbacks,
            context = none,
            args = (
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
            ),
            exec = commit_callback,
        };
        self.rollback_callback = callback_trampoline! {
            T = VirtualCatalogTransactionCallbacks,
            context = none,
            args = (
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
            ),
            exec = rollback_callback,
        };
        self
    }
}

/// Begins, commits and rolls back the transactions on a database.
///
/// DuckDB begins a transaction on a database the first time a transaction touches it, and commits or
/// rolls it back with the rest of the transaction. Enable the callbacks with
/// [`VirtualCatalogBuilder::with_transactions`]. The transaction state may be used by several threads
/// of one query at once.
pub trait VirtualCatalogTransactionCallbacks: VirtualCatalogCallbacks {
    /// **Begin:** create the state of a transaction. Runs under a lock of the connection, so keep it
    /// cheap and defer beginning a transaction of the backing store to the first callback that needs one.
    fn begin(
        &self,
        catalog_state: &Self::CatalogState,
        input: TransactionBeginInput<'_>,
    ) -> Result<Self::TransactionState>;

    /// **Commit:** commit the transaction. An error fails the commit, after which [`Self::rollback`] runs.
    fn commit(&self, catalog_state: &Self::CatalogState, transaction_state: &Self::TransactionState) -> Result<()>;

    /// **Rollback:** roll the transaction back; it ends also when this returns an error.
    /// Also runs after a failed commit, so it must cope with a backing transaction that already ended.
    fn rollback(&self, catalog_state: &Self::CatalogState, transaction_state: &Self::TransactionState) -> Result<()>;
}
