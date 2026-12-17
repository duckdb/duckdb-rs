//! User-defined database types, attached with `ATTACH '<path>' (TYPE <name>)`.
//!
//! Implement [`VirtualCatalogCallbacks`] to attach a database and to resolve the names of its schemas,
//! tables and views, and register it with [`VirtualCatalogBuilder`]. DuckDB asks the implementation for
//! its catalog instead of keeping one: a database is made of the [`Schema`]s, [`Table`]s and [`View`]s
//! the callbacks hand out, and its tables are read by a [`TableScan`] that runs a
//! [`DataSourceBuilder`](crate::data_source::DataSourceBuilder).
//!
//! Every other part of a database type is optional and has its own trait, enabled with the matching
//! builder method:
//!
//! | Trait | Builder method | Purpose |
//! |-------|----------------|---------|
//! | [`VirtualCatalogTransactionCallbacks`] | [`with_transactions`](VirtualCatalogBuilder::with_transactions) | Begin, commit and roll back transactions |
//! | [`VirtualCatalogListCallbacks`] | [`with_list`](VirtualCatalogBuilder::with_list) | List schemas, tables and views, e.g. for `duckdb_tables()` |
//! | [`VirtualCatalogCreateSchemaCallbacks`] | [`with_create_schema`](VirtualCatalogBuilder::with_create_schema) | `CREATE SCHEMA` |
//! | [`VirtualCatalogDropSchemaCallbacks`] | [`with_drop_schema`](VirtualCatalogBuilder::with_drop_schema) | `DROP SCHEMA` |
//! | [`VirtualCatalogCreateTableCallbacks`] | [`with_create_table`](VirtualCatalogBuilder::with_create_table) | `CREATE TABLE` |
//! | [`VirtualCatalogDropTableCallbacks`] | [`with_drop_table`](VirtualCatalogBuilder::with_drop_table) | `DROP TABLE` |
//! | [`VirtualCatalogCreateViewCallbacks`] | [`with_create_view`](VirtualCatalogBuilder::with_create_view) | `CREATE VIEW` |
//! | [`VirtualCatalogDropViewCallbacks`] | [`with_drop_view`](VirtualCatalogBuilder::with_drop_view) | `DROP VIEW` |
//! | [`VirtualCatalogScanCallbacks`] | [`TableScanBuilder::build`] | Bind the scans of tables |
//!
//! A statement that needs a callback that was not enabled fails as not supported.
//!
//! Schemas, tables and views are immutable once built, and owned by the implementation, which keeps
//! them in the catalog state and hands them to DuckDB by reference. Dropping one destroys it and its
//! state. DuckDB may still use one in a transaction that found it, so keep it until that transaction ends.

use std::{marker::PhantomData, os::raw::c_char};

use crate::{
    Result,
    builder_helpers::{OpaqueHandle, get_callback_data, into_opaque, register_callback},
    check_api_call,
    connection::{Context, FunctionRegistrar},
    ffi,
    ffi_str::DuckDBStr,
    handles::VirtualCatalogFunctionHandle,
    raw::RawExt,
    value::Value,
};

/// Adds the accessors of the database and transaction a callback runs in to a callback input.
macro_rules! scope_accessors {
    ($input:ident) => {
        impl<'a, T: $crate::virtual_catalog::VirtualCatalogCallbacks> $input<'a, T> {
            /// Return the database the callback runs on, to build schemas and scans in.
            pub fn database(&self) -> $crate::virtual_catalog::Database<'a, T> {
                self.scope.database
            }

            /// Return the catalog state the attach callback created for the database.
            pub fn catalog_state(&self) -> &'a T::CatalogState {
                self.scope.catalog_state
            }

            /// Return the state of the transaction the callback runs in.
            /// `None` without [`VirtualCatalogBuilder::with_transactions`](crate::virtual_catalog::VirtualCatalogBuilder::with_transactions).
            pub fn transaction_state(&self) -> Option<&'a T::TransactionState> {
                self.scope.transaction
            }
        }
    };
}

mod create;
mod drop;
mod entry;
mod list;
mod scan;
mod transaction;

pub use create::{
    SchemaCreateInput, TableCreateInput, ViewCreateInput, VirtualCatalogCreateSchemaCallbacks,
    VirtualCatalogCreateTableCallbacks, VirtualCatalogCreateViewCallbacks,
};
pub use drop::{
    SchemaDropInput, TableDropInput, ViewDropInput, VirtualCatalogDropSchemaCallbacks,
    VirtualCatalogDropTableCallbacks, VirtualCatalogDropViewCallbacks,
};
pub use entry::{EntryKind, Schema, Table, TableBuilder, View, ViewBuilder};
pub use list::{SchemaListInput, TableListInput, VirtualCatalogListCallbacks};
pub use scan::{ScanBindInput, TableScan, TableScanBuilder, VirtualCatalogScanCallbacks};
pub use transaction::{TransactionBeginInput, VirtualCatalogTransactionCallbacks};

fn borrowed_str<'a>(raw: (*const c_char, ffi::idx_t)) -> &'a str {
    DuckDBStr::from_raw(raw).as_str().unwrap_or_default()
}

/// A database attached with a virtual catalog, borrowed for one callback.
///
/// Schemas are built in it with [`Schema::new`], and scans with [`TableScanBuilder::build`].
pub struct Database<'a, T> {
    handle: ffi::duckdb_v2_vcatalog_database_handle,
    _lifetime: PhantomData<&'a ()>,
    _catalog: PhantomData<fn() -> T>,
}

impl<T> Database<'_, T> {
    fn new(handle: ffi::duckdb_v2_vcatalog_database_handle) -> Self {
        Self {
            handle,
            _lifetime: PhantomData,
            _catalog: PhantomData,
        }
    }
}

impl<T> Clone for Database<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Database<'_, T> {}

impl<T> std::fmt::Debug for Database<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database").field("handle", &self.handle).finish()
    }
}

/// The database and transaction a callback runs in.
struct Scope<'a, T: VirtualCatalogCallbacks> {
    database: Database<'a, T>,
    catalog_state: &'a T::CatalogState,
    transaction: Option<&'a T::TransactionState>,
}

impl<'a, T: VirtualCatalogCallbacks> Scope<'a, T> {
    fn new(
        database: ffi::duckdb_v2_vcatalog_database_handle,
        transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    ) -> Result<Self> {
        Ok(Self {
            database: Database::new(database),
            catalog_state: get_callback_data!(
                &T::CatalogState,
                ffi::duckdb_v2_vcatalog_database_get_catalog_state,
                database
            )?,
            transaction: get_callback_data!(
                Option<&T::TransactionState>,
                ffi::duckdb_v2_vcatalog_transaction_get_state,
                transaction
            )?,
        })
    }
}

impl<T: VirtualCatalogCallbacks> Clone for Scope<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: VirtualCatalogCallbacks> Copy for Scope<'_, T> {}

impl<T: VirtualCatalogCallbacks> std::fmt::Debug for Scope<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scope")
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

/// What [`VirtualCatalogCallbacks::attach`] works with: the `ATTACH` a database is attached with.
/// Valid for the callback.
#[derive(Debug)]
pub struct AttachInput<'a, T> {
    info: ffi::duckdb_v2_vcatalog_attach_info_handle,
    database: Database<'a, T>,
}

impl<'a, T> AttachInput<'a, T> {
    /// Return the name the database is attached under: the alias of `ATTACH ... AS <alias>`, or one derived from the path.
    pub fn name(&self) -> Result<&'a str> {
        check_api_call!(ffi::duckdb_v2_vcatalog_attach_get_name, self.info, RET, RET_2).map(borrowed_str)
    }

    /// Return the path given to `ATTACH`, without a leading `<type>:` prefix.
    pub fn path(&self) -> Result<&'a str> {
        check_api_call!(ffi::duckdb_v2_vcatalog_attach_get_path, self.info, RET, RET_2).map(borrowed_str)
    }

    /// Return whether the database is attached read-only.
    pub fn is_read_only(&self) -> Result<bool> {
        check_api_call!(ffi::duckdb_v2_vcatalog_attach_is_read_only, self.info, RET)
    }

    /// Return the value of an `ATTACH` option, matched case-insensitively, or `None` when it was not given.
    /// An option no call asks for fails the `ATTACH`; `TYPE` and `READ_ONLY` are not visible here.
    pub fn option(&self, name: &str) -> Result<Option<Value>> {
        let mut handle = std::ptr::null_mut();
        let mut present = false;
        check_api_call!(
            ffi::duckdb_v2_vcatalog_attach_get_option,
            self.info,
            name.as_ptr().cast(),
            name.len() as u64,
            &mut handle,
            &mut present
        )?;
        Ok(present.then_some(Value { handle }))
    }

    /// Set the schema a statement refers to when it names the database but no schema; defaults to `main`.
    pub fn set_default_schema(&self, name: &str) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_attach_set_default_schema,
            self.info,
            name.as_ptr().cast(),
            name.len() as u64
        )
    }

    /// Return the database being attached, to build its schemas and scans in.
    pub fn database(&self) -> Database<'a, T> {
        self.database
    }
}

/// What [`VirtualCatalogCallbacks::find_schema`] works with: a schema name to resolve. Valid for the callback.
#[derive(Debug)]
pub struct SchemaFindInput<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_schema_find_info_handle,
    scope: Scope<'a, T>,
}

scope_accessors!(SchemaFindInput);

impl<'a, T: VirtualCatalogCallbacks> SchemaFindInput<'a, T> {
    /// Return the name to resolve, as written in the statement.
    pub fn name(&self) -> Result<&'a str> {
        check_api_call!(ffi::duckdb_v2_vcatalog_schema_find_get_name, self.info, RET, RET_2).map(borrowed_str)
    }

    /// Report the schema the name refers to; without a call, the schema does not exist.
    pub fn set(&self, schema: &Schema<T>) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_vcatalog_schema_find_set_schema, self.info, schema.raw())
    }
}

/// What [`VirtualCatalogCallbacks::find_table`] works with: a table or view name to resolve in a schema.
/// Valid for the callback.
#[derive(Debug)]
pub struct TableFindInput<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_table_find_info_handle,
    scope: Scope<'a, T>,
    schema: Schema<T>,
}

scope_accessors!(TableFindInput);

impl<'a, T: VirtualCatalogCallbacks> TableFindInput<'a, T> {
    /// Return the name to resolve, as written in the statement.
    pub fn name(&self) -> Result<&'a str> {
        check_api_call!(ffi::duckdb_v2_vcatalog_table_find_get_name, self.info, RET, RET_2).map(borrowed_str)
    }

    /// Return the schema to resolve the name in.
    pub fn schema(&self) -> &Schema<T> {
        &self.schema
    }

    /// Report the table the name refers to; without a call to this or [`Self::set_view`], there is none.
    pub fn set_table(&self, table: &Table<T>) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_vcatalog_table_find_set_entry, self.info, table.raw())
    }

    /// Report the view the name refers to.
    pub fn set_view(&self, view: &View<T>) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_vcatalog_table_find_set_entry, self.info, view.raw())
    }
}

fn attach_callback<T: VirtualCatalogCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_attach_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let input = AttachInput {
        info,
        database: Database::new(database),
    };
    let catalog_state = T::attach(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_vcatalog_attach_set_catalog_state,
        info,
        &mut into_opaque(catalog_state)
    )
}

fn schema_find_callback<T: VirtualCatalogCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_schema_find_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;

    T::find_schema(user_data, context, SchemaFindInput { info, scope })
}

fn table_find_callback<T: VirtualCatalogCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_table_find_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    schema: ffi::duckdb_v2_vcatalog_schema_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;
    // SAFETY: DuckDB only passes schemas of this database.
    let schema = unsafe { Schema::borrowed(schema) }?;

    T::find_table(user_data, context, TableFindInput { info, scope, schema })
}

/// Builds and registers a user-defined database type.
#[derive(Debug)]
pub struct VirtualCatalogBuilder<T: VirtualCatalogCallbacks> {
    name: String,
    user_data: OpaqueHandle<T>,
    begin_callback: ffi::duckdb_v2_vcatalog_transaction_begin_callback_fn,
    commit_callback: ffi::duckdb_v2_vcatalog_transaction_commit_callback_fn,
    rollback_callback: ffi::duckdb_v2_vcatalog_transaction_rollback_callback_fn,
    schema_list_callback: ffi::duckdb_v2_vcatalog_schema_list_callback_fn,
    table_list_callback: ffi::duckdb_v2_vcatalog_table_list_callback_fn,
    schema_create_callback: ffi::duckdb_v2_vcatalog_schema_create_callback_fn,
    schema_drop_callback: ffi::duckdb_v2_vcatalog_schema_drop_callback_fn,
    table_create_callback: ffi::duckdb_v2_vcatalog_table_create_callback_fn,
    table_drop_callback: ffi::duckdb_v2_vcatalog_table_drop_callback_fn,
    view_create_callback: ffi::duckdb_v2_vcatalog_view_create_callback_fn,
    view_drop_callback: ffi::duckdb_v2_vcatalog_view_drop_callback_fn,
}

impl<T: VirtualCatalogCallbacks> VirtualCatalogBuilder<T> {
    /// Create a builder for the database type `name`, as `ATTACH ... (TYPE <name>)` refers to it.
    pub fn new(name: impl Into<String>, implementation: T) -> Self {
        Self {
            name: name.into(),
            user_data: OpaqueHandle::new(implementation),
            begin_callback: None,
            commit_callback: None,
            rollback_callback: None,
            schema_list_callback: None,
            table_list_callback: None,
            schema_create_callback: None,
            schema_drop_callback: None,
            table_create_callback: None,
            table_drop_callback: None,
            view_create_callback: None,
            view_drop_callback: None,
        }
    }

    fn build(&self, handle: &VirtualCatalogFunctionHandle) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        check_api_call!(
            ffi::duckdb_v2_vcatalog_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        register_callback! {
            T = VirtualCatalogCallbacks,
            cb = ffi::duckdb_v2_vcatalog_set_attach_callback,
            handle = handle.raw(),
            args = (
                info: ffi::duckdb_v2_vcatalog_attach_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
            ),
            exec = attach_callback,
        }?;

        register_callback! {
            T = VirtualCatalogCallbacks,
            cb = ffi::duckdb_v2_vcatalog_set_schema_find_callback,
            handle = handle.raw(),
            args = (
                info: ffi::duckdb_v2_vcatalog_schema_find_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
            ),
            exec = schema_find_callback,
        }?;

        register_callback! {
            T = VirtualCatalogCallbacks,
            cb = ffi::duckdb_v2_vcatalog_set_table_find_callback,
            handle = handle.raw(),
            args = (
                info: ffi::duckdb_v2_vcatalog_table_find_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
                schema: ffi::duckdb_v2_vcatalog_schema_handle,
            ),
            exec = table_find_callback,
        }?;

        macro_rules! set_optional_callbacks {
            ($($setter:path => $callback:ident),* $(,)?) => {
                $(
                    if self.$callback.is_some() {
                        check_api_call!($setter, handle.raw(), self.$callback)?;
                    }
                )*
            };
        }

        set_optional_callbacks! {
            ffi::duckdb_v2_vcatalog_set_transaction_begin_callback => begin_callback,
            ffi::duckdb_v2_vcatalog_set_transaction_commit_callback => commit_callback,
            ffi::duckdb_v2_vcatalog_set_transaction_rollback_callback => rollback_callback,
            ffi::duckdb_v2_vcatalog_set_schema_list_callback => schema_list_callback,
            ffi::duckdb_v2_vcatalog_set_table_list_callback => table_list_callback,
            ffi::duckdb_v2_vcatalog_set_schema_create_callback => schema_create_callback,
            ffi::duckdb_v2_vcatalog_set_schema_drop_callback => schema_drop_callback,
            ffi::duckdb_v2_vcatalog_set_table_create_callback => table_create_callback,
            ffi::duckdb_v2_vcatalog_set_table_drop_callback => table_drop_callback,
            ffi::duckdb_v2_vcatalog_set_view_create_callback => view_create_callback,
            ffi::duckdb_v2_vcatalog_set_view_drop_callback => view_drop_callback,
        }

        Ok(())
    }

    /// Register on the instance of a connection or extension, consuming the builder.
    /// Fails when a database type of the same name is already registered.
    pub fn register<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_vcatalog_handle()?;
        self.build(&handle)?;

        link.register_vcatalog_handle(handle)
    }
}

/// Attaches the databases of a database type, and resolves the names of their schemas, tables and views.
///
/// The states are created by the callbacks and dropped by DuckDB: the catalog state when the database
/// is detached, and the transaction state when its transaction ends. The states of schemas, tables and
/// views are dropped with them. Use `()` for the ones a database type does not need.
///
/// The callbacks may run on several threads at once, also for one transaction.
pub trait VirtualCatalogCallbacks: Send + Sync + Sized + 'static {
    /// State of one attached database, shared by every connection using it.
    type CatalogState: Send + Sync + 'static;
    /// State of one transaction on a database; requires [`VirtualCatalogBuilder::with_transactions`].
    type TransactionState: Send + Sync + 'static;
    /// State of a [`Schema`].
    type SchemaState: Send + Sync + 'static;
    /// State of a [`Table`].
    type TableState: Send + Sync + 'static;
    /// State of a [`View`].
    type ViewState: Send + Sync + 'static;

    /// **Attach:** open the database `input` describes and build its schemas and scans.
    /// Returning an error fails the `ATTACH`.
    fn attach(&self, context: &Context, input: AttachInput<'_, Self>) -> Result<Self::CatalogState>;

    /// **Find schema:** report the schema [`SchemaFindInput::name`] refers to, if any, with [`SchemaFindInput::set`].
    /// DuckDB caches nothing, so this runs for every lookup, often several times per statement.
    fn find_schema(&self, context: &Context, input: SchemaFindInput<'_, Self>) -> Result<()>;

    /// **Find table:** report the table or view [`TableFindInput::name`] refers to, if any.
    /// Report the same one for the same name: DuckDB tells them apart by identity.
    fn find_table(&self, context: &Context, input: TableFindInput<'_, Self>) -> Result<()>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
