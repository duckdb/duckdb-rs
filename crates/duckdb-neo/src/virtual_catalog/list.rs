use super::{EntryKind, Schema, Scope, Table, View, VirtualCatalogBuilder, VirtualCatalogCallbacks};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
};

/// The listing of the schemas of a database; borrowed for the schema list callback only.
#[derive(Debug)]
pub struct SchemaListHandle<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_schema_list_info_handle,
    scope: Scope<'a, T>,
}

scope_accessors!(SchemaListHandle);

impl<T: VirtualCatalogCallbacks> SchemaListHandle<'_, T> {
    /// Add a schema of the database to the listing; a schema added twice is listed once.
    pub fn add(&self, schema: &Schema<T>) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_vcatalog_schema_list_add_schema, self.info, schema.raw())
    }
}

/// The listing of the tables and views of a schema; borrowed for the table list callback only.
#[derive(Debug)]
pub struct TableListHandle<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_table_list_info_handle,
    scope: Scope<'a, T>,
    schema: Schema<T>,
}

scope_accessors!(TableListHandle);

impl<T: VirtualCatalogCallbacks> TableListHandle<'_, T> {
    /// Return the schema to list.
    pub fn schema(&self) -> &Schema<T> {
        &self.schema
    }

    /// Return what is listed: [`EntryKind::Table`] lists tables and views, as `duckdb_columns()` needs
    /// both, and [`EntryKind::View`] only views, which need no tables to be built.
    pub fn kind(&self) -> Result<EntryKind> {
        check_api_call!(ffi::duckdb_v2_vcatalog_table_list_get_kind, self.info, RET).and_then(EntryKind::try_from)
    }

    /// Add a table of the schema to the listing; it is skipped in a listing of views.
    pub fn add_table(&self, table: &Table<T>) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_vcatalog_table_list_add_entry, self.info, table.raw())
    }

    /// Add a view of the schema to the listing; an entry added twice is listed once.
    pub fn add_view(&self, view: &View<T>) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_vcatalog_table_list_add_entry, self.info, view.raw())
    }
}

fn schema_list_callback<T: VirtualCatalogListCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_schema_list_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;

    T::list_schemas(user_data, context, SchemaListHandle { info, scope })
}

fn table_list_callback<T: VirtualCatalogListCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_table_list_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    schema: ffi::duckdb_v2_vcatalog_schema_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;
    // SAFETY: DuckDB only passes schemas of this database.
    let schema = unsafe { Schema::borrowed(schema) }?;

    T::list_tables(user_data, context, TableListHandle { info, scope, schema })
}

impl<T: VirtualCatalogListCallbacks> VirtualCatalogBuilder<T> {
    /// List schemas, tables and views through [`VirtualCatalogListCallbacks`].
    ///
    /// Without this a database lists nothing, e.g. in `duckdb_tables()` or `SHOW ALL TABLES`.
    pub fn with_list(mut self) -> Self {
        self.schema_list_callback = callback_trampoline! {
            T = VirtualCatalogListCallbacks,
            args = (
                info: ffi::duckdb_v2_vcatalog_schema_list_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
            ),
            exec = schema_list_callback,
        };
        self.table_list_callback = callback_trampoline! {
            T = VirtualCatalogListCallbacks,
            args = (
                info: ffi::duckdb_v2_vcatalog_table_list_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
                schema: ffi::duckdb_v2_vcatalog_schema_handle,
            ),
            exec = table_list_callback,
        };
        self
    }
}

/// Lists the schemas of a database and the tables and views of its schemas.
///
/// Listings back e.g. `duckdb_schemas()`, `duckdb_tables()`, `duckdb_views()`, `duckdb_columns()` and
/// `SHOW ALL TABLES`. Enable the callbacks with [`VirtualCatalogBuilder::with_list`]. DuckDB may list
/// the tables of a schema on several threads at once.
pub trait VirtualCatalogListCallbacks: VirtualCatalogCallbacks {
    /// **List schemas:** add every schema of the database to `handle`.
    fn list_schemas(&self, context: &Context, handle: SchemaListHandle<'_, Self>) -> Result<()>;

    /// **List tables:** add the tables and views of [`TableListHandle::schema`] to `handle`.
    fn list_tables(&self, context: &Context, handle: TableListHandle<'_, Self>) -> Result<()>;
}
