use super::{Schema, Scope, Table, View, VirtualCatalogBuilder, VirtualCatalogCallbacks, entry::schema_of};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
};

fn is_cascade(info: ffi::duckdb_v2_vcatalog_entry_drop_info_handle) -> Result<bool> {
    check_api_call!(ffi::duckdb_v2_vcatalog_entry_drop_is_cascade, info, RET)
}

/// What [`VirtualCatalogDropSchemaCallbacks::drop_schema`] works with: the schema `DROP SCHEMA` drops.
/// Valid for the callback.
#[derive(Debug)]
pub struct SchemaDropInput<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_entry_drop_info_handle,
    scope: Scope<'a, T>,
    schema: Schema<T>,
}

scope_accessors!(SchemaDropInput);

impl<T: VirtualCatalogCallbacks> SchemaDropInput<'_, T> {
    /// Return the schema to drop.
    pub fn schema(&self) -> &Schema<T> {
        &self.schema
    }

    /// Return whether the statement drops what the schema contains too, as `DROP SCHEMA ... CASCADE`.
    pub fn is_cascade(&self) -> Result<bool> {
        is_cascade(self.info)
    }
}

/// What [`VirtualCatalogDropTableCallbacks::drop_table`] works with: the table `DROP TABLE` drops.
/// Valid for the callback.
#[derive(Debug)]
pub struct TableDropInput<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_entry_drop_info_handle,
    scope: Scope<'a, T>,
    schema: Schema<T>,
    table: Table<T>,
}

scope_accessors!(TableDropInput);

impl<T: VirtualCatalogCallbacks> TableDropInput<'_, T> {
    /// Return the schema of the table.
    pub fn schema(&self) -> &Schema<T> {
        &self.schema
    }

    /// Return the table to drop.
    pub fn table(&self) -> &Table<T> {
        &self.table
    }

    /// Return whether the statement drops what depends on the table too, as `DROP TABLE ... CASCADE`.
    pub fn is_cascade(&self) -> Result<bool> {
        is_cascade(self.info)
    }
}

/// What [`VirtualCatalogDropViewCallbacks::drop_view`] works with: the view `DROP VIEW` drops.
/// Valid for the callback.
#[derive(Debug)]
pub struct ViewDropInput<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_entry_drop_info_handle,
    scope: Scope<'a, T>,
    schema: Schema<T>,
    view: View<T>,
}

scope_accessors!(ViewDropInput);

impl<T: VirtualCatalogCallbacks> ViewDropInput<'_, T> {
    /// Return the schema of the view.
    pub fn schema(&self) -> &Schema<T> {
        &self.schema
    }

    /// Return the view to drop.
    pub fn view(&self) -> &View<T> {
        &self.view
    }

    /// Return whether the statement drops what depends on the view too, as `DROP VIEW ... CASCADE`.
    pub fn is_cascade(&self) -> Result<bool> {
        is_cascade(self.info)
    }
}

fn schema_drop_callback<T: VirtualCatalogDropSchemaCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_entry_drop_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    schema: ffi::duckdb_v2_vcatalog_schema_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;
    // SAFETY: DuckDB only drops schemas of this database.
    let schema = unsafe { Schema::borrowed(schema) }?;

    T::drop_schema(user_data, context, SchemaDropInput { info, scope, schema })
}

fn table_drop_callback<T: VirtualCatalogDropTableCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_entry_drop_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    table: ffi::duckdb_v2_vcatalog_entry_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;
    // SAFETY: DuckDB only drops tables of this database.
    let (table, schema) = unsafe { (Table::borrowed(table)?, schema_of(table)?) };
    let input = TableDropInput {
        info,
        scope,
        schema,
        table,
    };
    T::drop_table(user_data, context, input)
}

fn view_drop_callback<T: VirtualCatalogDropViewCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_entry_drop_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    view: ffi::duckdb_v2_vcatalog_entry_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;
    // SAFETY: DuckDB only drops views of this database.
    let (view, schema) = unsafe { (View::borrowed(view)?, schema_of(view)?) };
    let input = ViewDropInput {
        info,
        scope,
        schema,
        view,
    };
    T::drop_view(user_data, context, input)
}

impl<T: VirtualCatalogDropSchemaCallbacks> VirtualCatalogBuilder<T> {
    /// Drop schemas through [`VirtualCatalogDropSchemaCallbacks`].
    ///
    /// Without this `DROP SCHEMA` and `CREATE OR REPLACE SCHEMA` fail as not supported.
    pub fn with_drop_schema(mut self) -> Self {
        self.schema_drop_callback = callback_trampoline! {
            T = VirtualCatalogDropSchemaCallbacks,
            args = (
                info: ffi::duckdb_v2_vcatalog_entry_drop_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
                schema: ffi::duckdb_v2_vcatalog_schema_handle,
            ),
            exec = schema_drop_callback,
        };
        self
    }
}

impl<T: VirtualCatalogDropTableCallbacks> VirtualCatalogBuilder<T> {
    /// Drop tables through [`VirtualCatalogDropTableCallbacks`].
    ///
    /// Without this `DROP TABLE` and `CREATE OR REPLACE TABLE` fail as not supported.
    pub fn with_drop_table(mut self) -> Self {
        self.table_drop_callback = callback_trampoline! {
            T = VirtualCatalogDropTableCallbacks,
            args = (
                info: ffi::duckdb_v2_vcatalog_entry_drop_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
                table: ffi::duckdb_v2_vcatalog_entry_handle,
            ),
            exec = table_drop_callback,
        };
        self
    }
}

impl<T: VirtualCatalogDropViewCallbacks> VirtualCatalogBuilder<T> {
    /// Drop views through [`VirtualCatalogDropViewCallbacks`].
    ///
    /// Without this `DROP VIEW` and `CREATE OR REPLACE VIEW` fail as not supported.
    pub fn with_drop_view(mut self) -> Self {
        self.view_drop_callback = callback_trampoline! {
            T = VirtualCatalogDropViewCallbacks,
            args = (
                info: ffi::duckdb_v2_vcatalog_entry_drop_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
                view: ffi::duckdb_v2_vcatalog_entry_handle,
            ),
            exec = view_drop_callback,
        };
        self
    }
}

/// Drops the schemas `DROP SCHEMA` asks for, and those `CREATE OR REPLACE SCHEMA` replaces.
///
/// DuckDB resolves `IF EXISTS` itself, so this only runs for a schema the find callback found; never
/// for `main`. What becomes of its tables and views is up to the implementation. Enable it with
/// [`VirtualCatalogBuilder::with_drop_schema`].
pub trait VirtualCatalogDropSchemaCallbacks: VirtualCatalogCallbacks {
    /// **Drop schema:** drop [`SchemaDropInput::schema`] from the backing store, and let go of it.
    fn drop_schema(&self, context: &Context, input: SchemaDropInput<'_, Self>) -> Result<()>;
}

/// Drops the tables `DROP TABLE` asks for, and those `CREATE OR REPLACE TABLE` replaces.
///
/// Only runs for a table the find callback found. Enable it with [`VirtualCatalogBuilder::with_drop_table`].
pub trait VirtualCatalogDropTableCallbacks: VirtualCatalogCallbacks {
    /// **Drop table:** drop [`TableDropInput::table`] from the backing store, and let go of it.
    fn drop_table(&self, context: &Context, input: TableDropInput<'_, Self>) -> Result<()>;
}

/// Drops the views `DROP VIEW` asks for, and those `CREATE OR REPLACE VIEW` replaces.
///
/// Only runs for a view the find callback found. Enable it with [`VirtualCatalogBuilder::with_drop_view`].
pub trait VirtualCatalogDropViewCallbacks: VirtualCatalogCallbacks {
    /// **Drop view:** drop [`ViewDropInput::view`] from the backing store, and let go of it.
    fn drop_view(&self, context: &Context, input: ViewDropInput<'_, Self>) -> Result<()>;
}
