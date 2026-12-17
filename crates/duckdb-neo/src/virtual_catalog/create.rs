use super::{Schema, Scope, Table, View, VirtualCatalogBuilder, VirtualCatalogCallbacks, borrowed_str};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
    logical_type::LogicalType,
};

fn entry_create_name<'a>(info: ffi::duckdb_v2_vcatalog_entry_create_info_handle) -> Result<&'a str> {
    check_api_call!(ffi::duckdb_v2_vcatalog_entry_create_get_name, info, RET, RET_2).map(borrowed_str)
}

/// What [`VirtualCatalogCreateSchemaCallbacks::create_schema`] works with: the schema `CREATE SCHEMA` asks for.
/// Valid for the callback.
#[derive(Debug)]
pub struct SchemaCreateInput<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_entry_create_info_handle,
    schema_info: ffi::duckdb_v2_vcatalog_schema_create_info_handle,
    scope: Scope<'a, T>,
}

scope_accessors!(SchemaCreateInput);

impl<'a, T: VirtualCatalogCallbacks> SchemaCreateInput<'a, T> {
    /// Return the name of the schema to create, as written in the statement.
    pub fn name(&self) -> Result<&'a str> {
        entry_create_name(self.info)
    }

    /// Report the schema the callback created, built in [`Self::database`].
    pub fn set(&self, schema: &Schema<T>) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_schema_create_set_schema,
            self.schema_info,
            schema.raw()
        )
    }
}

/// What [`VirtualCatalogCreateTableCallbacks::create_table`] works with: the table `CREATE TABLE` describes.
/// Valid for the callback.
#[derive(Debug)]
pub struct TableCreateInput<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_entry_create_info_handle,
    table_info: ffi::duckdb_v2_vcatalog_table_create_info_handle,
    scope: Scope<'a, T>,
    schema: Schema<T>,
}

scope_accessors!(TableCreateInput);

impl<'a, T: VirtualCatalogCallbacks> TableCreateInput<'a, T> {
    /// Return the name of the table to create, as written in the statement.
    pub fn name(&self) -> Result<&'a str> {
        entry_create_name(self.info)
    }

    /// Return the schema to create the table in.
    pub fn schema(&self) -> &Schema<T> {
        &self.schema
    }

    /// Return the number of columns.
    pub fn column_count(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_table_create_get_column_count,
            self.table_info,
            RET
        )
        .map(|count| count as usize)
    }

    /// Return the name of the column at `index`.
    pub fn column_name(&self, index: usize) -> Result<&'a str> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_table_create_get_column_name,
            self.table_info,
            index as u64,
            RET,
            RET_2
        )
        .map(borrowed_str)
    }

    /// Return the type of the column at `index`.
    pub fn column_type(&self, index: usize) -> Result<LogicalType> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_table_create_get_column_type,
            self.table_info,
            index as u64,
            RET
        )
        .map(LogicalType::from_handle)
    }

    /// Return whether the column at `index` is declared `NOT NULL`.
    pub fn is_column_not_null(&self, index: usize) -> Result<bool> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_table_create_is_column_not_null,
            self.table_info,
            index as u64,
            RET
        )
    }

    /// Return the default of the column at `index` as SQL in DuckDB's dialect, or `None` without one.
    pub fn column_default(&self, index: usize) -> Result<Option<&'a str>> {
        let mut sql = std::ptr::null();
        let mut sql_length = 0;
        let mut present = false;
        check_api_call!(
            ffi::duckdb_v2_vcatalog_table_create_get_column_default,
            self.table_info,
            index as u64,
            &mut sql,
            &mut sql_length,
            &mut present
        )?;
        Ok(present.then(|| borrowed_str((sql, sql_length))))
    }

    /// Return the number of constraints besides the `NOT NULL` of columns.
    pub fn constraint_count(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_table_create_get_constraint_count,
            self.table_info,
            RET
        )
        .map(|count| count as usize)
    }

    /// Return the constraint at `index` as SQL of a table constraint, e.g. `PRIMARY KEY(id)`.
    pub fn constraint(&self, index: usize) -> Result<&'a str> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_table_create_get_constraint,
            self.table_info,
            index as u64,
            RET,
            RET_2
        )
        .map(borrowed_str)
    }

    /// Report the table the callback created, built in [`Self::schema`].
    pub fn set(&self, table: &Table<T>) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_table_create_set_entry,
            self.table_info,
            table.raw()
        )
    }
}

/// What [`VirtualCatalogCreateViewCallbacks::create_view`] works with: the view `CREATE VIEW` describes.
/// Valid for the callback.
#[derive(Debug)]
pub struct ViewCreateInput<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_entry_create_info_handle,
    view_info: ffi::duckdb_v2_vcatalog_view_create_info_handle,
    scope: Scope<'a, T>,
    schema: Schema<T>,
}

scope_accessors!(ViewCreateInput);

impl<'a, T: VirtualCatalogCallbacks> ViewCreateInput<'a, T> {
    /// Return the name of the view to create, as written in the statement.
    pub fn name(&self) -> Result<&'a str> {
        entry_create_name(self.info)
    }

    /// Return the schema to create the view in.
    pub fn schema(&self) -> &Schema<T> {
        &self.schema
    }

    /// Return the query of the view as SQL in DuckDB's dialect, as [`ViewBuilder::new`](super::ViewBuilder::new) takes it.
    pub fn query(&self) -> Result<&'a str> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_view_create_get_query,
            self.view_info,
            RET,
            RET_2
        )
        .map(borrowed_str)
    }

    /// Return the number of column aliases, the names of `CREATE VIEW <name> (<alias>, ...)`.
    pub fn column_alias_count(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_view_create_get_column_alias_count,
            self.view_info,
            RET
        )
        .map(|count| count as usize)
    }

    /// Return the column alias at `index`.
    pub fn column_alias(&self, index: usize) -> Result<&'a str> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_view_create_get_column_alias,
            self.view_info,
            index as u64,
            RET,
            RET_2
        )
        .map(borrowed_str)
    }

    /// Report the view the callback created, built in [`Self::schema`].
    pub fn set(&self, view: &View<T>) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_view_create_set_entry,
            self.view_info,
            view.raw()
        )
    }
}

fn schema_create_callback<T: VirtualCatalogCreateSchemaCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_entry_create_info_handle,
    schema_info: ffi::duckdb_v2_vcatalog_schema_create_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;

    let input = SchemaCreateInput {
        info,
        schema_info,
        scope,
    };
    T::create_schema(user_data, context, input)
}

fn table_create_callback<T: VirtualCatalogCreateTableCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_entry_create_info_handle,
    table_info: ffi::duckdb_v2_vcatalog_table_create_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    schema: ffi::duckdb_v2_vcatalog_schema_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;
    // SAFETY: DuckDB only passes schemas of this database.
    let schema = unsafe { Schema::borrowed(schema) }?;

    let input = TableCreateInput {
        info,
        table_info,
        scope,
        schema,
    };
    T::create_table(user_data, context, input)
}

fn view_create_callback<T: VirtualCatalogCreateViewCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_entry_create_info_handle,
    view_info: ffi::duckdb_v2_vcatalog_view_create_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    schema: ffi::duckdb_v2_vcatalog_schema_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;
    // SAFETY: DuckDB only passes schemas of this database.
    let schema = unsafe { Schema::borrowed(schema) }?;

    let input = ViewCreateInput {
        info,
        view_info,
        scope,
        schema,
    };
    T::create_view(user_data, context, input)
}

impl<T: VirtualCatalogCreateSchemaCallbacks> VirtualCatalogBuilder<T> {
    /// Create schemas through [`VirtualCatalogCreateSchemaCallbacks`].
    ///
    /// Without this `CREATE SCHEMA` fails as not supported.
    pub fn with_create_schema(mut self) -> Self {
        self.schema_create_callback = callback_trampoline! {
            T = VirtualCatalogCreateSchemaCallbacks,
            args = (
                info: ffi::duckdb_v2_vcatalog_entry_create_info_handle,
                schema_info: ffi::duckdb_v2_vcatalog_schema_create_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
            ),
            exec = schema_create_callback,
        };
        self
    }
}

impl<T: VirtualCatalogCreateTableCallbacks> VirtualCatalogBuilder<T> {
    /// Create tables through [`VirtualCatalogCreateTableCallbacks`].
    ///
    /// Without this `CREATE TABLE` fails as not supported.
    pub fn with_create_table(mut self) -> Self {
        self.table_create_callback = callback_trampoline! {
            T = VirtualCatalogCreateTableCallbacks,
            args = (
                info: ffi::duckdb_v2_vcatalog_entry_create_info_handle,
                table_info: ffi::duckdb_v2_vcatalog_table_create_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
                schema: ffi::duckdb_v2_vcatalog_schema_handle,
            ),
            exec = table_create_callback,
        };
        self
    }
}

impl<T: VirtualCatalogCreateViewCallbacks> VirtualCatalogBuilder<T> {
    /// Create views through [`VirtualCatalogCreateViewCallbacks`].
    ///
    /// Without this `CREATE VIEW` fails as not supported.
    pub fn with_create_view(mut self) -> Self {
        self.view_create_callback = callback_trampoline! {
            T = VirtualCatalogCreateViewCallbacks,
            args = (
                info: ffi::duckdb_v2_vcatalog_entry_create_info_handle,
                view_info: ffi::duckdb_v2_vcatalog_view_create_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
                schema: ffi::duckdb_v2_vcatalog_schema_handle,
            ),
            exec = view_create_callback,
        };
        self
    }
}

/// Creates the schemas `CREATE SCHEMA` asks for.
///
/// DuckDB resolves `IF NOT EXISTS` and `OR REPLACE` through the find and drop callbacks first, so this
/// only runs for a name that is free. Enable it with [`VirtualCatalogBuilder::with_create_schema`].
pub trait VirtualCatalogCreateSchemaCallbacks: VirtualCatalogCallbacks {
    /// **Create schema:** create the schema in the backing store, keep it, and report it with [`SchemaCreateInput::set`].
    fn create_schema(&self, context: &Context, input: SchemaCreateInput<'_, Self>) -> Result<()>;
}

/// Creates the tables `CREATE TABLE` asks for.
///
/// Only runs for a name that is free, as for schemas. Generated columns and `CREATE TABLE ... AS` are
/// not supported. Enable it with [`VirtualCatalogBuilder::with_create_table`].
pub trait VirtualCatalogCreateTableCallbacks: VirtualCatalogCallbacks {
    /// **Create table:** create the table in the backing store, keep it, and report it with [`TableCreateInput::set`].
    fn create_table(&self, context: &Context, input: TableCreateInput<'_, Self>) -> Result<()>;
}

/// Creates the views `CREATE VIEW` asks for.
///
/// Only runs for a name that is free, as for schemas; `CREATE SECURE VIEW` never reaches it. Enable it
/// with [`VirtualCatalogBuilder::with_create_view`].
pub trait VirtualCatalogCreateViewCallbacks: VirtualCatalogCallbacks {
    /// **Create view:** create the view in the backing store, keep it, and report it with [`ViewCreateInput::set`].
    fn create_view(&self, context: &Context, input: ViewCreateInput<'_, Self>) -> Result<()>;
}
