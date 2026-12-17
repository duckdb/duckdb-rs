use std::{any::Any, marker::PhantomData};

use super::{Database, Scope, Table, VirtualCatalogCallbacks};
use crate::{
    AsRaw, DropHandle, Result,
    builder_helpers::{get_callback_data, into_opaque, register_callback},
    check_api_call,
    connection::{Context, HasFactory},
    data_source::{DataSourceBuilder, DataSourceCallbacks},
    ffi,
    handles::TableFunctionBuilderHandle,
    raw::RawExt,
    table_function::OrderPreservation,
};

/// How the tables of a database are read: a data source shared by every table it is set on.
///
/// Set it on tables with [`TableBuilder::set_scan`](super::TableBuilder::set_scan); a table keeps what it
/// needs, so the scan may be dropped afterwards. Build one with [`TableScanBuilder`].
#[derive(AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_vcatalog_scan_destroy)]
pub struct TableScan<T> {
    handle: ffi::duckdb_v2_vcatalog_scan_handle,
    _marker: PhantomData<fn() -> T>,
}

// SAFETY: a built scan is immutable; tables take a snapshot of it.
unsafe impl<T> Send for TableScan<T> {}
unsafe impl<T> Sync for TableScan<T> {}

impl<T> std::fmt::Debug for TableScan<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableScan").field("handle", &self.handle).finish()
    }
}

/// Builds the [`TableScan`] the tables of a database are read with.
///
/// The data source runs as it does for a table function without parameters, whose columns are those
/// of the table being scanned. [`VirtualCatalogScanCallbacks::bind_scan`] binds every scan in place
/// of a table function's bind callback.
#[derive(Debug)]
pub struct TableScanBuilder<S: DataSourceCallbacks> {
    data_source: DataSourceBuilder<S>,
    name: Option<String>,
    projection_pushdown: bool,
}

impl<S: DataSourceCallbacks> TableScanBuilder<S> {
    /// Create a builder that reads the tables with `data_source`.
    pub fn new(data_source: DataSourceBuilder<S>) -> Self {
        Self {
            data_source,
            name: None,
            projection_pushdown: false,
        }
    }

    /// Set the name `EXPLAIN` shows for the scan.
    pub fn set_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Enable or disable projection pushdown, as for
    /// [`TableFunctionBuilder::with_projection_pushdown`](crate::table_function::TableFunctionBuilder::with_projection_pushdown).
    pub fn with_projection_pushdown(mut self, projection_pushdown: bool) -> Self {
        self.projection_pushdown = projection_pushdown;
        self
    }

    /// Build the scan for the tables of `database`, through the factory of a callback's context.
    pub fn build<T, C>(self, link: &C, database: &Database<'_, T>) -> Result<TableScan<T>>
    where
        T: VirtualCatalogScanCallbacks<ScanData = S::BindData>,
        C: HasFactory + ?Sized,
    {
        let function = TableFunctionBuilderHandle::create(link)?;
        if let Some(name) = &self.name {
            check_api_call!(
                ffi::duckdb_v2_table_function_set_name,
                function.raw(),
                name.as_ptr().cast(),
                name.len() as u64
            )?;
        }
        check_api_call!(
            ffi::duckdb_v2_table_function_set_projection_pushdown,
            function.raw(),
            self.projection_pushdown
        )?;
        let data_source = self.data_source.build(link)?;
        check_api_call!(
            ffi::duckdb_v2_table_function_set_data_source,
            function.raw(),
            data_source.raw()
        )?;

        let scan = TableScan {
            handle: check_api_call!(
                ffi::duckdb_v2_vcatalog_scan_create,
                database.handle,
                function.raw(),
                RET
            )?,
            _marker: PhantomData,
        };

        register_callback! {
            T = VirtualCatalogScanCallbacks,
            cb = ffi::duckdb_v2_vcatalog_scan_set_bind_callback,
            handle = scan.raw(),
            args = (
                info: ffi::duckdb_v2_vcatalog_table_scan_bind_info_handle,
                database: ffi::duckdb_v2_vcatalog_database_handle,
                transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
                table: ffi::duckdb_v2_vcatalog_entry_handle,
            ),
            exec = scan_bind_callback,
        }?;

        Ok(scan)
    }
}

/// What [`VirtualCatalogScanCallbacks::bind_scan`] works with: a scan of a table being bound.
/// Valid for the callback.
#[derive(Debug)]
pub struct ScanBindInput<'a, T: VirtualCatalogCallbacks> {
    info: ffi::duckdb_v2_vcatalog_table_scan_bind_info_handle,
    scope: Scope<'a, T>,
    table: Table<T>,
}

scope_accessors!(ScanBindInput);

impl<T: VirtualCatalogCallbacks> ScanBindInput<'_, T> {
    /// Return the table being scanned.
    pub fn table(&self) -> &Table<T> {
        &self.table
    }

    /// Hint the number of rows the scan produces to the optimizer; a different count is not an error.
    /// Setting `is_exact` also makes the estimate an upper bound.
    pub fn set_cardinality(&self, cardinality: usize, is_exact: bool) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_table_scan_bind_set_cardinality,
            self.info,
            cardinality as u64,
            is_exact
        )
    }

    /// Set the order guarantee of the produced rows; defaults to [`OrderPreservation::Insertion`].
    pub fn set_order(&self, order: OrderPreservation) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_table_scan_bind_set_order_preservation,
            self.info,
            order.into()
        )
    }
}

fn scan_bind_callback<T: VirtualCatalogScanCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_vcatalog_table_scan_bind_info_handle,
    database: ffi::duckdb_v2_vcatalog_database_handle,
    transaction: ffi::duckdb_v2_vcatalog_transaction_handle,
    table: ffi::duckdb_v2_vcatalog_entry_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_vcatalog_database_get_user_data, database)?;
    let scope = Scope::new(database, transaction)?;
    // SAFETY: DuckDB only scans tables of this database.
    let table = unsafe { Table::borrowed(table) }?;

    let scan_data = T::bind_scan(user_data, context, ScanBindInput { info, scope, table })?;

    check_api_call!(
        ffi::duckdb_v2_vcatalog_table_scan_bind_set_bind_data,
        info,
        &mut into_opaque(scan_data)
    )
}

/// Binds the scans of the tables of a database, in place of a table function's bind callback.
///
/// Every [`TableScan`] is bound by this callback. It runs for every reference to a table in a
/// statement, and again each time a prepared statement runs, so the scan data never outlives its
/// transaction. The callbacks of the data source do not receive the transaction: put what they need
/// of it in the scan data.
pub trait VirtualCatalogScanCallbacks: VirtualCatalogCallbacks {
    /// Data the data source reads as its bind data.
    type ScanData: Any + Send + Sync;

    /// **Bind scan:** create the scan data of [`ScanBindInput::table`].
    fn bind_scan(&self, context: &Context, input: ScanBindInput<'_, Self>) -> Result<Self::ScanData>;
}
