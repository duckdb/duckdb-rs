use std::{ffi::c_void, marker::PhantomData, ptr::NonNull};

use super::{Database, TableScan, VirtualCatalogCallbacks};
use crate::{
    AsRaw, DropHandle, Result,
    builder_helpers::{OpaqueHandle, ffi_enum_redeclaration},
    check_api_call,
    error::Error,
    ffi,
    logical_type::LogicalType,
    raw::RawExt,
    str_from_tuple,
};

ffi_enum_redeclaration! {
    /// The kind of an entry of a schema: tables and views share a namespace.
    pub enum EntryKind <- ffi::DUCKDB_V2_VCATALOG_ENTRY_KIND {
        /// A table, read with a [`TableScan`]. As the kind of a listing, tables and views.
        Table = DUCKDB_V2_VCATALOG_ENTRY_KIND_TABLE,
        /// A view, a query DuckDB runs in place of the reference to it.
        View = DUCKDB_V2_VCATALOG_ENTRY_KIND_VIEW,
    }
}

#[derive(Debug, AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_vcatalog_schema_builder_destroy)]
struct SchemaBuilderHandle(ffi::duckdb_v2_vcatalog_schema_builder_handle);

#[derive(Debug, AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_vcatalog_table_builder_destroy)]
struct TableBuilderHandle(ffi::duckdb_v2_vcatalog_table_builder_handle);

#[derive(Debug, AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_vcatalog_view_builder_destroy)]
struct ViewBuilderHandle(ffi::duckdb_v2_vcatalog_view_builder_handle);

/// A C schema or entry handle, whose state the C API owns.
trait CatalogHandle: Copy {
    fn state(self) -> Result<*mut c_void>;

    fn destroy(self);
}

impl CatalogHandle for ffi::duckdb_v2_vcatalog_schema_handle {
    fn state(self) -> Result<*mut c_void> {
        check_api_call!(ffi::duckdb_v2_vcatalog_schema_get_state, self, RET)
    }

    fn destroy(mut self) {
        // SAFETY: only the owner destroys the handle, once.
        unsafe { ffi::duckdb_v2_vcatalog_schema_destroy(&mut self) };
    }
}

impl CatalogHandle for ffi::duckdb_v2_vcatalog_entry_handle {
    fn state(self) -> Result<*mut c_void> {
        check_api_call!(ffi::duckdb_v2_vcatalog_entry_get_state, self, RET)
    }

    fn destroy(mut self) {
        // SAFETY: only the owner destroys the handle, once.
        unsafe { ffi::duckdb_v2_vcatalog_entry_destroy(&mut self) };
    }
}

/// A built schema, table or view, and the state its C handle owns.
///
/// The owner, which [`Schema::new`] and the builders return, destroys the handle when dropped.
/// Borrowed ones, which callbacks receive for the handles DuckDB passes them, own nothing.
struct BuiltItem<H: CatalogHandle, S: Send + Sync + 'static> {
    handle: H,
    state: NonNull<S>,
    owned: bool,
}

// SAFETY: the handle is immutable once built and the state is `Send + Sync`.
unsafe impl<H: CatalogHandle, S: Send + Sync + 'static> Send for BuiltItem<H, S> {}
unsafe impl<H: CatalogHandle, S: Send + Sync + 'static> Sync for BuiltItem<H, S> {}

impl<H: CatalogHandle, S: Send + Sync + 'static> BuiltItem<H, S> {
    fn new(state: S, build: impl FnOnce(&mut ffi::duckdb_v2_opaque) -> Result<H>) -> Result<Self> {
        let handle = build(&mut OpaqueHandle::new(state).to_handle())?;
        let mut built = Self {
            handle,
            state: NonNull::dangling(),
            owned: true,
        };
        // On failure, dropping `built` destroys the handle without reading the state.
        built.state = Self::state_of(handle)?;
        Ok(built)
    }

    /// # Safety
    /// `handle` must have been built by [`Self::new`] with an `S`, and must outlive the borrowed item.
    unsafe fn borrowed(handle: H) -> Result<Self> {
        Ok(Self {
            handle,
            state: Self::state_of(handle)?,
            owned: false,
        })
    }

    fn state_of(handle: H) -> Result<NonNull<S>> {
        NonNull::new(handle.state()?.cast()).ok_or_else(|| Error::internal("the catalog entry has no state"))
    }

    fn state(&self) -> &S {
        // SAFETY: the C handle owns the state, and outlives every borrowed item.
        unsafe { self.state.as_ref() }
    }
}

impl<H: CatalogHandle, S: Send + Sync + 'static> Drop for BuiltItem<H, S> {
    fn drop(&mut self) {
        // REVIEW(okruitho-0y32): DuckDB may still use a dropped schema or entry in a transaction that found
        // it, e.g. another connection scanning a table this one drops. Destroying it here is then a
        // use-after-free; the C API should keep handed-out entries alive itself.
        if self.owned {
            self.handle.destroy();
        }
    }
}

fn entry_name<'a>(handle: ffi::duckdb_v2_vcatalog_entry_handle) -> Result<&'a str> {
    check_api_call!(ffi::duckdb_v2_vcatalog_entry_get_name, handle, RET, RET_2).map(str_from_tuple)
}

/// A schema of a database, which finds and lists its tables and views.
///
/// A schema named `main`, in any case, is internal, as DuckDB's own: it cannot be dropped or replaced.
pub struct Schema<T: VirtualCatalogCallbacks>(BuiltItem<ffi::duckdb_v2_vcatalog_schema_handle, T::SchemaState>);

impl<T: VirtualCatalogCallbacks> Schema<T> {
    /// Build a schema of `database` named `name`. It is visible once a callback hands it to DuckDB.
    pub fn new(database: &Database<'_, T>, name: &str, state: T::SchemaState) -> Result<Self> {
        let mut builder = SchemaBuilderHandle(check_api_call!(
            ffi::duckdb_v2_vcatalog_schema_builder_create,
            database.handle,
            name.as_ptr().cast(),
            name.len() as u64,
            RET
        )?);

        BuiltItem::new(state, |opaque| {
            check_api_call!(ffi::duckdb_v2_vcatalog_schema_builder_set_state, builder.raw(), opaque)?;
            check_api_call!(ffi::duckdb_v2_vcatalog_schema_builder_build, &mut builder.0, RET)
        })
        .map(Schema)
    }

    /// # Safety
    /// `handle` must be a schema built for `T` that outlives the borrowed one.
    pub(super) unsafe fn borrowed(handle: ffi::duckdb_v2_vcatalog_schema_handle) -> Result<Self> {
        // SAFETY: the caller guarantees the schema was built by `Schema::new`.
        unsafe { BuiltItem::borrowed(handle) }.map(Schema)
    }

    pub(super) fn raw(&self) -> ffi::duckdb_v2_vcatalog_schema_handle {
        self.0.handle
    }

    /// Return the name of the schema.
    pub fn name(&self) -> Result<&str> {
        check_api_call!(ffi::duckdb_v2_vcatalog_schema_get_name, self.raw(), RET, RET_2).map(str_from_tuple)
    }

    /// Return the state the schema was built with.
    pub fn state(&self) -> &T::SchemaState {
        self.0.state()
    }
}

impl<T: VirtualCatalogCallbacks> std::fmt::Debug for Schema<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Schema").field(&self.name().unwrap_or_default()).finish()
    }
}

/// A table of a schema, read with the [`TableScan`] it was built with.
pub struct Table<T: VirtualCatalogCallbacks>(BuiltItem<ffi::duckdb_v2_vcatalog_entry_handle, T::TableState>);

impl<T: VirtualCatalogCallbacks> Table<T> {
    /// # Safety
    /// `handle` must be a table built for `T` that outlives the borrowed one.
    pub(super) unsafe fn borrowed(handle: ffi::duckdb_v2_vcatalog_entry_handle) -> Result<Self> {
        // SAFETY: the caller guarantees the table was built by `TableBuilder::build`.
        unsafe { BuiltItem::borrowed(handle) }.map(Table)
    }

    pub(super) fn raw(&self) -> ffi::duckdb_v2_vcatalog_entry_handle {
        self.0.handle
    }

    /// Return the name of the table.
    pub fn name(&self) -> Result<&str> {
        entry_name(self.raw())
    }

    /// Return the state the table was built with.
    pub fn state(&self) -> &T::TableState {
        self.0.state()
    }

    /// Return the number of columns.
    pub fn column_count(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_vcatalog_entry_get_column_count, self.raw(), RET).map(|count| count as usize)
    }

    /// Return the name of the column at `index`.
    pub fn column_name(&self, index: usize) -> Result<&str> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_entry_get_column_name,
            self.raw(),
            index as u64,
            RET,
            RET_2
        )
        .map(str_from_tuple)
    }

    /// Return the type of the column at `index`.
    pub fn column_type(&self, index: usize) -> Result<LogicalType> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_entry_get_column_type,
            self.raw(),
            index as u64,
            RET
        )
        .map(|handle| LogicalType { handle })
    }

    /// Return whether the column at `index` is declared `NOT NULL`.
    pub fn is_column_not_null(&self, index: usize) -> Result<bool> {
        check_api_call!(
            ffi::duckdb_v2_vcatalog_entry_is_column_not_null,
            self.raw(),
            index as u64,
            RET
        )
    }
}

impl<T: VirtualCatalogCallbacks> std::fmt::Debug for Table<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Table").field(&self.name().unwrap_or_default()).finish()
    }
}

/// A view of a schema, whose query DuckDB binds wherever a statement refers to it.
///
/// The query resolves unqualified names in the database and schema of the view first.
pub struct View<T: VirtualCatalogCallbacks>(BuiltItem<ffi::duckdb_v2_vcatalog_entry_handle, T::ViewState>);

impl<T: VirtualCatalogCallbacks> View<T> {
    /// # Safety
    /// `handle` must be a view built for `T` that outlives the borrowed one.
    pub(super) unsafe fn borrowed(handle: ffi::duckdb_v2_vcatalog_entry_handle) -> Result<Self> {
        // SAFETY: the caller guarantees the view was built by `ViewBuilder::build`.
        unsafe { BuiltItem::borrowed(handle) }.map(View)
    }

    pub(super) fn raw(&self) -> ffi::duckdb_v2_vcatalog_entry_handle {
        self.0.handle
    }

    /// Return the name of the view.
    pub fn name(&self) -> Result<&str> {
        entry_name(self.raw())
    }

    /// Return the state the view was built with.
    pub fn state(&self) -> &T::ViewState {
        self.0.state()
    }
}

impl<T: VirtualCatalogCallbacks> std::fmt::Debug for View<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("View").field(&self.name().unwrap_or_default()).finish()
    }
}

/// Return the schema `entry` was built in.
///
/// # Safety
/// `entry` must be built for `T`, and its schema must outlive the borrowed one.
pub(super) unsafe fn schema_of<T: VirtualCatalogCallbacks>(
    entry: ffi::duckdb_v2_vcatalog_entry_handle,
) -> Result<Schema<T>> {
    let schema = check_api_call!(ffi::duckdb_v2_vcatalog_entry_get_schema, entry, RET)?;
    // SAFETY: the entry was built in a schema of the same database.
    unsafe { Schema::borrowed(schema) }
}

/// What a [`Table`] is built from: its name, columns, constraints and the scan it is read with.
///
/// Columns are numbered in the order they are added. DuckDB reports defaults, `NOT NULL` and other
/// constraints, e.g. in `DESCRIBE` and `duckdb_constraints()`, but never checks the scanned rows against them.
pub struct TableBuilder<'a, T> {
    name: String,
    columns: Vec<(String, LogicalType)>,
    not_null: Vec<usize>,
    defaults: Vec<(usize, String)>,
    constraints: Vec<String>,
    comment: Option<String>,
    column_comments: Vec<(usize, String)>,
    scan: Option<&'a TableScan<T>>,
}

impl<'a, T: VirtualCatalogCallbacks> TableBuilder<'a, T> {
    /// Create a builder for a table named `name`.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            columns: Vec::new(),
            not_null: Vec::new(),
            defaults: Vec::new(),
            constraints: Vec::new(),
            comment: None,
            column_comments: Vec::new(),
            scan: None,
        }
    }

    /// Append a column; a table needs at least one, and their names must differ.
    pub fn add_column(mut self, name: impl Into<String>, logical_type: LogicalType) -> Self {
        self.columns.push((name.into(), logical_type));
        self
    }

    /// Declare the column at `index` `NOT NULL`.
    pub fn set_column_not_null(mut self, index: usize) -> Self {
        self.not_null.push(index);
        self
    }

    /// Set the default of the column at `index` as the SQL of an expression, e.g. `5` or `now()`.
    pub fn set_column_default(mut self, index: usize, sql: impl Into<String>) -> Self {
        self.defaults.push((index, sql.into()));
        self
    }

    /// Add a table constraint as SQL, e.g. `PRIMARY KEY (id)` or `CHECK (x > 0)`, naming added columns.
    /// A `PRIMARY KEY` also declares its columns `NOT NULL`.
    pub fn add_constraint(mut self, sql: impl Into<String>) -> Self {
        self.constraints.push(sql.into());
        self
    }

    /// Set the comment shown e.g. by `duckdb_tables()`.
    pub fn set_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }

    /// Set the comment of the column at `index`, shown e.g. by `duckdb_columns()`.
    pub fn set_column_comment(mut self, index: usize, comment: impl Into<String>) -> Self {
        self.column_comments.push((index, comment.into()));
        self
    }

    /// Set how the table is read; a table without a scan fails every statement that reads it.
    pub fn set_scan(mut self, scan: &'a TableScan<T>) -> Self {
        self.scan = Some(scan);
        self
    }

    fn configure(&self, builder: &TableBuilderHandle) -> Result<()> {
        for (name, logical_type) in &self.columns {
            check_api_call!(
                ffi::duckdb_v2_vcatalog_table_builder_add_column,
                builder.raw(),
                name.as_ptr().cast(),
                name.len() as u64,
                logical_type.raw()
            )?;
        }
        for index in &self.not_null {
            check_api_call!(
                ffi::duckdb_v2_vcatalog_table_builder_set_column_not_null,
                builder.raw(),
                *index as u64
            )?;
        }
        for (index, sql) in &self.defaults {
            check_api_call!(
                ffi::duckdb_v2_vcatalog_table_builder_set_column_default,
                builder.raw(),
                *index as u64,
                sql.as_ptr().cast(),
                sql.len() as u64
            )?;
        }
        for sql in &self.constraints {
            check_api_call!(
                ffi::duckdb_v2_vcatalog_table_builder_add_constraint,
                builder.raw(),
                sql.as_ptr().cast(),
                sql.len() as u64
            )?;
        }
        if let Some(comment) = &self.comment {
            check_api_call!(
                ffi::duckdb_v2_vcatalog_table_builder_set_comment,
                builder.raw(),
                comment.as_ptr().cast(),
                comment.len() as u64
            )?;
        }
        for (index, comment) in &self.column_comments {
            check_api_call!(
                ffi::duckdb_v2_vcatalog_table_builder_set_column_comment,
                builder.raw(),
                *index as u64,
                comment.as_ptr().cast(),
                comment.len() as u64
            )?;
        }
        if let Some(scan) = self.scan {
            check_api_call!(
                ffi::duckdb_v2_vcatalog_table_builder_set_scan,
                builder.raw(),
                scan.raw()
            )?;
        }
        Ok(())
    }

    /// Build the table in `schema`. It is visible once a callback hands it to DuckDB.
    pub fn build(self, schema: &Schema<T>, state: T::TableState) -> Result<Table<T>> {
        let mut builder = TableBuilderHandle(check_api_call!(
            ffi::duckdb_v2_vcatalog_table_builder_create,
            schema.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64,
            RET
        )?);
        self.configure(&builder)?;

        BuiltItem::new(state, |opaque| {
            check_api_call!(ffi::duckdb_v2_vcatalog_table_builder_set_state, builder.raw(), opaque)?;
            check_api_call!(ffi::duckdb_v2_vcatalog_table_builder_build, &mut builder.0, RET)
        })
        .map(Table)
    }
}

impl<T> std::fmt::Debug for TableBuilder<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableBuilder")
            .field("name", &self.name)
            .field("columns", &self.columns)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
enum ViewSource {
    Query { name: String, query: String },
    CreateView(String),
}

/// What a [`View`] is built from: its name, its query and the names of its columns.
#[derive(Debug)]
pub struct ViewBuilder<T> {
    source: ViewSource,
    column_aliases: Vec<String>,
    comment: Option<String>,
    _marker: PhantomData<fn() -> T>,
}

impl<T: VirtualCatalogCallbacks> ViewBuilder<T> {
    fn with_source(source: ViewSource) -> Self {
        Self {
            source,
            column_aliases: Vec::new(),
            comment: None,
            _marker: PhantomData,
        }
    }

    /// Create a builder for a view named `name` over `query`, a single `SELECT` in DuckDB's dialect.
    /// The query is bound when the view is used, so the names it refers to need not exist yet.
    pub fn new(name: impl Into<String>, query: impl Into<String>) -> Self {
        Self::with_source(ViewSource::Query {
            name: name.into(),
            query: query.into(),
        })
    }

    /// Create a builder from a `CREATE VIEW` statement, taking its name, column aliases and query.
    /// A database or schema the statement names is ignored.
    pub fn from_sql(create_view: impl Into<String>) -> Self {
        Self::with_source(ViewSource::CreateView(create_view.into()))
    }

    /// Name the next column of the view, in place of the name the query gives it.
    pub fn add_column_alias(mut self, alias: impl Into<String>) -> Self {
        self.column_aliases.push(alias.into());
        self
    }

    /// Set the comment shown e.g. by `duckdb_views()`.
    pub fn set_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }

    fn create(&self, schema: &Schema<T>) -> Result<ViewBuilderHandle> {
        match &self.source {
            ViewSource::Query { name, query } => {
                let builder = ViewBuilderHandle(check_api_call!(
                    ffi::duckdb_v2_vcatalog_view_builder_create,
                    schema.raw(),
                    name.as_ptr().cast(),
                    name.len() as u64,
                    RET
                )?);
                check_api_call!(
                    ffi::duckdb_v2_vcatalog_view_builder_set_query,
                    builder.raw(),
                    query.as_ptr().cast(),
                    query.len() as u64
                )?;
                Ok(builder)
            }
            ViewSource::CreateView(sql) => check_api_call!(
                ffi::duckdb_v2_vcatalog_view_builder_create_from_sql,
                schema.raw(),
                sql.as_ptr().cast(),
                sql.len() as u64,
                RET
            )
            .map(ViewBuilderHandle),
        }
    }

    /// Build the view in `schema`. It is visible once a callback hands it to DuckDB.
    pub fn build(self, schema: &Schema<T>, state: T::ViewState) -> Result<View<T>> {
        let mut builder = self.create(schema)?;
        for alias in &self.column_aliases {
            check_api_call!(
                ffi::duckdb_v2_vcatalog_view_builder_add_column_alias,
                builder.raw(),
                alias.as_ptr().cast(),
                alias.len() as u64
            )?;
        }
        if let Some(comment) = &self.comment {
            check_api_call!(
                ffi::duckdb_v2_vcatalog_view_builder_set_comment,
                builder.raw(),
                comment.as_ptr().cast(),
                comment.len() as u64
            )?;
        }

        BuiltItem::new(state, |opaque| {
            check_api_call!(ffi::duckdb_v2_vcatalog_view_builder_set_state, builder.raw(), opaque)?;
            check_api_call!(ffi::duckdb_v2_vcatalog_view_builder_build, &mut builder.0, RET)
        })
        .map(View)
    }
}
