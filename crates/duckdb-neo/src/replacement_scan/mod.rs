//! Replacing unresolved table references with table functions, column data collections, or subqueries.

use alloc::{collections::BTreeMap, format, string::String};
use core::cell::OnceCell;

use crate::{
    Result,
    builder_helpers::{OpaqueHandle, get_callback_data, register_callback},
    check_api_call,
    column_data_collection::ColumnDataCollection,
    connection::Context,
    error::Error,
    ffi,
    handles::ReplacementScanBuilderLink,
    links::ConnectionOrigin,
    qualified_name::QualifiedName,
    raw::RawExt,
    value::Value,
};

/// Binding callback for unresolved table references.
pub trait ReplacementScanCallbacks: Send + Sync + 'static {
    /// **Bind:** claim, decline, or reject an unresolved table reference.
    ///
    /// Call [`ReplacementScanInput::set_reference`] to claim it, return without
    /// doing so to let the next replacement scan try, or return an error to
    /// reject the query.
    fn scan(&self, context: &Context, input: ReplacementScanInput<'_>) -> Result<()>;
}

/// What [`ReplacementScanCallbacks::scan`] works with: the unresolved table reference and
/// the controls for claiming it. Valid for the callback.
///
/// Use [`Self::set_reference`] to replace it with a table function, column data
/// collection, or subquery. Parameters can be added only after selecting a
/// table function.
#[derive(Debug)]
pub struct ReplacementScanInput<'a> {
    info: ffi::duckdb_v2_replacement_scan_info_handle,
    collections: &'a BTreeMap<String, ColumnDataCollection<'a>>,
    name: OnceCell<QualifiedName>,
}

/// A replacement source for an unresolved table reference, selected with
/// [`ReplacementScanInput::set_reference`].
///
/// The column-data-collection form names a collection added with
/// [`ReplacementScanBuilder::collection`]; the registration keeps it alive for
/// as long as any result or prepared statement reads it.
#[derive(Debug)]
pub enum ReplacementType<'a> {
    /// A table function's name, optionally qualified by schema and catalog.
    Table(QualifiedName),

    /// A `SELECT` statement read instead of the table.
    Subquery(String),

    /// A registered collection, using its explicit column names or `col1`, `col2`, ... if unnamed.
    ColumnDataCollection(&'a str),
}

impl ReplacementScanInput<'_> {
    /// The unresolved table reference, possibly qualified by schema and catalog.
    pub fn name(&self) -> Result<&QualifiedName> {
        if let Some(name) = self.name.get() {
            return Ok(name);
        }
        let name = QualifiedName {
            handle: check_api_call!(ffi::duckdb_v2_replacement_scan_get_name, self.info, RET)?,
        };
        Ok(self.name.get_or_init(|| name))
    }

    /// Append a positional table-function parameter.
    pub fn add_parameter(&self, value: Value) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_replacement_scan_add_argument, self.info, value.handle,)
    }

    /// Add a named table-function parameter.
    pub fn add_parameter_with_name(&self, name: &str, value: Value) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_replacement_scan_add_named_argument,
            self.info,
            name.as_ptr().cast(),
            name.len() as u64,
            value.handle,
        )
    }

    /// Return the collection added to the builder under `name`, if any.
    pub fn collection(&self, name: &str) -> Option<&ColumnDataCollection<'_>> {
        self.collections.get(name)
    }

    /// Claim the reference with a table function, column data collection, or SELECT subquery.
    ///
    /// Returns an error if a different replacement kind has already claimed the
    /// reference, or if no collection was registered under the given name. A
    /// subquery must contain exactly one SELECT statement.
    pub fn set_reference(&self, replacement_type: ReplacementType<'_>) -> Result<()> {
        match replacement_type {
            ReplacementType::Table(name) => {
                check_api_call!(ffi::duckdb_v2_replacement_scan_set_function_name, self.info, name.raw())
            }
            ReplacementType::Subquery(query) => {
                check_api_call!(
                    ffi::duckdb_v2_replacement_scan_set_subquery,
                    self.info,
                    query.as_ptr().cast(),
                    query.len() as u64
                )
            }
            ReplacementType::ColumnDataCollection(name) => {
                let cdc = self.registered_collection(name)?;

                let (names, name_lengths) =
                    crate::ffi_str::str_arrays(cdc.column_names.iter().flatten().map(String::as_str));

                check_api_call!(
                    ffi::duckdb_v2_replacement_scan_set_collection,
                    self.info,
                    cdc.raw(),
                    names.as_ptr(),
                    name_lengths.as_ptr(),
                    names.len() as u64
                )
            }
        }
    }

    /// Set the replacement's alias unless the query supplies one.
    pub fn set_alias(&self, name: &str) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_replacement_scan_set_alias,
            self.info,
            name.as_ptr().cast(),
            name.len() as u64
        )
    }

    fn registered_collection(&self, name: &str) -> Result<&ColumnDataCollection<'_>> {
        self.collection(name).ok_or_else(|| {
            Error::invalid_input(format!(
                "No collection named \"{name}\" is registered on this replacement scan"
            ))
        })
    }
}

/// What the registration owns: the callback and the collections it can claim references with.
#[derive(Debug)]
struct ReplacementScanData<'conn, T> {
    implementation: T,
    collections: BTreeMap<String, ColumnDataCollection<'conn>>,
}

fn replacement_callback<T: ReplacementScanCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_replacement_scan_info_handle,
) -> Result<()> {
    let data = get_callback_data!(
        &ReplacementScanData<'_, T>,
        ffi::duckdb_v2_replacement_scan_get_user_data,
        info
    )?;

    let input = ReplacementScanInput {
        info,
        collections: &data.collections,
        name: OnceCell::new(),
    };

    data.implementation.scan(context, input)
}

/// Registers a replacement scan callback.
///
/// Callbacks are consulted when binding cannot resolve a table name, in
/// registration order within each scope. Connection-local scans run before
/// instance-wide scans; the first to claim the reference wins.
///
/// A connection-local scan lives until that connection closes; an instance-wide scan
/// is visible to all connections until the instance closes.
///
/// The registration owns the callback and any collections added with
/// [`Self::collection`] until then.
#[derive(Debug)]
pub struct ReplacementScanBuilder<'conn, T> {
    implementation: T,
    collections: BTreeMap<String, ColumnDataCollection<'conn>>,
}

impl<'conn, T> ReplacementScanBuilder<'conn, T>
where
    T: ReplacementScanCallbacks,
{
    /// Create a builder from its callback implementation.
    pub fn new(implementation: T) -> Self {
        Self {
            implementation,
            collections: BTreeMap::new(),
        }
    }

    /// Hand `collection` to the scan under `name`, replacing any collection already added under it.
    ///
    /// The callback claims references with it through [`ReplacementType::ColumnDataCollection`].
    /// The scan must be registered on the connection the collection was created from.
    pub fn collection(mut self, name: impl Into<String>, collection: ColumnDataCollection<'conn>) -> Self {
        self.collections.insert(name.into(), collection);
        self
    }

    /// Register through a connection or instance, consuming the builder.
    ///
    /// Returns an error if a collection was not created from `link`: only a
    /// connection can register collections, and only its own.
    ///
    /// Register instance-wide scans before issuing queries: registering while
    /// other connections bind is not thread-safe.
    #[allow(private_bounds)]
    pub fn register<C: ReplacementScanBuilderLink + ConnectionOrigin>(self, link: &C) -> Result<()> {
        let origin = link.connection_origin();

        if let Some((name, _)) = self
            .collections
            .iter()
            .find(|(_, collection)| origin.is_none() || collection.origin != origin)
        {
            return Err(Error::invalid_input(format!(
                "Collection \"{name}\" can only be registered on a replacement scan of the connection it was created from"
            )));
        }

        // Registration erases 'conn; its connection owns the collections through teardown.
        let data = OpaqueHandle::new(ReplacementScanData {
            implementation: self.implementation,
            collections: self.collections,
        });

        let handle = link.create_replacement_scan_handle()?;

        register_callback! {
            T = ReplacementScanCallbacks,
            cb = ffi::duckdb_v2_replacement_scan_set_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_replacement_scan_info_handle),
            exec = replacement_callback,
        }?;

        check_api_call!(
            ffi::duckdb_v2_replacement_scan_set_user_data,
            handle.raw(),
            &mut data.to_handle()
        )?;

        link.register_replacement_scan_handle(handle)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
