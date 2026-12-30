use core::{marker::PhantomData, mem::MaybeUninit};

use super::{
    IndexFilterStrategy, IndexTypeBuilder, IndexTypeCallbacks,
    info::{IndexInfo, index_input},
};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, from_raw_parts, get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
    value::Value,
};

/// Answers filters from an index. Enable it with [`IndexTypeBuilder::with_scan`]; without it the
/// index is maintained but never read.
///
/// The callbacks may run concurrently on one index, but never while it is changed.
pub trait IndexTypeScanCallbacks: IndexTypeCallbacks {
    /// The state of one scan, dropped when it ends, fails or is abandoned.
    type ScanState: Send + 'static;

    /// Start a scan for [`IndexScanInitInput::scan_keys`], or return `None` to decline it. Decline scans that
    /// are not selective: fetching much of a table by row id is slower than scanning it.
    fn scan_init(
        &self,
        context: &Context,
        input: IndexScanInitInput<'_>,
        state: &Self::State,
    ) -> Result<Option<Self::ScanState>>;

    /// The number of distinct rows above which DuckDB abandons the scan and reads the table instead, called
    /// after `scan_init` unless that declined. `None` sets no limit.
    fn row_limit(
        &self,
        _context: &Context,
        _input: IndexScanInitInput<'_>,
        _state: &Self::State,
        _scan_state: &Self::ScanState,
    ) -> Result<Option<usize>> {
        Ok(None)
    }

    /// Write the next row ids to `output`; writing none ends the scan. They may repeat and come in any order,
    /// and may include rows that do not match, but must include every row that matches all scan keys.
    fn scan(
        &self,
        context: &Context,
        input: IndexScanInput<'_>,
        state: &Self::State,
        scan_state: &mut Self::ScanState,
        output: &mut IndexScanOutput<'_>,
    ) -> Result<()>;
}

index_input! {
    /// What [`IndexTypeScanCallbacks::scan_init`] and [`IndexTypeScanCallbacks::row_limit`] work with,
    /// valid for the callback.
    pub struct IndexScanInitInput<'a>(ffi::duckdb_v2_index_scan_init_info_handle) {}
}

impl<'a> IndexScanInitInput<'a> {
    /// The filters that match a strategy, at least one. They may repeat or contradict each other.
    pub fn scan_keys(&self) -> Result<impl ExactSizeIterator<Item = IndexScanKey<'a>> + use<'a>> {
        let handle = check_api_call!(ffi::duckdb_v2_index_scan_init_info_get_scan_keys, self.handle, RET)?;
        let count = check_api_call!(ffi::duckdb_v2_index_scan_keys_get_count, handle, RET)?;

        Ok((0..count as usize).map(move |index| IndexScanKey {
            handle,
            index: index as ffi::idx_t,
            _callback: PhantomData,
        }))
    }

    /// The number of rows in the table, to estimate how selective the scan is.
    pub fn table_row_count(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_index_scan_init_info_get_table_row_count,
            self.handle,
            RET
        )
        .map(|count| count as usize)
    }
}

/// A filter of the query that matches an [`IndexFilterStrategy`].
#[derive(Debug)]
pub struct IndexScanKey<'a> {
    handle: ffi::duckdb_v2_index_scan_keys_handle,
    index: ffi::idx_t,
    _callback: PhantomData<&'a ()>,
}

impl IndexScanKey<'_> {
    /// The id of the strategy the filter matches.
    pub fn strategy_id(&self) -> Result<u64> {
        check_api_call!(
            ffi::duckdb_v2_index_scan_keys_get_strategy,
            self.handle,
            self.index,
            RET
        )
    }

    /// Which key of the index the filter applies to.
    pub fn key_index(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_index_scan_keys_get_key_index,
            self.handle,
            self.index,
            RET
        )
        .map(|index| index as usize)
    }

    /// Whether the filter is a hint the query does not depend on, such as one a join derived.
    pub fn is_optional(&self) -> Result<bool> {
        check_api_call!(ffi::duckdb_v2_index_scan_keys_is_optional, self.handle, self.index, RET)
    }

    /// The number of arguments besides the key, so one for a comparison.
    pub fn argument_count(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_index_scan_keys_get_argument_count,
            self.handle,
            self.index,
            RET
        )
        .map(|count| count as usize)
    }

    /// The constant at `index` among the arguments besides the key, which can be NULL.
    pub fn argument(&self, index: usize) -> Result<Value> {
        check_api_call!(
            ffi::duckdb_v2_index_scan_keys_get_argument,
            self.handle,
            self.index,
            index as ffi::idx_t,
            RET
        )
        .map(|handle| Value { handle })
    }
}

index_input! {
    /// What [`IndexTypeScanCallbacks::scan`] works with, valid for the callback.
    pub struct IndexScanInput<'a>(ffi::duckdb_v2_index_scan_info_handle) {}
}

/// Where [`IndexTypeScanCallbacks::scan`] puts the row ids it finds.
/// It counts them, which tells DuckDB how many were found.
#[derive(Debug)]
pub struct IndexScanOutput<'a> {
    row_ids: &'a mut [MaybeUninit<i64>],
    written: usize,
}

impl<'a> IndexScanOutput<'a> {
    pub(super) fn new(row_ids: &'a mut [MaybeUninit<i64>]) -> Self {
        Self { row_ids, written: 0 }
    }

    /// How many more row ids fit.
    pub fn remaining(&self) -> usize {
        self.row_ids.len() - self.written
    }

    /// How many row ids were written so far.
    pub fn written(&self) -> usize {
        self.written
    }

    /// Append as many of `row_ids` as fit, returning how many that was.
    pub fn write(&mut self, row_ids: &[i64]) -> usize {
        self.write_iter(&mut row_ids.iter().copied())
    }

    /// Append row ids until the space or `row_ids` runs out, returning how many that was.
    /// What does not fit stays in the iterator, so a scan state can be the iterator itself.
    pub fn write_iter(&mut self, row_ids: &mut impl Iterator<Item = i64>) -> usize {
        let start = self.written;
        for (slot, row_id) in self.row_ids[start..].iter_mut().zip(row_ids) {
            slot.write(row_id);
            self.written += 1;
        }
        self.written - start
    }
}

impl<T: IndexTypeScanCallbacks> IndexTypeBuilder<T> {
    /// Answer the filters that match one of `strategies` through [`IndexTypeScanCallbacks`].
    pub fn with_scan(mut self, strategies: impl IntoIterator<Item = IndexFilterStrategy>) -> Self {
        self.strategies = strategies.into_iter().collect();
        self.opt_callbacks.scan_init = callback_trampoline! {
            T = IndexTypeScanCallbacks,
            args = (
                info: ffi::duckdb_v2_index_info_handle,
                init: ffi::duckdb_v2_index_scan_init_info_handle,
            ),
            exec = scan_init_callback,
        };
        self.opt_callbacks.scan = callback_trampoline! {
            T = IndexTypeScanCallbacks,
            args = (
                info: ffi::duckdb_v2_index_info_handle,
                scan: ffi::duckdb_v2_index_scan_info_handle,
            ),
            exec = scan_callback,
        };
        self
    }
}

fn scan_init_callback<T: IndexTypeScanCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_index_info_handle,
    init: ffi::duckdb_v2_index_scan_init_info_handle,
) -> Result<()> {
    let info = IndexInfo::new(info);
    // SAFETY: `create_callback` set the state, and DuckDB runs no callback that changes it meanwhile.
    let state = unsafe { info.state::<T::State>() }?;

    let user_data = info.user_data()?;
    let input = || IndexScanInitInput { handle: init, info };

    let Some(scan_state) = T::scan_init(user_data, context, input(), state)? else {
        return check_api_call!(ffi::duckdb_v2_index_scan_init_info_decline, init);
    };

    if let Some(limit) = T::row_limit(user_data, context, input(), state, &scan_state)? {
        check_api_call!(
            ffi::duckdb_v2_index_scan_init_info_set_row_limit,
            init,
            limit as ffi::idx_t
        )?;
    }

    check_api_call!(
        ffi::duckdb_v2_index_scan_init_info_set_scan_state,
        init,
        &mut into_opaque(scan_state)
    )
}

fn scan_callback<T: IndexTypeScanCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_index_info_handle,
    scan: ffi::duckdb_v2_index_scan_info_handle,
) -> Result<()> {
    let info = IndexInfo::new(info);
    // SAFETY: `create_callback` set the state, and DuckDB runs no callback that changes it meanwhile.
    let state = unsafe { info.state::<T::State>() }?;
    // `scan_init_callback` set the scan state, which DuckDB uses from one thread at a time.
    let scan_state = get_callback_data!(&mut T::ScanState, ffi::duckdb_v2_index_scan_info_get_scan_state, scan)?;

    let row_ids = check_api_call!(ffi::duckdb_v2_index_scan_info_get_row_ids, scan, RET)?;
    let capacity = check_api_call!(ffi::duckdb_v2_index_scan_info_get_capacity, scan, RET)?;
    let data = check_api_call!(ffi::duckdb_v2_vector_get_data_mutable, row_ids, RET)?;
    // SAFETY: the flat BIGINT vector has room for `capacity` row ids, and only this callback uses it.
    let mut output = IndexScanOutput::new(unsafe { from_raw_parts(data, capacity, "row ids") }?);

    T::scan(
        info.user_data()?,
        context,
        IndexScanInput { handle: scan, info },
        state,
        scan_state,
        &mut output,
    )?;

    check_api_call!(
        ffi::duckdb_v2_index_scan_info_set_count,
        scan,
        output.written() as ffi::idx_t
    )
}
