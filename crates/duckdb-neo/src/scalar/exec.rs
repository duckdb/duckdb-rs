use super::ScalarCallbacks;
use crate::{
    Result,
    bound::Bound,
    builder_helpers::{ArgCount, get_callback_data},
    check_api_call,
    connection::Context,
    data_chunk::{RowCount, VectorCollection},
    ffi,
    vector::{Access, Vector},
};

/// What [`ScalarCallbacks::exec`] works with, valid for the callback.
#[derive(Debug)]
pub struct ScalarExecInput<'a, T: ScalarCallbacks + ?Sized> {
    bound: Option<&'a Bound<T::BindData>>,
}

impl<'a, T: ScalarCallbacks + ?Sized> ScalarExecInput<'a, T> {
    /// The call site's bind data; `None` without [`ScalarFunctionBuilder::with_bind`](super::ScalarFunctionBuilder::with_bind).
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        Ok(self.bound.map(|bound| &bound.data))
    }
}

fn exec_arg(info: *mut core::ffi::c_void, index: usize) -> Result<ffi::duckdb_v2_vector_handle> {
    check_api_call!(
        ffi::duckdb_v2_scalar_function_exec_get_arg,
        info.cast(),
        index as u64,
        RET
    )
}

pub(super) fn exec_callback<T: ScalarCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_scalar_function_exec_get_user_data, info)?;
    let bound = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_scalar_function_exec_get_bind_data,
        info
    )?;
    let init_data = get_callback_data!(
        Option<&mut T::InitData>,
        ffi::duckdb_v2_scalar_function_exec_get_init_data,
        info
    )?;

    let result_handle = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_result, info, RET)?;
    let result_type_id = bound.map(|bound| bound.result_type_id(result_handle)).transpose()?;
    // SAFETY: the result type of a call site never changes.
    let result_vec = unsafe { Vector::from_known_handle(&result_handle, Access::Writable, None, result_type_id) }?;

    let arg_count = Bound::arg_count(bound, || {
        ArgCount::from_func(|pf, pv, nf, nv| {
            check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_arg_count, info, pf, pv, nf, nv)
        })
        .map(|counts| counts.total())
    })?;
    let type_ids = bound
        .map(|bound| bound.arg_type_ids(info.cast(), exec_arg))
        .transpose()?
        .flatten();
    let row_count = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_row_count, info, RET)? as usize;

    // SAFETY: DuckDB keeps the exec info and its arguments alive until this callback returns,
    // and the call site's bind data keeps its argument types.
    let mut collection = unsafe {
        VectorCollection::arguments(
            info.cast(),
            arg_count,
            exec_arg,
            type_ids,
            Access::Exclusive,
            RowCount::Fixed(row_count),
        )
    };

    let input = ScalarExecInput { bound };
    T::exec(user_data, context, input, init_data, &mut collection, result_vec)
}
