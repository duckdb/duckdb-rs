use super::{CopyToFunctionCallbacks, info::copy_input};
use crate::{
    Result,
    builder_helpers::{get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
    ffi_str::DuckDBStr,
};

copy_input! {
    /// What [`CopyToFunctionCallbacks::init`] works with, valid for the callback.
    CopyToInitInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_init_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_init_get_bind_data,
    }
}

impl<'a, T: ?Sized> CopyToInitInput<'a, T> {
    /// The path of the file to write, which may differ from [`CopyToBindInput::file_path`](super::CopyToBindInput::file_path)
    /// for temporary files or partitioned output.
    pub fn file_path(&self) -> Result<&'a str> {
        check_api_call!(ffi::duckdb_v2_copy_to_init_get_file_path, self.info, RET, RET_2)
            .map(|x| DuckDBStr::from_raw(x).as_str().unwrap_or_default())
    }
}

pub(super) fn init_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_init_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_init_get_user_data, info)?;
    let init_data = T::init(user_data, context, CopyToInitInput::new(info))?;

    check_api_call!(
        ffi::duckdb_v2_copy_to_init_set_init_data,
        info,
        &mut into_opaque(init_data)
    )
}
