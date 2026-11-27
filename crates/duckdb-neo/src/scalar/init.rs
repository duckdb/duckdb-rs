use core::marker::PhantomData;

use super::{ScalarCallbacks, ScalarFunctionBuilder};
use crate::{
    Result,
    bound::Bound,
    builder_helpers::{callback_trampoline, get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
};

/// Creates worker-local data when enabled with [`ScalarFunctionBuilder::with_init`].
pub trait ScalarInitCallbacks: ScalarCallbacks {
    /// **Initialize:** create worker-local data.
    fn init(&self, context: &Context, input: ScalarInitInput<'_, Self>) -> Result<Self::InitData>;
}

/// What [`ScalarInitCallbacks::init`] works with, valid for the callback.
#[derive(Debug)]
pub struct ScalarInitInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_scalar_function_init_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: ScalarCallbacks + ?Sized> ScalarInitInput<'a, T> {
    /// The call site's bind data; `None` without [`ScalarFunctionBuilder::with_bind`].
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_scalar_function_init_get_bind_data,
            self.info
        )
        .map(|bound| bound.map(|bound| &bound.data))
    }
}

impl<T: ScalarInitCallbacks> ScalarFunctionBuilder<T> {
    /// Enable [`ScalarInitCallbacks::init`] for each executing worker.
    pub fn with_init(mut self) -> Self {
        self.callbacks.init = callback_trampoline! {
            T = ScalarInitCallbacks,
            args = (info: ffi::duckdb_v2_scalar_function_init_info_handle),
            exec = init_callback,
        };
        self
    }
}

fn init_callback<T: ScalarInitCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_init_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_scalar_function_init_get_user_data, info)?;
    let input = ScalarInitInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    let result = T::init(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_scalar_function_init_set_init_data,
        info,
        &mut into_opaque(result)
    )
}
