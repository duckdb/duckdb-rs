use super::{ScalarCallbacks, ScalarFunctionBuilder};
use crate::{
    Result,
    bind_arguments::BindArguments,
    bound::Bound,
    builder_helpers::{callback_trampoline, get_callback_data, into_opaque_eq},
    check_api_call,
    connection::Context,
    enums::{FunctionMonotonicity, FunctionPropertyStability},
    ffi,
};

/// Creates call-site data when enabled with [`ScalarFunctionBuilder::with_bind`].
pub trait ScalarBindCallbacks: ScalarCallbacks {
    /// **Bind:** validate a call site and create data shared by later phases.
    fn bind(&self, context: &Context, input: ScalarBindInput<'_>) -> Result<Self::BindData>;
}

/// What [`ScalarBindCallbacks::bind`] works with, valid for the callback.
#[derive(Debug)]
pub struct ScalarBindInput<'a> {
    arguments: BindArguments<'a>,
    result: ffi::duckdb_v2_scalar_function_bind_info_handle,
}

impl<'a> ScalarBindInput<'a> {
    /// The arguments, cast to the parameter types.
    pub fn arguments(&self) -> &BindArguments<'a> {
        &self.arguments
    }

    /// Replace this call with `name` from the function's schema, passed the arguments at `indexes` in order.
    /// The replacement's overload, return type, bind data and properties apply; this bind's data is discarded.
    pub fn replace_call(&self, name: impl AsRef<str>, indexes: &[usize]) -> Result<()> {
        let name = name.as_ref();
        let indexes: Vec<u64> = indexes.iter().map(|&index| index as u64).collect();

        check_api_call!(
            ffi::duckdb_v2_scalar_function_bind_replace_call,
            self.result,
            name.as_ptr().cast(),
            name.len() as u64,
            indexes.as_ptr(),
            indexes.len() as u64
        )
    }

    /// Override the registered stability for this call only.
    pub fn set_stability(&self, stability: FunctionPropertyStability) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_scalar_function_bind_set_property,
            self.result,
            ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY::DUCKDB_V2_FUNCTION_PROPERTY_STABILITY,
            stability.into()
        )
    }

    /// Override the registered monotonicity in the argument at `index` for this call only.
    pub fn set_argument_monotonicity(&self, index: usize, monotonicity: FunctionMonotonicity) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_scalar_function_bind_set_argument_monotonicity,
            self.result,
            index as u64,
            monotonicity.into()
        )
    }
}

fn bind_callback<T: ScalarBindCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_function_bind_info_handle,
    result: ffi::duckdb_v2_scalar_function_bind_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_function_bind_get_user_data, info)?;
    let arguments = BindArguments::new(&info);
    let arg_count = arguments.len()?;
    let data = T::bind(user_data, context, ScalarBindInput { arguments, result })?;

    check_api_call!(
        ffi::duckdb_v2_scalar_function_bind_set_bind_data,
        result,
        &mut into_opaque_eq(Bound::new(data, arg_count))
    )
}

impl<T: ScalarBindCallbacks> ScalarFunctionBuilder<T> {
    /// Enable [`ScalarBindCallbacks::bind`] for each call site.
    pub fn with_bind(mut self) -> Self {
        self.bind_callback = callback_trampoline! {
            T = ScalarBindCallbacks,
            args = (
                info: ffi::duckdb_v2_function_bind_info_handle,
                result: ffi::duckdb_v2_scalar_function_bind_info_handle,
            ),
            exec = bind_callback,
        };
        self
    }
}
