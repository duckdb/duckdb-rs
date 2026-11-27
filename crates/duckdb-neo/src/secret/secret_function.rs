use alloc::{string::String, vec::Vec};

use crate::{
    Result,
    builder_helpers::{CallbackData, OpaqueHandle, register_callback},
    connection::{Context, FunctionRegistrar},
    error::check_api_call,
    ffi,
    handles::SecretFunctionBuilderHandle,
    logical_type::LogicalType,
    raw::{FromRaw, RawExt},
    secret::Secret,
};

/// The provider of a secret type, registered with [`SecretFunctionBuilder`].
pub trait SecretFunctionCallbacks: Send + Sync + 'static {
    /// **Create:** fill `output`, which starts with the statement's properties and scopes, for the
    /// `CREATE SECRET` statement in [`SecretCreateInput::statement`]; the properties are fixed.
    fn create(&self, context: &Context, input: SecretCreateInput<'_>, output: &mut Secret<'_>) -> Result<()>;
}

/// What [`SecretFunctionCallbacks::create`] works with, valid for the callback.
#[derive(Debug)]
pub struct SecretCreateInput<'a> {
    statement: Secret<'a>,
}

impl<'a> SecretCreateInput<'a> {
    /// The statement as a read-only secret: its properties and scopes, and its options, cast to the
    /// declared parameter types, as keys.
    pub fn statement(&self) -> &Secret<'a> {
        &self.statement
    }
}

/// Builds and registers a secret function: the provider of a secret type that `CREATE SECRET` creates
/// secrets through.
#[derive(Debug)]
pub struct SecretFunctionBuilder<T: SecretFunctionCallbacks> {
    user_data: OpaqueHandle<T>,
    secret_type: String,
    provider: String,
    is_default: bool,
    named_parameters: Vec<(String, LogicalType)>,
}

impl<T: SecretFunctionCallbacks> SecretFunctionBuilder<T> {
    /// Create a builder for the `provider` of `secret_type`, both matched case-insensitively.
    pub fn new(implementation: T, secret_type: impl Into<String>, provider: impl Into<String>) -> Self {
        SecretFunctionBuilder {
            user_data: OpaqueHandle::new(implementation),
            secret_type: secret_type.into(),
            provider: provider.into(),
            is_default: false,
            named_parameters: Vec::new(),
        }
    }

    /// Use this provider when a statement names none; only the first function registered for a type can.
    pub fn default_provider(mut self) -> Self {
        self.is_default = true;
        self
    }

    /// Accept the option `name`, cast to `logical_type`; a statement giving an undeclared option fails.
    pub fn parameter(mut self, name: impl Into<String>, logical_type: LogicalType) -> Self {
        self.named_parameters.push((name.into(), logical_type));
        self
    }

    /// Accept several options, as [`Self::parameter`] does.
    pub fn parameters(mut self, parameters: impl IntoIterator<Item = (impl Into<String>, LogicalType)>) -> Self {
        self.named_parameters.extend(
            parameters
                .into_iter()
                .map(|(name, logical_type)| (name.into(), logical_type)),
        );
        self
    }

    fn build(&self, handle: &SecretFunctionBuilderHandle) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_secret_function_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        check_api_call!(
            ffi::duckdb_v2_secret_function_set_type,
            handle.raw(),
            self.secret_type.as_ptr().cast(),
            self.secret_type.len() as u64
        )?;

        check_api_call!(
            ffi::duckdb_v2_secret_function_set_provider,
            handle.raw(),
            self.provider.as_ptr().cast(),
            self.provider.len() as u64
        )?;

        check_api_call!(
            ffi::duckdb_v2_secret_function_set_default,
            handle.raw(),
            self.is_default
        )?;

        for (name, logical_type) in &self.named_parameters {
            check_api_call!(
                ffi::duckdb_v2_secret_function_add_named_parameter,
                handle.raw(),
                name.as_ptr().cast(),
                name.len() as u64,
                logical_type.raw()
            )?;
        }

        register_callback! {
            T = SecretFunctionCallbacks,
            cb = ffi::duckdb_v2_secret_function_set_create_callback,
            handle = handle.raw(),
            args = (
                input: ffi::duckdb_v2_secret_handle,
                output: ffi::duckdb_v2_secret_handle,
                user_data: *mut core::ffi::c_void,
            ),
            exec = create_callback,
        }
    }

    /// Register on the instance for every connection; fails for an empty type or provider, an existing
    /// type and provider, or a default provider of an existing type.
    pub fn register<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_secret_function_handle()?;
        self.build(&handle)?;
        link.register_secret_function_handle(handle)
    }
}

fn create_callback<T: SecretFunctionCallbacks>(
    context: &Context,
    input: ffi::duckdb_v2_secret_handle,
    output: ffi::duckdb_v2_secret_handle,
    user_data: *mut core::ffi::c_void,
) -> Result<()> {
    // SAFETY: the user data is the `T` set in `build`, alive while the function is registered.
    let user_data = unsafe { <&T>::from_ptr(user_data, "user_data") }?;

    // SAFETY: both handles are borrowed for the duration of the callback; `from_raw` does not own them.
    let input = SecretCreateInput {
        statement: unsafe { Secret::from_raw(input) },
    };
    let mut output = unsafe { Secret::from_raw(output) };

    T::create(user_data, context, input, &mut output)
}
