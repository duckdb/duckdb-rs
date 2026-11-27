//! Register instance-wide settings with typed defaults and update callbacks.

use alloc::string::String;
use core::marker::PhantomData;

use crate::{
    Result,
    builder_helpers::{OpaqueHandle, get_callback_data, register_callback},
    connection::{Context, FunctionRegistrar, SettingScope},
    error::check_api_call,
    ffi,
    handles::CustomOptionBuilderHandle,
    logical_type::LogicalType,
    raw::RawExt,
    value::Value,
};

/// Handles SQL SET/RESET and Config writes; registering defaults does not invoke the callback.
pub trait CustomOptionCallbacks: Send + Sync + 'static {
    /// Accepts or replaces [`CustomOptionUpdateInput::value`]; DuckDB casts the return to the
    /// option type, and `Err` refuses the write.
    fn update(&self, context: &Context, input: CustomOptionUpdateInput<'_>) -> Result<Value>;
}

/// What [`CustomOptionCallbacks::update`] works with, valid for the callback.
#[derive(Debug)]
pub struct CustomOptionUpdateInput<'a> {
    info: ffi::duckdb_v2_custom_option_update_info_handle,
    lifetime: PhantomData<&'a ()>,
}

impl CustomOptionUpdateInput<'_> {
    /// The value being written; on RESET, the possibly NULL default.
    pub fn value(&self) -> Result<Value> {
        check_api_call!(ffi::duckdb_v2_custom_option_update_get_value, self.info, RET).map(|handle| Value { handle })
    }

    /// The scope written to, resolved to `Global` or `Session`.
    pub fn scope(&self) -> Result<SettingScope> {
        check_api_call!(ffi::duckdb_v2_custom_option_update_get_scope, self.info, RET)?.try_into()
    }

    /// Whether the write is a RESET.
    pub fn is_reset(&self) -> Result<bool> {
        check_api_call!(ffi::duckdb_v2_custom_option_update_is_reset, self.info, RET)
    }
}

fn update_callback<T: CustomOptionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_custom_option_update_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_custom_option_update_get_user_data, info)?;

    let input = CustomOptionUpdateInput {
        info,
        lifetime: PhantomData,
    };
    let result = T::update(user_data, context, input)?;
    check_api_call!(ffi::duckdb_v2_custom_option_update_set_value, info, result.raw())
}

/// Builds a typed custom setting with GLOBAL and SESSION writes enabled by default.
#[derive(Debug)]
pub struct CustomOptionBuilder<T: CustomOptionCallbacks> {
    name: String,
    logical_type: LogicalType,
    default_scope: Option<SettingScope>,
    default_value: Option<Value>,
    description: String,
    user_data: OpaqueHandle<T>,
    no_global: bool,
    no_session: bool,
}

impl<T: CustomOptionCallbacks> CustomOptionBuilder<T> {
    /// Creates a named setting with its description, type, and update callback.
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        logical_type: LogicalType,
        implementation: T,
    ) -> Self {
        CustomOptionBuilder {
            name: name.into(),
            description: description.into(),
            logical_type,
            default_scope: None,
            default_value: None,
            user_data: OpaqueHandle::new(implementation),
            no_global: false,
            no_session: false,
        }
    }

    /// Disables GLOBAL writes; registration fails if SESSION writes are also disabled.
    pub fn no_global(mut self) -> Self {
        self.no_global = true;
        self
    }

    /// Disables SESSION writes; registration fails if GLOBAL writes are also disabled.
    pub fn no_session(mut self) -> Self {
        self.no_session = true;
        self
    }

    /// Sets the default, cast to the option type without invoking the callback; otherwise it is typed NULL.
    pub fn default_value(mut self, value: Value) -> Self {
        self.default_value = Some(value);
        self
    }

    /// Selects `Global` or `Session` for unqualified SET/RESET; `Default` is rejected at registration.
    /// If omitted, DuckDB chooses `Session` when supported, otherwise `Global`.
    pub fn default_scope(mut self, scope: SettingScope) -> Self {
        self.default_scope = Some(scope);
        self
    }

    fn build(&self, handle: &CustomOptionBuilderHandle) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_custom_option_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        check_api_call!(
            ffi::duckdb_v2_custom_option_set_type,
            handle.raw(),
            self.logical_type.raw()
        )?;

        check_api_call!(
            ffi::duckdb_v2_custom_option_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        check_api_call!(
            ffi::duckdb_v2_custom_option_set_description,
            handle.raw(),
            self.description.as_ptr().cast(),
            self.description.len() as u64
        )?;

        if let Some(default_scope) = self.default_scope.as_ref() {
            check_api_call!(
                ffi::duckdb_v2_custom_option_set_default_scope,
                handle.raw(),
                (*default_scope).into()
            )?;
        }
        if let Some(default_value) = self.default_value.as_ref() {
            check_api_call!(
                ffi::duckdb_v2_custom_option_set_default_value,
                handle.raw(),
                default_value.raw()
            )?;
        }

        check_api_call!(
            ffi::duckdb_v2_custom_option_set_supports_scope,
            handle.raw(),
            SettingScope::Global.into(),
            !self.no_global
        )?;

        check_api_call!(
            ffi::duckdb_v2_custom_option_set_supports_scope,
            handle.raw(),
            SettingScope::Session.into(),
            !self.no_session
        )?;

        register_callback! {
            T = CustomOptionCallbacks,
            cb = ffi::duckdb_v2_custom_option_set_update_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_custom_option_update_info_handle),
            exec = update_callback,
        }
    }

    /// Registers the option instance-wide, transferring its callback state to DuckDB until the instance closes.
    /// Fails for duplicate or built-in names, both scopes disabled, or an unsupported default scope.
    pub fn register<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_custom_option_handle()?;
        self.build(&handle)?;
        link.register_custom_option_handle(handle)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
