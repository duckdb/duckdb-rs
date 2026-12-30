use crate::{
    Result,
    error::{DuckDBError, Error, check_api_call_no_err},
    ffi,
    ffi_str::DuckDBStr,
};

pub(crate) unsafe extern "C" fn copy_render_box(
    text: *const core::ffi::c_char,
    text_length: ffi::idx_t,
    user_data: *mut core::ffi::c_void,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    handle_unwind(
        || {
            if user_data.is_null() {
                return Err(Error::api_error("NULL value in text sink"));
            }

            let string = unsafe { &mut *(user_data as *mut String) };

            string.push_str(DuckDBStr::from_raw((text, text_length)).as_str().unwrap_or_default());

            Ok(())
        },
        err,
    );
}

#[derive(Debug)]
pub(crate) struct OpaqueHandle<T> {
    data: *mut T,
    success: RefCell<bool>,
}

#[derive(Debug, Default)]
pub struct ArgCount {
    pub positional_fixed: usize,
    pub positional_variadic: usize,
    pub named_fixed: usize,
    pub named_variadic: usize,
}

impl ArgCount {
    pub(crate) fn from_func<F>(x: F) -> Result<Self>
    where
        F: FnOnce(&mut ffi::idx_t, &mut ffi::idx_t, &mut ffi::idx_t, &mut ffi::idx_t) -> Result<()>,
    {
        let mut positional_fixed = 0 as ffi::idx_t;
        let mut positional_variadic = 0 as ffi::idx_t;
        let mut named_fixed = 0 as ffi::idx_t;
        let mut named_variadic = 0 as ffi::idx_t;

        x(
            &mut positional_fixed,
            &mut positional_variadic,
            &mut named_fixed,
            &mut named_variadic,
        )?;

        Ok(ArgCount {
            positional_fixed: positional_fixed as usize,
            positional_variadic: positional_variadic as usize,
            named_fixed: named_fixed as usize,
            named_variadic: named_variadic as usize,
        })
    }

    pub fn total(&self) -> usize {
        self.positional_fixed + self.positional_variadic + self.named_fixed + self.named_variadic
    }
}

impl<T> OpaqueHandle<T> {
    pub(crate) fn new(data: T) -> Self {
        let boxed = Box::new(data);
        let raw = Box::into_raw(boxed);

        OpaqueHandle {
            data: raw,
            success: RefCell::new(false),
        }
    }

    pub(crate) fn to_handle(&self) -> ffi::duckdb_v2_opaque {
        let mut success = self.success.borrow_mut();
        *success = true;

        ffi::duckdb_v2_opaque {
            ptr: self.data as *mut c_void,
            equals: None,
            destroy: Some(drop_opaque::<T>),
        }
    }
}
impl<T> Drop for OpaqueHandle<T> {
    fn drop(&mut self) {
        if !*self.success.borrow() {
            unsafe { drop_opaque::<T>(self.data as *mut c_void) }
        }
    }
}

pub(crate) fn set_error(err: *mut ffi::duckdb_v2_error_info_handle, error: &Error) {
    if err.is_null() || unsafe { (*err).is_null() } {
        return;
    }
    let code = match error.code {
        crate::error::DuckDBError::None => DuckDBError::Api,
        code => code,
    };
    let _ = check_api_call_no_err!(ffi::duckdb_v2_error_info_set_code, *err, code.into());
    let _ = check_api_call_no_err!(
        ffi::duckdb_v2_error_info_set_text,
        *err,
        error.message.as_ptr().cast(),
        error.message.len() as ffi::idx_t
    );
}

pub(crate) unsafe extern "C" fn drop_opaque<T>(ptr: *mut c_void) {
    if !ptr.is_null() {
        let _ = unsafe { Box::from_raw(ptr as *mut T) };
    }
}

unsafe extern "C" fn equals_opaque<T: PartialEq>(a: *mut c_void, b: *mut c_void) -> bool {
    unsafe { *(a as *const T) == *(b as *const T) }
}

unsafe extern "C" fn drop_shared<T>(ptr: *mut c_void) {
    if !ptr.is_null() {
        drop(unsafe { Arc::from_raw(ptr as *const T) });
    }
}

/// Hands DuckDB one reference to `value`; callbacks read it as `&T`, like [`into_opaque`] data.
pub(crate) fn share_opaque<T>(value: &Arc<T>) -> ffi::duckdb_v2_opaque {
    ffi::duckdb_v2_opaque {
        ptr: Arc::into_raw(Arc::clone(value)) as *mut c_void,
        equals: None,
        destroy: Some(drop_shared::<T>),
    }
}

pub(crate) fn into_opaque<T>(value: T) -> ffi::duckdb_v2_opaque {
    let raw = Box::into_raw(Box::new(value));

    ffi::duckdb_v2_opaque {
        ptr: raw as *mut c_void,
        equals: None,
        destroy: Some(drop_opaque::<T>),
    }
}

/// Data stored behind an opaque pointer together with its type, which [`downcast_stored`] checks.
pub(crate) struct Stored(Box<dyn Any + Send + Sync>);

pub(crate) fn into_stored_opaque<T: Send + Sync + 'static>(value: T) -> ffi::duckdb_v2_opaque {
    into_opaque(Stored(Box::new(value)))
}

/// Reads the `T` behind a pointer set from [`into_stored_opaque`], naming `source` when it holds none.
///
/// # Safety
/// `ptr` must be NULL or point to a [`Stored`] that outlives `'a`.
pub(crate) unsafe fn downcast_stored<'a, T: 'static>(
    ptr: *mut c_void,
    source: impl core::fmt::Display,
) -> Result<&'a T> {
    let stored = unsafe { ptr.cast::<Stored>().as_ref() }
        .ok_or_else(|| Error::invalid_input(format!("{source} holds no data")))?;
    stored
        .0
        .downcast_ref::<T>()
        .ok_or_else(|| Error::invalid_input(format!("{source} does not hold a `{}`", core::any::type_name::<T>())))
}

pub(crate) fn into_opaque_eq<T: PartialEq>(value: T) -> ffi::duckdb_v2_opaque {
    ffi::duckdb_v2_opaque {
        equals: Some(equals_opaque::<T>),
        ..into_opaque(value)
    }
}

/// Typed view of a pointer a callback received or read from its info handle; see [`get_callback_data!`]
/// and [`from_raw_parts`].
///
/// Implemented for `&T`, `&mut T`, `Option<&T>` and `Option<&mut T>`, which view one value, and for
/// `&[T]` and `&mut [T]`, which view `len` values. The `Option` forms accept NULL, the slices only when
/// empty; the other forms treat NULL as an INTERNAL error naming `source`.
///
/// Bare references to a zero-sized `T` skip the getter, as there is nothing to read.
pub(crate) trait CallbackData: Sized {
    /// The value to use without calling the getter, if any.
    #[inline(always)]
    fn without_getter() -> Option<Self> {
        None
    }

    /// # Safety
    /// `ptr` must be NULL or point to `len` live values (one for the references) that outlive the
    /// returned view, and a mutable view must not alias any other live reference to them.
    unsafe fn from_raw_parts(ptr: *mut c_void, len: usize, source: &'static str) -> Result<Self>;

    /// # Safety
    /// As for [`from_raw_parts`](Self::from_raw_parts) with a `len` of one.
    unsafe fn from_ptr(ptr: *mut c_void, source: &'static str) -> Result<Self> {
        unsafe { Self::from_raw_parts(ptr, 1, source) }
    }
}

impl<T> CallbackData for Option<&T> {
    unsafe fn from_raw_parts(ptr: *mut c_void, len: usize, _: &'static str) -> Result<Self> {
        debug_assert_eq!(len, 1, "a reference views one value");
        Ok(unsafe { (ptr as *const T).as_ref() })
    }
}

impl<T> CallbackData for Option<&mut T> {
    unsafe fn from_raw_parts(ptr: *mut c_void, len: usize, _: &'static str) -> Result<Self> {
        debug_assert_eq!(len, 1, "a reference views one value");
        Ok(unsafe { (ptr as *mut T).as_mut() })
    }
}

impl<T> CallbackData for &T {
    #[inline(always)]
    fn without_getter() -> Option<Self> {
        // SAFETY: a zero-sized value can be read through any aligned non-null pointer.
        (size_of::<T>() == 0).then(|| unsafe { core::ptr::NonNull::<T>::dangling().as_ref() })
    }

    unsafe fn from_raw_parts(ptr: *mut c_void, len: usize, source: &'static str) -> Result<Self> {
        unsafe { Option::<&T>::from_raw_parts(ptr, len, source) }?.ok_or_else(|| null_callback_data(source))
    }
}

impl<T> CallbackData for &mut T {
    #[inline(always)]
    fn without_getter() -> Option<Self> {
        // SAFETY: a zero-sized value can be accessed through any aligned non-null pointer, and
        // references to it cannot overlap.
        (size_of::<T>() == 0).then(|| unsafe { core::ptr::NonNull::<T>::dangling().as_mut() })
    }

    unsafe fn from_raw_parts(ptr: *mut c_void, len: usize, source: &'static str) -> Result<Self> {
        unsafe { Option::<&mut T>::from_raw_parts(ptr, len, source) }?.ok_or_else(|| null_callback_data(source))
    }
}

impl<T> CallbackData for &[T] {
    unsafe fn from_raw_parts(ptr: *mut c_void, len: usize, source: &'static str) -> Result<Self> {
        match len {
            0 => Ok(&[]),
            _ if ptr.is_null() => Err(null_callback_data(source)),
            _ => Ok(unsafe { core::slice::from_raw_parts(ptr as *const T, len) }),
        }
    }
}

impl<T> CallbackData for &mut [T] {
    unsafe fn from_raw_parts(ptr: *mut c_void, len: usize, source: &'static str) -> Result<Self> {
        match len {
            0 => Ok(&mut []),
            _ if ptr.is_null() => Err(null_callback_data(source)),
            _ => Ok(unsafe { core::slice::from_raw_parts_mut(ptr as *mut T, len) }),
        }
    }
}

/// Views the `len` values at `ptr` that a callback received as `D`, e.g. a buffer as `&[u8]`.
///
/// # Safety
/// As for [`CallbackData::from_raw_parts`].
pub(crate) unsafe fn from_raw_parts<D: CallbackData, P>(
    ptr: *const P,
    len: ffi::idx_t,
    source: &'static str,
) -> Result<D> {
    unsafe { D::from_raw_parts(ptr.cast_mut().cast(), len as usize, source) }
}

fn null_callback_data(source: &str) -> Error {
    Error::internal(format!("{source} is NULL"))
}

type FunctionProperty = (
    ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY,
    ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE,
);

/// Function properties in insertion order; setting a key again replaces its value.
#[derive(Debug, Default)]
pub(crate) struct FunctionProperties(Vec<FunctionProperty>);

impl FunctionProperties {
    pub(crate) fn insert(&mut self, (key, value): FunctionProperty) {
        match self.0.iter_mut().find(|(existing, _)| *existing == key) {
            Some(entry) => entry.1 = value,
            None => self.0.push((key, value)),
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &FunctionProperty> {
        self.0.iter()
    }
}

#[cfg(any(feature = "std", test))]
fn panic_message(panic: &(dyn Any + Send)) -> &str {
    if let Some(text) = panic.downcast_ref::<String>() {
        text.as_str()
    } else if let Some(text) = panic.downcast_ref::<&str>() {
        text
    } else {
        "Unknown panic occurred"
    }
}

pub(crate) fn handle_unwind<T, F: FnOnce() -> Result<T>>(
    f: F,
    err: *mut ffi::duckdb_v2_error_info_handle,
) -> Option<T> {
    #[cfg(any(feature = "std", test))]
    let result = std::panic::catch_unwind(core::panic::AssertUnwindSafe(f)).unwrap_or_else(|panic| {
        let text = panic_message(panic.as_ref());
        // INTERNAL intentionally invalidates the instance and is reported as an internal DuckDB failure.
        Err(Error::internal(alloc::format!("Panic occurred: {text}")))
    });
    // Without std a panic cannot be caught; it aborts at the `extern "C"` callback boundary.
    #[cfg(not(any(feature = "std", test)))]
    let result = f();

    match result {
        Ok(value) => Some(value),
        Err(e) => {
            set_error(err, &e);
            None
        }
    }
}

macro_rules! callback_trampoline {
    (
        $generic:ident = $bound:path,
        args = ($($arg:ident: $arg_type:ty),* $(,)?),
        exec = $exec:ident $(,)?
    ) => {{
        unsafe extern "C" fn trampoline<$generic: $bound>(
            $($arg: $arg_type,)*
            context: $crate::ffi::duckdb_v2_context_handle,
            err: *mut $crate::ffi::duckdb_v2_error_info_handle,
        ) {
            $crate::builder_helpers::handle_unwind(
                || -> $crate::Result<()> {
                    let context = unsafe {
                        <$crate::connection::Context as $crate::raw::FromRaw>::from_raw(context)
                    };
                    $exec::<$generic>(&context, $($arg),*)
                },
                err,
            );
        }

        Some(trampoline::<$generic>)
    }};
    (
        $generic:ident = $bound:path,
        context = none,
        args = ($($arg:ident: $arg_type:ty),* $(,)?),
        exec = $exec:ident $(,)?
    ) => {{
        unsafe extern "C" fn trampoline<$generic: $bound>(
            $($arg: $arg_type,)*
            err: *mut $crate::ffi::duckdb_v2_error_info_handle,
        ) {
            $crate::builder_helpers::handle_unwind(
                || -> $crate::Result<()> { $exec::<$generic>($($arg),*) },
                err,
            );
        }

        Some(trampoline::<$generic>)
    }};
    // A bare `context` in `args` marks where the context handle goes; `err = none` is for callbacks that cannot
    // fail, whose errors and panics are dropped.
    (
        $generic:ident = $bound:path,
        $(err = $no_err:ident,)?
        args = ($($args:tt)*),
        exec = $exec:ident $(,)?
    ) => {
        $crate::builder_helpers::callback_trampoline!(@munch [$generic, $bound, $exec, [$($no_err)?]] [] [] [] $($args)*)
    };
    (@munch $meta:tt [$($params:tt)*] [$($calls:tt)*] [] $context:ident $(, $($rest:tt)*)?) => {
        $crate::builder_helpers::callback_trampoline!(
            @munch $meta
            [$($params)* $context: $crate::ffi::duckdb_v2_context_handle,]
            [$($calls)* &$context,]
            [$context]
            $($($rest)*)?
        )
    };
    (@munch $meta:tt [$($params:tt)*] [$($calls:tt)*] $found:tt $arg:ident: $arg_type:ty $(, $($rest:tt)*)?) => {
        $crate::builder_helpers::callback_trampoline!(
            @munch $meta [$($params)* $arg: $arg_type,] [$($calls)* $arg,] $found $($($rest)*)?
        )
    };
    (@munch [$generic:ident, $bound:path, $exec:ident, []] [$($params:tt)*] [$($calls:tt)*] [$context:ident]) => {{
        unsafe extern "C" fn trampoline<$generic: $bound>(
            $($params)*
            err: *mut $crate::ffi::duckdb_v2_error_info_handle,
        ) {
            $crate::builder_helpers::handle_unwind(
                || -> $crate::Result<()> {
                    let $context = unsafe { <$crate::connection::Context as $crate::raw::FromRaw>::from_raw($context) };
                    $exec::<$generic>($($calls)*)
                },
                err,
            );
        }

        Some(trampoline::<$generic>)
    }};
    (@munch [$generic:ident, $bound:path, $exec:ident, [none]] [$($params:tt)*] [$($calls:tt)*] [$context:ident]) => {{
        unsafe extern "C" fn trampoline<$generic: $bound>($($params)*) {
            $crate::builder_helpers::handle_unwind(
                || -> $crate::Result<()> {
                    let $context = unsafe { <$crate::connection::Context as $crate::raw::FromRaw>::from_raw($context) };
                    $exec::<$generic>($($calls)*)
                },
                ::core::ptr::null_mut(),
            );
        }

        Some(trampoline::<$generic>)
    }};
}

macro_rules! register_callback {
    (
        $generic:ident = $bound:path,
        cb = $callback:path,
        handle = $handle:expr,
        $($rest:tt)*
    ) => {
        $crate::check_api_call!(
            $callback,
            $handle,
            $crate::builder_helpers::callback_trampoline! { $generic = $bound, $($rest)* }
        )
    };
}

/// Calls an opaque-data getter on a callback info handle and casts the result to `$ty`.
///
/// `$ty` is one of the [`CallbackData`] forms and must name the type the matching setter stored.
/// Evaluates to `Result<$ty>`.
///
/// # Usage
/// ```ignore
/// let bind_data = get_callback_data!(&T::BindData, ffi::duckdb_v2_data_source_exec_get_bind_data, info)?;
/// let local = get_callback_data!(Option<&mut T::LocalState>, ffi::duckdb_v2_data_source_exec_get_local_state, info)?;
/// ```
macro_rules! get_callback_data {
    ($ty:ty, $getter:expr, $handle:expr $(,)?) => {
        match <$ty as $crate::builder_helpers::CallbackData>::without_getter() {
            Some(data) => Ok(data),
            None => $crate::check_api_call!($getter, $handle, RET).and_then(|data| {
                // SAFETY: the caller names the type that the matching setter stored.
                unsafe { <$ty as $crate::builder_helpers::CallbackData>::from_ptr(data, stringify!($getter)) }
            }),
        }
    };
}

#[cold]
#[inline(never)]
pub(crate) fn unknown_enum_value(name: &str, value: &dyn core::fmt::Debug) -> Error {
    Error::api_error(format!("Unknown {name}: {value:?}"))
}

macro_rules! ffi_enum_redeclaration {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident <- $ffi_ty:path { $($body:tt)* }
    ) => {
        $crate::builder_helpers::ffi_enum_redeclaration! {
            $(#[$meta])*
            $vis enum $name: u32 <- $ffi_ty { $($body)* }
        }
    };
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident: $repr:ident <- $ffi_ty:path {
            $($(#[$variant_meta:meta])* $variant:ident = $ffi_variant:ident),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[repr($repr)]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        $vis enum $name {
            $($(#[$variant_meta])* $variant = <$ffi_ty>::$ffi_variant as $repr),*
        }

        // A narrower representation must still hold every FFI value.
        const _: () = {
            $(assert!(<$ffi_ty>::$ffi_variant as u64 <= $repr::MAX as u64);)*
        };

        impl From<$name> for $ffi_ty {
            fn from(value: $name) -> Self {
                match value {
                    $($name::$variant => <$ffi_ty>::$ffi_variant,)*
                }
            }
        }

        impl TryFrom<$ffi_ty> for $name {
            type Error = $crate::Error;
            fn try_from(value: $ffi_ty) -> $crate::Result<Self> {
                match value {
                    $(<$ffi_ty>::$ffi_variant => Ok($name::$variant),)*
                    _ => Err($crate::builder_helpers::unknown_enum_value(stringify!($name), &value)),
                }
            }
        }
    };
}

use alloc::{boxed::Box, format, string::String, sync::Arc, vec::Vec};
use core::{any::Any, cell::RefCell, ffi::c_void};

pub(crate) use callback_trampoline;
pub(crate) use ffi_enum_redeclaration;
pub(crate) use get_callback_data;
pub(crate) use register_callback;

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::panic_message;
    use std::{any::Any, ffi::c_void};

    #[test]
    fn test_enum_conversion_traits() -> crate::Result<()> {
        fn assert_copy_hash<T: Copy + std::hash::Hash>() {}
        assert_copy_hash::<crate::cast::CastMode>();
        let mode = crate::cast::CastMode::try_from(crate::ffi::DUCKDB_V2_CAST_MODE::DUCKDB_V2_CAST_MODE_TRY)?;
        assert_eq!(mode, crate::cast::CastMode::Try);
        assert_eq!(
            crate::ffi::DUCKDB_V2_CAST_MODE::from(mode),
            crate::ffi::DUCKDB_V2_CAST_MODE::DUCKDB_V2_CAST_MODE_TRY
        );
        Ok(())
    }

    #[test]
    fn test_set_error_maps_none_to_api() -> crate::Result<()> {
        let mut handle = std::ptr::null_mut();
        // SAFETY: the byte argument and output slot are valid for this call.
        unsafe { crate::ffi::duckdb_v2_validate_utf8(b"\xff".as_ptr().cast(), 1, &mut handle) };
        assert!(!handle.is_null());
        let error = crate::Error {
            code: crate::error::DuckDBError::None,
            message: "callback error".to_owned(),
        };
        super::set_error(&mut handle, &error);
        let mut code = crate::ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE;
        super::check_api_call_no_err!(crate::ffi::duckdb_v2_error_info_get_code, handle, &mut code)?;
        // SAFETY: this test transfers ownership of the live error handle.
        let error = unsafe { crate::Error::from_code_and_handle(code, &mut handle) };
        assert_eq!(error.code, crate::error::DuckDBError::Api);
        assert_eq!(error.message, "callback error");
        Ok(())
    }

    #[test]
    fn test_set_error_null_slot() {
        let error = crate::Error::api_error("callback error");
        super::set_error(std::ptr::null_mut(), &error);
        let mut slot = std::ptr::null_mut();
        super::set_error(&mut slot, &error);
        assert!(slot.is_null());
    }

    unsafe extern "C" fn mock_getter(
        data: *mut c_void,
        out: *mut *mut c_void,
        _err: *mut crate::ffi::duckdb_v2_error_info_handle,
    ) -> crate::ffi::DUCKDB_V2_ERROR {
        // SAFETY: the macro passes a valid output slot.
        unsafe { *out = data };
        crate::ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE
    }

    #[test]
    fn test_get_callback_data() -> crate::Result<()> {
        let mut value = 7_i32;
        let ptr = (&raw mut value).cast::<c_void>();

        assert_eq!(get_callback_data!(&i32, mock_getter, ptr)?, &7);
        *get_callback_data!(&mut i32, mock_getter, ptr)? += 1;
        assert_eq!(get_callback_data!(Option<&i32>, mock_getter, ptr)?, Some(&8));

        let null = std::ptr::null_mut::<c_void>();
        assert_eq!(get_callback_data!(Option<&i32>, mock_getter, null)?, None);
        assert!(get_callback_data!(Option<&mut i32>, mock_getter, null)?.is_none());
        let error = get_callback_data!(&i32, mock_getter, null).unwrap_err();
        assert_eq!(error.code, crate::error::DuckDBError::RuntimeInternal);
        assert!(error.message.contains("mock_getter"), "{}", error.message);
        Ok(())
    }

    unsafe extern "C" fn failing_getter(
        _data: *mut c_void,
        _out: *mut *mut c_void,
        _err: *mut crate::ffi::duckdb_v2_error_info_handle,
    ) -> crate::ffi::DUCKDB_V2_ERROR {
        crate::ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_API
    }

    #[test]
    fn get_callback_data_skips_the_getter_for_zero_sized_data() -> crate::Result<()> {
        let null = std::ptr::null_mut::<c_void>();
        assert_eq!(get_callback_data!(&(), failing_getter, null)?, &());
        assert_eq!(get_callback_data!(&mut (), failing_getter, null)?, &mut ());
        assert!(get_callback_data!(Option<&()>, failing_getter, null).is_err());
        assert!(get_callback_data!(&i32, failing_getter, null).is_err());
        Ok(())
    }

    #[test]
    fn from_raw_parts_views_slices() -> crate::Result<()> {
        let mut values = [1_u8, 2, 3];
        // SAFETY: the pointers cover `len` live bytes, or `len` is zero.
        unsafe {
            let view: &[u8] = super::from_raw_parts(values.as_ptr(), 3, "values")?;
            assert_eq!(view, [1, 2, 3]);
            let view: &mut [u8] = super::from_raw_parts(values.as_mut_ptr(), 2, "values")?;
            view[1] = 9;

            let empty: &[u8] = super::from_raw_parts(std::ptr::null::<u8>(), 0, "empty")?;
            assert!(empty.is_empty());
            let error = super::from_raw_parts::<&mut [u8], u8>(std::ptr::null(), 1, "missing buffer").unwrap_err();
            assert_eq!(error.code, crate::error::DuckDBError::RuntimeInternal);
            assert!(error.message.contains("missing buffer"), "{}", error.message);
        }
        assert_eq!(values, [1, 9, 3]);
        Ok(())
    }

    #[test]
    fn extracts_standard_panic_messages() {
        let owned: Box<dyn Any + Send> = Box::new("owned panic".to_string());
        let borrowed: Box<dyn Any + Send> = Box::new("borrowed panic");
        let unknown: Box<dyn Any + Send> = Box::new(42_u32);

        assert_eq!(panic_message(owned.as_ref()), "owned panic");
        assert_eq!(panic_message(borrowed.as_ref()), "borrowed panic");
        assert_eq!(panic_message(unknown.as_ref()), "Unknown panic occurred");
    }
}
