//! Checked calls into the raw C API, used as `api::call!`, `api::handle!`, `api::string!` and `api::call_no_err!`.

use std::ptr::NonNull;

use crate::{
    Result,
    error::{DuckDBError, Error},
};

pub(crate) fn non_null<T>(handle: *mut T) -> Result<NonNull<T>> {
    NonNull::new(handle).ok_or_else(|| Error {
        code: DuckDBError::RuntimeNullPointer,
        message: "DuckDB returned a null handle".into(),
    })
}

/// Call a C API function that has no error out-parameter, converting its return code into a `Result`.
///
/// # Usage
/// ```ignore
/// let _ = api::call_no_err!(ffi::duckdb_v2_environment_destroy, &mut handle);
/// ```
macro_rules! call_no_err {
    ($call:expr $(, $arg:expr)*) => {
        {
            unsafe {
                let code = $call($($arg,)*);

                match code {
                    $crate::ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE => Ok(()),
                    _ => Err(match code.try_into() {
                        Ok(code) => $crate::error::Error { code, message: String::new() },
                        Err(error) => error,
                    }),
                }
            }
        }
    };
}

/// Call a C API function, appending its trailing `&mut duckdb_v2_error_info_handle` argument.
///
/// A failing return code becomes an `Err` carrying the error handle's code and message.
///
/// Passing the marker `RET` in place of an argument makes the macro allocate an out-parameter at
/// that position and return its value in the `Ok` variant. Adding a second marker `RET_2` returns
/// `(RET, RET_2)` instead, regardless of their argument positions. Use the markers only when the
/// callee writes the out-parameters on every successful return; otherwise pass initialized locals.
///
/// # Usage
/// ```ignore
/// // Without an out-parameter, evaluates to `Result<()>`
/// api::call!(ffi::duckdb_v2_error_info_set_text, handle, text.as_ptr().cast(), text.len() as ffi::idx_t)?;
///
/// // With an out-parameter, evaluates to `Result<T>`
/// let handle = api::call!(ffi::duckdb_v2_environment_create, RET)?;
///
/// println!("Handle address: {:?}", handle);
///
/// // With two out-parameters, evaluates to `Result<(T, U)>`
/// let (text, len) = api::call!(ffi::duckdb_v2_value_get_varchar, handle, RET, RET_2)?;
/// ```
macro_rules! call {
    // Entry point. The out-parameter names are minted here so that every later expansion shares their hygiene.
    ($call:expr $(, $($args:tt)*)?) => {
        $crate::ffi_api::call!(@args $call; __ret, __ret_2; [] []; (); $($($args)*)?)
    };

    (@args $call:expr; $r1:ident, $r2:ident; [] [$($s2:ident)?]; ($($b:expr),*); RET $(, $($rest:tt)*)?) => {
        $crate::ffi_api::call!(@args $call; $r1, $r2; [$r1] [$($s2)?]; ($($b,)* $r1.as_mut_ptr()); $($($rest)*)?)
    };
    (@args $call:expr; $r1:ident, $r2:ident; [$($s1:ident)?] []; ($($b:expr),*); RET_2 $(, $($rest:tt)*)?) => {
        $crate::ffi_api::call!(@args $call; $r1, $r2; [$($s1)?] [$r2]; ($($b,)* $r2.as_mut_ptr()); $($($rest)*)?)
    };
    (@args $call:expr; $r1:ident, $r2:ident; [$s1:ident] [$($s2:ident)?]; ($($b:expr),*); RET $(, $($rest:tt)*)?) => {
        compile_error!("`RET` may only be passed once to `api::call!`")
    };
    (@args $call:expr; $r1:ident, $r2:ident; [$($s1:ident)?] [$s2:ident]; ($($b:expr),*); RET_2 $(, $($rest:tt)*)?) => {
        compile_error!("`RET_2` may only be passed once to `api::call!`")
    };
    (@args $call:expr; $r1:ident, $r2:ident; [$($s1:ident)?] [$($s2:ident)?]; ($($b:expr),*); $head:expr $(, $($rest:tt)*)?) => {
        $crate::ffi_api::call!(@args $call; $r1, $r2; [$($s1)?] [$($s2)?]; ($($b,)* $head); $($($rest)*)?)
    };

    (@args $call:expr; $r1:ident, $r2:ident; [] []; ($($b:expr),*); ) => {
        $crate::ffi_api::call!(@call $call; (); ($($b),*); ())
    };
    (@args $call:expr; $r1:ident, $r2:ident; [$s1:ident] []; ($($b:expr),*); ) => {
        $crate::ffi_api::call!(@call $call; ($r1); ($($b),*); $r1.assume_init())
    };
    (@args $call:expr; $r1:ident, $r2:ident; [$s1:ident] [$s2:ident]; ($($b:expr),*); ) => {
        $crate::ffi_api::call!(@call $call; ($r1, $r2); ($($b),*); ($r1.assume_init(), $r2.assume_init()))
    };
    (@args $call:expr; $r1:ident, $r2:ident; [] [$s2:ident]; ($($b:expr),*); ) => {
        compile_error!("`RET_2` requires `RET` in `api::call!`")
    };

    (@call $call:expr; ($($out:ident),*); ($($b:expr),*); $ok:expr) => {{
        let mut err: $crate::ffi::duckdb_v2_error_info_handle = std::ptr::null_mut();
        $(let mut $out = std::mem::MaybeUninit::uninit();)*
        unsafe {
            let code = $call($($b,)* &mut err);
            if code != $crate::ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE {
                let error = $crate::error::Error::from_code_and_handle(code, &mut err);
                Err(error)
            } else {
                Ok($ok)
            }
        }
    }};
}

/// `api::call!` whose `RET` out-parameter is a handle, rebuilt into `$wrapper` with [`FromRaw`](crate::FromRaw).
/// Use it only for handles that are never null on success and that alone rebuild the wrapper.
///
/// # Usage
/// ```ignore
/// let child = api::handle!(Value, ffi::duckdb_v2_value_get_child, value.raw(), 0, RET)?;
/// ```
macro_rules! handle {
    ($wrapper:ty, $($args:tt)*) => {
        $crate::ffi_api::call!($($args)*)
            .and_then($crate::ffi_api::non_null)
            // SAFETY: DuckDB returned this valid handle on success, so `$wrapper` may own or borrow it.
            .map(|handle| unsafe { <$wrapper as $crate::FromRaw>::from_raw(handle.as_ptr()) })
    };
}

/// Read a caller-buffer C API string using a sizing call followed by a write.
/// Appends `(buffer, capacity, out_length, err)`; the length excludes the NUL.
/// Evaluates inputs once and returns `Result<String>`.
///
/// ```ignore
/// api::string!(ffi::duckdb_v2_logical_type_to_text, self.handle)
/// ```
macro_rules! string {
    ($call:expr $(, $arg:expr)* $(,)?) => {{
        let call = $call;
        $crate::ffi_api::string!(@bind call; (); 0; $($arg),*)
    }};
    (@bind $call:ident; ($($args:ident,)*); $i:tt; $head:expr $(, $rest:expr)*) => {{
        paste::paste! {
            let [<arg $i>] = $head;
            $crate::ffi_api::string!(@bump $call; ($($args,)* [<arg $i>],); $i; $($rest),*)
        }
    }};
    (@bump $call:ident; ($($args:ident,)*); 0; $($rest:tt)*) => {
        $crate::ffi_api::string!(@bind $call; ($($args,)*); 1; $($rest)*)
    };
    (@bump $call:ident; ($($args:ident,)*); 1; $($rest:tt)*) => {
        $crate::ffi_api::string!(@bind $call; ($($args,)*); 2; $($rest)*)
    };
    (@bump $call:ident; ($($args:ident,)*); 2; $($rest:tt)*) => {
        $crate::ffi_api::string!(@bind $call; ($($args,)*); 3; $($rest)*)
    };
    (@bump $call:ident; ($($args:ident,)*); 3; $($rest:tt)*) => {
        $crate::ffi_api::string!(@bind $call; ($($args,)*); 4; $($rest)*)
    };
    (@bump $call:ident; ($($args:ident,)*); 4; $($rest:tt)*) => {
        $crate::ffi_api::string!(@bind $call; ($($args,)*); 5; $($rest)*)
    };
    (@bump $call:ident; ($($args:ident,)*); 5; $($rest:tt)*) => {
        $crate::ffi_api::string!(@bind $call; ($($args,)*); 6; $($rest)*)
    };
    (@bump $call:ident; ($($args:ident,)*); 6; $($rest:tt)*) => {
        $crate::ffi_api::string!(@bind $call; ($($args,)*); 7; $($rest)*)
    };
    (@bump $call:ident; ($($args:ident,)*); 7; $($rest:tt)*) => {
        $crate::ffi_api::string!(@bind $call; ($($args,)*); 8; $($rest)*)
    };
    (@bind $call:ident; ($($args:ident,)*); $i:tt; ) => {{
        (|| -> $crate::Result<String> {
            let length = $crate::ffi_api::call!($call, $($args,)* std::ptr::null_mut(), 0, RET)?;
            let capacity = usize::try_from(length)
                .ok()
                .and_then(|length| length.checked_add(1))
                .filter(|&capacity| capacity <= isize::MAX as usize)
                .ok_or_else(|| $crate::error::Error::api_error("String too large"))?;
            let mut text = vec![0u8; capacity];
            let written = $crate::ffi_api::call!(
                $call, $($args,)* text.as_mut_ptr().cast(), capacity as $crate::ffi::idx_t, RET
            )?;
            if written >= capacity as $crate::ffi::idx_t {
                return Err($crate::error::Error::api_error("Invalid string length"));
            }
            text.truncate(written as usize);
            String::from_utf8(text)
                .map_err(|_| $crate::error::Error::api_error("Invalid UTF-8"))
        })()
    }};
}

pub(crate) use {call, call_no_err, handle, string};

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use crate::{
        ToValue,
        environment::{Environment, StorageLocation},
        logical_type::LogicalType,
        qualified_name::QualifiedName,
    };

    #[test]
    fn test_non_null_rejects_null_handle() {
        let err = super::non_null(std::ptr::null_mut::<u8>()).unwrap_err();
        assert_eq!(err.code, crate::error::DuckDBError::RuntimeNullPointer);
        let mut byte = 0_u8;
        assert!(super::non_null(&mut byte as *mut u8).is_ok());
    }

    unsafe extern "C" fn mock_two_outputs(
        fail: bool,
        first: *mut i32,
        scale: i32,
        second: *mut bool,
        err: *mut crate::ffi::duckdb_v2_error_info_handle,
    ) -> crate::ffi::DUCKDB_V2_ERROR {
        if fail {
            // SAFETY: the macro passes a valid error slot.
            unsafe { *err = std::ptr::null_mut() };
            return crate::error::DuckDBError::InputInvalid.into();
        }
        // SAFETY: the macro passes valid output slots.
        unsafe {
            *first = 21 * scale;
            *second = true;
        }
        crate::error::DuckDBError::None.into()
    }

    #[test]
    fn test_call_outputs() {
        let value: i32 = super::call!(mock_two_outputs, false, RET, 2, &mut false).unwrap();
        assert_eq!(value, 42);

        let (value, flag): (i32, bool) = super::call!(mock_two_outputs, false, RET, 1, RET_2,).unwrap();
        assert_eq!((value, flag), (21, true));

        let (flag, value): (bool, i32) = super::call!(mock_two_outputs, false, RET_2, 3, RET).unwrap();
        assert_eq!((flag, value), (true, 63));

        let error = super::call!(mock_two_outputs, true, RET, 1, RET_2)
            .map(|(_, _): (i32, bool)| ())
            .unwrap_err();
        assert_eq!(error.code, crate::error::DuckDBError::InputInvalid);
    }

    #[test]
    fn test_string_renderers() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        let logical_type = LogicalType::from_text(&conn, "MAP(VARCHAR, INTEGER)")?;
        assert_eq!(logical_type.to_text()?, "MAP(VARCHAR, INTEGER)");
        for text in ["", "hello", "\u{e9}", &"long text".repeat(1024)] {
            assert_eq!(text.value(&conn)?.dbg_string()?, text);
        }
        assert_eq!(crate::render_identifier_quoted("hello")?, "hello");
        assert_eq!(crate::render_identifier_quoted("a\"b")?, "\"a\"\"b\"");
        assert_eq!(crate::render_identifier_quoted("10")?, "\"10\"");
        let name = QualifiedName::from_parts(&["main", "a\"b"])?;
        assert_eq!(name.render()?, "main.\"a\"\"b\"");
        Ok(())
    }
}
