//! Reading strings and bytes that DuckDB hands back through the C API.

use alloc::{
    borrow::{Cow, ToOwned},
    string::String,
    vec::Vec,
};
use core::{ffi::c_char, marker::PhantomData};

use crate::ffi;

/// A string returned by DuckDB, borrowed from whatever owns its bytes for `'a`.
///
/// Callers pick `'a` in [`Self::from_raw`]: tie it to the owning handle, or `'static` for static strings.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DuckDBStr<'a> {
    ptr: *const c_char,
    len: ffi::idx_t,
    _owner: PhantomData<&'a [u8]>,
}

impl<'a> DuckDBStr<'a> {
    /// `ptr` must be null or point to `len` UTF-8 bytes that stay valid and unchanged for `'a`.
    pub(crate) fn from_raw((ptr, len): (*const c_char, ffi::idx_t)) -> Self {
        Self {
            ptr,
            len,
            _owner: PhantomData,
        }
    }

    /// Return the string, or `None` for a null pointer with nonzero length.
    ///
    /// Only for text DuckDB produces; use [`Self::to_string_lossy`] for paths from the OS.
    pub(crate) fn as_str(&self) -> Option<&'a str> {
        let bytes = self.as_bytes()?;
        // SAFETY: the C API returns UTF-8 text.
        Some(unsafe { core::str::from_utf8_unchecked(bytes) })
    }

    /// Replace invalid UTF-8, or return `None` for a null pointer with nonzero length.
    pub(crate) fn to_string_lossy(self) -> Option<Cow<'a, str>> {
        self.as_bytes().map(String::from_utf8_lossy)
    }

    /// Return the bytes, or `None` for a null pointer with nonzero length.
    pub(crate) fn as_bytes(&self) -> Option<&'a [u8]> {
        if self.len == 0 {
            return Some(&[]);
        }
        if self.ptr.is_null() {
            return None;
        }
        // SAFETY: `from_raw` requires `len` bytes valid for `'a`.
        Some(unsafe { core::slice::from_raw_parts(self.ptr.cast(), self.len as usize) })
    }
}

impl From<DuckDBStr<'_>> for Option<String> {
    fn from(value: DuckDBStr<'_>) -> Self {
        value.as_str().map(str::to_owned)
    }
}

/// Split strings into the parallel pointer and length arrays the C API takes; the pointers borrow from `items`.
pub(crate) fn str_arrays<'a>(items: impl IntoIterator<Item = &'a str>) -> (Vec<*const c_char>, Vec<ffi::idx_t>) {
    items
        .into_iter()
        .map(|item| (item.as_ptr().cast(), item.len() as ffi::idx_t))
        .unzip()
}

/// Return the bytes of a `duckdb_v2_bytes` read from a vector.
///
/// `value` must come from DuckDB, so its pointer form points to `length` bytes valid while it is borrowed.
pub(crate) fn bytes_view(value: &ffi::duckdb_v2_bytes) -> &[u8] {
    // SAFETY: the inline form holds up to 12 bytes in place; longer values use the pointer form.
    unsafe {
        if value.value.inlined.length <= 12 {
            let len = value.value.inlined.length as usize;
            core::slice::from_raw_parts(value.value.inlined.inlined.as_ptr().cast(), len)
        } else {
            let len = value.value.pointer.length as usize;
            core::slice::from_raw_parts(value.value.pointer.ptr.cast(), len)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::DuckDBStr;

    #[test]
    fn canonical_empty_view_is_empty() {
        let text = DuckDBStr::from_raw((std::ptr::null(), 0));
        assert_eq!(text.as_bytes(), Some(b"".as_slice()));
        assert_eq!(text.as_str(), Some(""));
        assert_eq!(text.to_string_lossy().as_deref(), Some(""));
    }
}
