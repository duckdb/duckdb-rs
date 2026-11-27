//! File access through DuckDB's file system.

use alloc::{format, string::String, vec::Vec};
#[cfg(feature = "std")]
use std::path::{Path, PathBuf};

use crate::{Result, error::Error};

#[allow(clippy::module_inception)]
mod file;
mod file_listing;
mod file_metadata;
mod file_system;

pub use file::{File, FileBuilder};
pub use file_listing::{FileListing, FileListingView};
pub use file_metadata::{FileMetadata, FileMetadataView};
pub use file_system::FileSystem;

mod sealed {
    use alloc::vec::Vec;

    use crate::Result;

    pub trait PathBytes {
        fn path_bytes(&self) -> Result<&[u8]>;
    }

    pub trait BorrowPathBytes {
        fn borrow_path_bytes(bytes: &[u8]) -> Result<&Self>;
    }

    pub trait FromPathBytes: Sized {
        fn from_path_bytes(bytes: Vec<u8>) -> Result<Self>;
    }
}

use sealed::{BorrowPathBytes, FromPathBytes, PathBytes};

/// A path accepted by [`FileSystem`]: a string or a [`Path`].
///
/// Methods that return paths return the kind they were given. Use strings for URLs such as `s3://bucket/data.csv`,
/// which [`Path`] operations can mangle. Use [`Path`] for local files, whose names need not be valid UTF-8.
pub trait FilePath: PathBytes {
    /// The path type returned for this input: [`String`] for strings, [`PathBuf`] for paths.
    type Owned: FromPathBytes;
}

impl FilePath for str {
    type Owned = String;
}

impl FilePath for String {
    type Owned = String;
}

#[cfg(feature = "std")]
impl FilePath for Path {
    type Owned = PathBuf;
}

#[cfg(feature = "std")]
impl FilePath for PathBuf {
    type Owned = PathBuf;
}

impl<P: FilePath + ?Sized> FilePath for &P {
    type Owned = P::Owned;
}

/// A path borrowed from DuckDB: [`str`] or [`Path`].
///
/// The caller picks which one to read. As with [`FilePath`], use strings for URLs and [`Path`] for local files,
/// whose names need not be valid UTF-8.
pub trait BorrowedPath: BorrowPathBytes {}

impl BorrowedPath for str {}

#[cfg(feature = "std")]
impl BorrowedPath for Path {}

impl PathBytes for str {
    fn path_bytes(&self) -> Result<&[u8]> {
        Ok(self.as_bytes())
    }
}

impl PathBytes for String {
    fn path_bytes(&self) -> Result<&[u8]> {
        Ok(self.as_bytes())
    }
}

#[cfg(feature = "std")]
impl PathBytes for Path {
    #[cfg(unix)]
    fn path_bytes(&self) -> Result<&[u8]> {
        use std::os::unix::ffi::OsStrExt;

        Ok(self.as_os_str().as_bytes())
    }

    #[cfg(not(unix))]
    fn path_bytes(&self) -> Result<&[u8]> {
        self.to_str()
            .map(str::as_bytes)
            .ok_or_else(|| Error::invalid_input(format!("path is not valid Unicode: {}", self.display())))
    }
}

#[cfg(feature = "std")]
impl PathBytes for PathBuf {
    fn path_bytes(&self) -> Result<&[u8]> {
        self.as_path().path_bytes()
    }
}

impl<P: PathBytes + ?Sized> PathBytes for &P {
    fn path_bytes(&self) -> Result<&[u8]> {
        (**self).path_bytes()
    }
}

impl BorrowPathBytes for str {
    fn borrow_path_bytes(bytes: &[u8]) -> Result<&Self> {
        core::str::from_utf8(bytes).map_err(|_| {
            Error::invalid_input(format!(
                "path is not valid UTF-8: {}; read it as a `Path` instead of a string to get its exact name",
                String::from_utf8_lossy(bytes)
            ))
        })
    }
}

#[cfg(feature = "std")]
impl BorrowPathBytes for Path {
    #[cfg(unix)]
    fn borrow_path_bytes(bytes: &[u8]) -> Result<&Self> {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

        Ok(Path::new(OsStr::from_bytes(bytes)))
    }

    #[cfg(not(unix))]
    fn borrow_path_bytes(bytes: &[u8]) -> Result<&Self> {
        core::str::from_utf8(bytes)
            .map(Path::new)
            .map_err(|_| Error::invalid_input(format!("path is not valid UTF-8: {}", String::from_utf8_lossy(bytes))))
    }
}

impl FromPathBytes for String {
    fn from_path_bytes(bytes: Vec<u8>) -> Result<Self> {
        String::from_utf8(bytes).map_err(|error| {
            Error::invalid_input(format!(
                "path is not valid UTF-8: {}; pass a `Path` instead of a string to get its exact name",
                String::from_utf8_lossy(error.as_bytes())
            ))
        })
    }
}

#[cfg(feature = "std")]
impl FromPathBytes for PathBuf {
    #[cfg(unix)]
    fn from_path_bytes(bytes: Vec<u8>) -> Result<Self> {
        use std::{ffi::OsString, os::unix::ffi::OsStringExt};

        Ok(OsString::from_vec(bytes).into())
    }

    #[cfg(not(unix))]
    fn from_path_bytes(bytes: Vec<u8>) -> Result<Self> {
        String::from_utf8(bytes).map(PathBuf::from).map_err(|error| {
            Error::invalid_input(format!(
                "path is not valid UTF-8: {}",
                String::from_utf8_lossy(error.as_bytes())
            ))
        })
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
