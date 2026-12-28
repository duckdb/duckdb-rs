//! File access through DuckDB's file system.

use std::path::{Path, PathBuf};

use crate::{Result, error::Error};

#[allow(clippy::module_inception)]
mod file;
mod file_metadata;
mod file_system;

pub use file::{File, FileBuilder};
pub use file_metadata::{FileListing, FileMetadata, FileMetadataView};
pub use file_system::FileSystem;

mod sealed {
    use crate::Result;

    pub trait PathBytes {
        fn path_bytes(&self) -> Result<&[u8]>;
    }

    pub trait FromPathBytes: Sized {
        fn from_path_bytes(bytes: Vec<u8>) -> Result<Self>;
    }
}

use sealed::{FromPathBytes, PathBytes};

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

impl FilePath for Path {
    type Owned = PathBuf;
}

impl FilePath for PathBuf {
    type Owned = PathBuf;
}

impl<P: FilePath + ?Sized> FilePath for &P {
    type Owned = P::Owned;
}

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
