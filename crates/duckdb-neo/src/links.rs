//! Internal dispatch for operations available through multiple FFI link types.

use alloc::sync::Arc;
use core::any::Any;

use crate::{
    connection::{Connection, Context},
    extension::Extension,
    ffi,
    instance::Instance,
    secret::{OnConflict, Secret},
};

/// Keeps a connection and its instance alive, and so their allocator and buffer managers.
pub(crate) type KeepAlive = Arc<dyn Any + Send + Sync>;

/// What an object allocated through a link must hold to keep its connection and instance alive.
///
/// A [`Context`], a connection in its transaction or an [`Extension`] gives none: they only exist inside callbacks or
/// the entrypoint, whose connection or instance outlives them.
pub(crate) trait InstanceKeepAlive {
    fn keep_alive(&self) -> Option<KeepAlive>;
}

impl InstanceKeepAlive for Connection {
    fn keep_alive(&self) -> Option<KeepAlive> {
        (!self.inner.in_callback_transaction).then(|| self.inner.clone() as KeepAlive)
    }
}

impl InstanceKeepAlive for Instance {
    fn keep_alive(&self) -> Option<KeepAlive> {
        Some(Arc::new(self.handle.clone()))
    }
}

impl InstanceKeepAlive for Context {
    fn keep_alive(&self) -> Option<KeepAlive> {
        None
    }
}

impl InstanceKeepAlive for Extension {
    fn keep_alive(&self) -> Option<KeepAlive> {
        self.context.keep_alive()
    }
}

impl<T: InstanceKeepAlive + ?Sized> InstanceKeepAlive for &T {
    fn keep_alive(&self) -> Option<KeepAlive> {
        (**self).keep_alive()
    }
}

/// The connection a link belongs to, if it is one.
///
/// Used to check that a collection is registered only on the connection whose buffer manager it uses.
pub(crate) trait ConnectionOrigin {
    fn connection_origin(&self) -> Option<ffi::duckdb_v2_connection_handle>;
}

impl ConnectionOrigin for Connection {
    fn connection_origin(&self) -> Option<ffi::duckdb_v2_connection_handle> {
        Some(self.inner.handle)
    }
}

impl ConnectionOrigin for Context {
    fn connection_origin(&self) -> Option<ffi::duckdb_v2_connection_handle> {
        None
    }
}

impl ConnectionOrigin for Instance {
    fn connection_origin(&self) -> Option<ffi::duckdb_v2_connection_handle> {
        None
    }
}

impl ConnectionOrigin for Extension {
    fn connection_origin(&self) -> Option<ffi::duckdb_v2_connection_handle> {
        None
    }
}

// Share the Rust signature and FFI arguments; only the link type and C function vary.
macro_rules! define_link {
    (
        name: $name:ident,
        method: fn $method:ident $params:tt -> $ret:ty,
        args: $args:tt,
        implementations: {
            $( $type:ty => $func:expr ),* $(,)?
        } $(,)?
    ) => {
        define_link!(@trait $name, $method, $params, $ret);
        $(
            define_link!(@impl $name, $type, $method, $params, $ret, $func, $args);
        )*
    };
    (@trait $name:ident, $method:ident, ($($arg:ident: $arg_ty:ty),* $(,)?), $ret:ty) => {
        pub(crate) trait $name {
            fn $method(&self, $($arg: $arg_ty),*) -> $crate::Result<$ret>;
        }
    };
    (
        @impl $name:ident, $type:ty, $method:ident,
        ($($arg:ident: $arg_ty:ty),* $(,)?), $ret:ty,
        $func:expr, ($($args:tt)*)
    ) => {
        impl $name for $type {
            fn $method(&self, $($arg: $arg_ty),*) -> $crate::Result<$ret> {
                use crate::raw::RawExt;

                $crate::check_api_call!($func, self.raw(), $($args)*)
            }
        }
    };
}

define_link! {
    name: FileSystemLink,
    method: fn get_file_system() -> ffi::duckdb_v2_file_system_handle,
    args: (RET),
    implementations: {
        Connection => ffi::duckdb_v2_connection_get_file_system,
        Context => ffi::duckdb_v2_context_get_file_system,
        Instance => ffi::duckdb_v2_instance_get_file_system,
    },
}

// The score stays unwritten when nothing matches, so it cannot be a `RET` out-parameter.
define_link! {
    name: SecretLookupLink,
    method: fn lookup_secret(path: &str, secret_type: &str, score: &mut i64) -> ffi::duckdb_v2_secret_handle,
    args: (
        path.as_ptr().cast(),
        path.len() as u64,
        secret_type.as_ptr().cast(),
        secret_type.len() as u64,
        RET,
        score
    ),
    implementations: {
        Connection => ffi::duckdb_v2_connection_lookup_secret,
        Context => ffi::duckdb_v2_context_lookup_secret,
    },
}

define_link! {
    name: SecretByNameLink,
    method: fn get_secret_by_name(name: &str) -> ffi::duckdb_v2_secret_handle,
    args: (name.as_ptr().cast(), name.len() as u64, RET),
    implementations: {
        Connection => ffi::duckdb_v2_connection_get_secret_by_name,
        Context => ffi::duckdb_v2_context_get_secret_by_name,
    },
}

define_link! {
    name: SecretCreateLink,
    method: fn create_secret(secret: &Secret<'_>, on_conflict: OnConflict) -> ffi::duckdb_v2_secret_handle,
    args: (secret.raw(), on_conflict.into(), RET),
    implementations: {
        Connection => ffi::duckdb_v2_connection_create_secret,
        Context => ffi::duckdb_v2_context_create_secret,
    },
}
