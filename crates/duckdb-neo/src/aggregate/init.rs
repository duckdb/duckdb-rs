use core::cell::OnceCell;

use super::{AggregateCallbacks, bound_data, states::state_slice};
use crate::{Result, bound::Bound, builder_helpers::get_callback_data, check_api_call, ffi};

/// What [`AggregateCallbacks::init`] works with, shared by every state of one callback.
#[derive(Debug)]
pub struct AggregateInitInput<'a, T: AggregateCallbacks + ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_init_info_handle,
    bind_data: OnceCell<Option<&'a T::BindData>>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateInitInput<'a, T> {
    /// The call site's bind data, fetched once for all states.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        if let Some(bind_data) = self.bind_data.get() {
            return Ok(*bind_data);
        }
        let bind_data = bound_data::<T>(get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_init_get_bind_data,
            self.info
        ))?;
        Ok(*self.bind_data.get_or_init(|| bind_data))
    }
}

pub(super) unsafe extern "C" fn init_callback<T: AggregateCallbacks>(
    info: ffi::duckdb_v2_aggregate_function_init_info_handle,
    _err: *mut ffi::duckdb_v2_error_info_handle,
) {
    // DuckDB runs `destroy_callback` on every state even when init fails, and
    // that drops each state in place. Returning early would leave states
    // uninitialized, so any failure here (error or panic) aborts instead.
    let init = || -> Result<()> {
        let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_init_get_user_data, info)?;
        let input = AggregateInitInput::<T> {
            info,
            bind_data: OnceCell::new(),
        };

        let state_count = check_api_call!(ffi::duckdb_v2_aggregate_function_init_get_state_count, info, RET)?;

        let states_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_init_get_states, info, RET)?;

        // SAFETY: DuckDB supplies state_count allocated state pointers for this callback.
        let states: &[*mut T::StateItem] =
            unsafe { state_slice(states_ptr as *const *mut T::StateItem, state_count as usize) };

        for &state_ptr in states {
            // SAFETY: size_callback checks size/alignment, and each fresh state is initialized once.
            unsafe {
                state_ptr.write(T::init(user_data, &input));
            }
        }

        Ok(())
    };

    #[cfg(any(feature = "std", test))]
    match std::panic::catch_unwind(core::panic::AssertUnwindSafe(init)) {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            std::eprintln!("aggregate state initialization failed: {}", e.message);
            std::process::abort();
        }
        Err(_) => {
            std::eprintln!("aggregate state initialization panicked");
            std::process::abort();
        }
    }
    // A panic cannot unwind out of this callback, so it aborts.
    #[cfg(not(any(feature = "std", test)))]
    if let Err(e) = init() {
        panic!("aggregate state initialization failed: {}", e.message);
    }
}
