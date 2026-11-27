/// Declares what a callback of a scan works with, and the accessors such inputs share, each over
/// its own FFI getters.
macro_rules! scan_input {
    (
        $(#[$meta:meta])*
        pub struct $input:ident<$lifetime:lifetime, $callbacks:ident>($handle:ty) {
            bind_data = $bind_getter:path
            $(, global_state = $global_getter:path)?
            $(, optional_global_state = $optional_global_getter:path)?
            $(, columns = ($count_getter:path, $index_getter:path))?
            $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug)]
        pub struct $input<$lifetime, $callbacks: ?Sized> {
            info: $handle,
            // Invariant, so that nothing given to the input can borrow data shorter-lived than the scan's states.
            lifetime: ::core::marker::PhantomData<fn(&$lifetime ()) -> &$lifetime ()>,
            callbacks: ::core::marker::PhantomData<fn(&$callbacks)>,
        }

        impl<$callbacks: ?Sized> $input<'_, $callbacks> {
            fn new(info: $handle) -> Self {
                Self {
                    info,
                    lifetime: ::core::marker::PhantomData,
                    callbacks: ::core::marker::PhantomData,
                }
            }
        }

        impl<$lifetime, $callbacks: $crate::data_source::DataSourceCallbacks + ?Sized> $input<$lifetime, $callbacks> {
            /// The data the scan was bound with.
            pub fn bind_data(&self) -> $crate::Result<&$lifetime $callbacks::BindData> {
                $crate::builder_helpers::get_callback_data!(&$lifetime $callbacks::BindData, $bind_getter, self.info)
            }

            $(
                /// The state [`init_global`](crate::data_source::DataSourceCallbacks::init_global) returned.
                pub fn global_state(&self) -> $crate::Result<&$lifetime $callbacks::GlobalState> {
                    $crate::builder_helpers::get_callback_data!(
                        &$lifetime $crate::data_source::scan_state::ScanState<$callbacks::GlobalState>,
                        $global_getter,
                        self.info
                    )
                    .map(|scan| &scan.data)
                }
            )?

            $(
                /// The state [`init_global`](crate::data_source::DataSourceCallbacks::init_global) returned;
                /// `None` before it ran, e.g. for a file a multi-file scan has yet to read.
                pub fn global_state(&self) -> $crate::Result<Option<&$lifetime $callbacks::GlobalState>> {
                    $crate::builder_helpers::get_callback_data!(
                        Option<&$lifetime $crate::data_source::scan_state::ScanState<$callbacks::GlobalState>>,
                        $optional_global_getter,
                        self.info
                    )
                    .map(|scan| scan.map(|scan| &scan.data))
                }
            )?

            $(
                /// The number of columns the scan produces.
                pub fn column_count(&self) -> $crate::Result<usize> {
                    $crate::check_api_call!($count_getter, self.info, RET).map(|count| count as usize)
                }

                /// The column the scan's column at `index` stands for.
                pub fn column_index(&self, index: usize) -> $crate::Result<$crate::data_source::ColumnIndex> {
                    $crate::check_api_call!($index_getter, self.info, index as u64, RET)
                        .and_then($crate::data_source::ColumnIndex::from_raw)
                }
            )?
        }
    };
}

pub(crate) use scan_input;
