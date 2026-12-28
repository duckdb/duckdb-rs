/// Implements the accessors table function inputs share, each over its own FFI getters.
macro_rules! table_input_accessors {
    (
        $input:ident,
        bind_data = $bind_getter:path
        $(, global_state = $global_getter:path)?
        $(, columns = ($count_getter:path, $index_getter:path))?
        $(,)?
    ) => {
        impl<'a, T: $crate::table_function::TableFunctionCallbacks + ?Sized> $input<'a, T> {
            /// The data [`TableFunctionCallbacks::bind`] returned.
            pub fn bind_data(&self) -> $crate::Result<&'a T::BindData> {
                $crate::builder_helpers::get_callback_data!(&'a T::BindData, $bind_getter, self.info)
            }

            $(
                /// The state [`TableFunctionCallbacks::init_global_state`] returned, if any.
                pub fn global_state(&self) -> $crate::Result<Option<&'a T::GlobalState>> {
                    $crate::builder_helpers::get_callback_data!(
                        Option<&'a $crate::table_function::scan_state::ScanState<T::GlobalState>>,
                        $global_getter,
                        self.info
                    )
                    .map(|scan| scan.and_then(|scan| scan.data.as_ref()))
                }
            )?

            $(
                /// The number of columns the scan produces.
                pub fn column_count(&self) -> $crate::Result<usize> {
                    $crate::check_api_call!($count_getter, self.info, RET).map(|count| count as usize)
                }

                /// The column the scan's column at `index` stands for.
                pub fn column_index(&self, index: usize) -> $crate::Result<$crate::table_function::ColumnIndex> {
                    $crate::check_api_call!($index_getter, self.info, index as u64, RET)
                        .and_then($crate::table_function::ColumnIndex::from_raw)
                }
            )?
        }
    };
}

pub(super) use table_input_accessors;
