/// Declares a copy callback input over `$info`, with the accessors its callback can use.
macro_rules! copy_input {
    (
        $(#[$meta:meta])*
        $name:ident: $callbacks:ident($info:ty) { $($accessor:ident = $getter:path),* $(,)? }
    ) => {
        $(#[$meta])*
        #[derive(Debug)]
        pub struct $name<'a, T: ?Sized> {
            info: $info,
            lifetime: ::core::marker::PhantomData<&'a ()>,
            callbacks: ::core::marker::PhantomData<fn(&T)>,
        }

        impl<'a, T: ?Sized> $name<'a, T> {
            fn new(info: $info) -> Self {
                Self {
                    info,
                    lifetime: ::core::marker::PhantomData,
                    callbacks: ::core::marker::PhantomData,
                }
            }
        }

        impl<'a, T: $callbacks + ?Sized> $name<'a, T> {
            $($crate::copy_function::to::info::copy_input!(@accessor $accessor, $getter);)*
        }
    };
    (@accessor to_bind_data, $getter:path) => {
        /// The data the bind callback returned.
        pub fn bind_data(&self) -> $crate::Result<&'a T::BindData> {
            $crate::builder_helpers::get_callback_data!(
                &'a $crate::copy_function::to::bind::CopyFunctionBindData<T::BindData>,
                $getter,
                self.info
            )
            .map(|bound| &bound.data)
        }
    };
    (@accessor init_data, $getter:path) => {
        /// The data the init callback returned for this output file.
        pub fn init_data(&self) -> $crate::Result<&'a T::InitData> {
            $crate::builder_helpers::get_callback_data!(&'a T::InitData, $getter, self.info)
        }
    };
}

pub(super) use copy_input;
