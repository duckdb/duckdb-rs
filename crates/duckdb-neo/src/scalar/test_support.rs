//! Scalar functions from vector closures, for tests that probe vectors or take several arguments.

use std::marker::PhantomData;

use super::{ScalarCallbacks, ScalarExecInput, ScalarFunctionBuilder};
use crate::{
    DuckDBType, Result,
    connection::Context,
    data_chunk::VectorCollection,
    signature::{FunctionParameter, SignatureBuilder, TypeDeclaration},
    vector::{NativeElement, Unknown, Vector, WritableNativeElement},
};

/// Creates scalar functions from closures over the input vectors and the output vector, which is
/// already sized to the batch's row count.
pub(crate) struct TestScalar;

impl TestScalar {
    /// Infer a unary signature from the input and output element types.
    pub(crate) fn create<I, O, F>(name: impl Into<String>, function: F) -> ScalarFunctionBuilder<impl ScalarCallbacks>
    where
        I: DuckDBType + NativeElement + 'static,
        O: DuckDBType + WritableNativeElement + 'static,
        F: Fn(&Context, Vector<'_, I>, Vector<'_, O>) -> Result<()> + Send + Sync + 'static,
    {
        let mut signature = SignatureBuilder::new().param(FunctionParameter::new::<I>("input"));
        signature.return_type = Some(TypeDeclaration::rust_type::<O>());
        Self::with_signature(name, signature, move |context, input, output| {
            function(context, input.get_vector_at_mut::<I>(0)?, output)
        })
    }

    /// Use an explicit signature; arguments follow the ordering of [`SignatureBuilder::param`].
    pub(crate) fn with_signature<O, F>(
        name: impl Into<String>,
        signature: SignatureBuilder,
        function: F,
    ) -> ScalarFunctionBuilder<impl ScalarCallbacks>
    where
        O: WritableNativeElement + 'static,
        F: Fn(&Context, &mut VectorCollection, Vector<'_, O>) -> Result<()> + Send + Sync + 'static,
    {
        ScalarFunctionBuilder::new(
            name,
            signature,
            Closure::<O, F> {
                function,
                types: PhantomData,
            },
        )
    }
}

struct Closure<O, F> {
    function: F,
    types: PhantomData<fn() -> O>,
}

impl<O, F> ScalarCallbacks for Closure<O, F>
where
    O: WritableNativeElement + 'static,
    F: Fn(&Context, &mut VectorCollection, Vector<'_, O>) -> Result<()> + Send + Sync + 'static,
{
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        context: &Context,
        _input: ScalarExecInput<'_, Self>,
        _init_data: Option<&mut ()>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let mut output = output.cast::<O>()?;
        output.set_size(vectors.row_count()?)?;
        (self.function)(context, vectors, output)
    }
}
