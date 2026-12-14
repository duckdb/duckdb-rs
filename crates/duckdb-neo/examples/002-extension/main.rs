use duckdb_loadable_macros::duckdb_entrypoint_c_api_v2;
use duckdb_neo::{
    connection::Context,
    extension::Extension,
    scalar::{ScalarFunctionBuilder, ScalarTarget, UnaryScalarCallbacks},
};

/// Multiplies by ten.
struct TimesTen;

impl UnaryScalarCallbacks for TimesTen {
    type Input = i32;
    type Output = i32;
    type BindData = ();
    type InitData = ();

    fn invoke(
        &self,
        _: &Context,
        _: &(),
        _: &mut (),
        value: Option<&i32>,
        target: &mut ScalarTarget<'_, '_, i32>,
    ) -> duckdb_neo::Result<()> {
        target.set_option(value.map(|value| value * 10).as_ref())
    }
}

#[duckdb_entrypoint_c_api_v2(extension_name = "test", api_version = "v2.0.1")]
pub fn entrypoint(extension: &Extension) -> Result<(), Box<dyn ::std::error::Error>> {
    ScalarFunctionBuilder::unary("test", TimesTen).register(extension)?;

    Ok(())
}
