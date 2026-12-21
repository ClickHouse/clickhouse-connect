use pyo3::prelude::*;

mod batch;
mod buffers;
mod decoder;
mod insert;
mod pyval;
mod tcp;

#[pymodule(gil_used = false)]
fn _ch_core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    // Binding API contract number checked by clickhouse_connect/driver/rustcodec.py
    // when selecting Rust. Bump it for incompatible surface changes.
    // Additive features use separate capability constants.
    m.add("BINDING_API_VERSION", 3)?;
    // Optional typed leaf conversion for NumPy/Pandas results.
    m.add("LEAF_MATERIALIZER_API_VERSION", 1)?;
    // Additive, private buffer capability.
    m.add("COLUMN_BUFFER_API_VERSION", 1)?;
    // Additive capability: decoders and ColBatch.decode_native accept
    // default_timezone to apply an ambient zone to timezone-less
    // DateTime/DateTime64 Python values.
    m.add("DEFAULT_TIMEZONE_API_VERSION", 1)?;
    // Optional JSON shared-data column reporting during materialization.
    m.add("JSON_SHARED_COLUMNS_API_VERSION", 1)?;
    // Native inserts accept per-column server type name origins.
    m.add("VARIANT_WIRE_ORDER_API_VERSION", 1)?;
    m.add("TCP_API_VERSION", 1)?;
    m.add("TCP_BLOCK_API_VERSION", 1)?;
    m.add_class::<tcp::TcpConnection>()?;
    m.add_class::<tcp::TcpBlock>()?;
    m.add_class::<tcp::TcpBlockDecoder>()?;
    m.add_class::<batch::ColBatch>()?;
    m.add_class::<decoder::BlockDecoder>()?;
    m.add_class::<decoder::StreamDecoder>()?;
    #[cfg(unix)]
    m.add_class::<decoder::PipeDecoder>()?;
    m.add_function(wrap_pyfunction!(insert::encode_native_block, m)?)?;
    Ok(())
}
