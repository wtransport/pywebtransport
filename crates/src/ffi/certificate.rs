//! FFI bindings for TLS certificates.

use std::io::ErrorKind;
use std::path::Path;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::tls::certificate;

pub(super) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(generate_certificate, module)?)?;

    Ok(())
}

#[pyfunction]
#[pyo3(signature = (*, host, cafile, certfile, keyfile, is_client, validity_days))]
fn generate_certificate(
    host: &str,
    cafile: &str,
    certfile: &str,
    keyfile: &str,
    is_client: bool,
    validity_days: u32,
) -> PyResult<()> {
    if host.is_empty() {
        return Err(PyValueError::new_err("tls_certificate validate invalid"));
    }

    certificate::generate_certificate(
        host,
        Path::new(cafile),
        Path::new(certfile),
        Path::new(keyfile),
        is_client,
        validity_days,
    )
    .map_err(|e| match e.kind() {
        ErrorKind::InvalidInput if e.raw_os_error().is_none() => {
            PyValueError::new_err(e.to_string())
        }
        _ => e.into(),
    })
}
