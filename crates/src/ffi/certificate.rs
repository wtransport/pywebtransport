//! FFI bindings for TLS certificates.

use std::path::Path;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::tls::certificate;

pub(super) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(generate_server_cert, module)?)?;

    Ok(())
}

#[pyfunction]
#[pyo3(signature = (*, host, ca_certs, certfile, keyfile, validity_days=365))]
fn generate_server_cert(
    host: &str,
    ca_certs: &str,
    certfile: &str,
    keyfile: &str,
    validity_days: u32,
) -> PyResult<()> {
    if host.is_empty() {
        return Err(PyValueError::new_err("host validate invalid"));
    }

    certificate::generate_server_cert(
        host,
        Path::new(ca_certs),
        Path::new(certfile),
        Path::new(keyfile),
        validity_days,
    )?;

    Ok(())
}
