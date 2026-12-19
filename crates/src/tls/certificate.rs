//! TLS certificates.

use std::fmt::{self, Debug, Formatter};
use std::fs::{self, File};
use std::io::{self, Error, ErrorKind, Write};
use std::net::IpAddr;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::str::FromStr;

use rcgen::string::Ia5String;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, PKCS_ECDSA_P256_SHA256, PKCS_ECDSA_P384_SHA384, SanType,
};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::hash::{Hash, HashAlgorithm};
use rustls::crypto::{self, CryptoProvider, WebPkiSupportedAlgorithms};
use rustls::pki_types::pem::{Error as RustlsPemError, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    CertificateError, DigitallySignedStruct, Error as RustlsError, SignatureScheme,
    SupportedCipherSuite,
};
use time::{Duration, OffsetDateTime};

const NOT_BEFORE_OFFSET: Duration = Duration::hours(1);

#[derive(Debug)]
pub(crate) struct NoCertificateVerification {
    signature_verification_algorithms: WebPkiSupportedAlgorithms,
}

impl NoCertificateVerification {
    pub(crate) fn new(provider: &CryptoProvider) -> Self {
        Self {
            signature_verification_algorithms: provider.signature_verification_algorithms,
        }
    }
}

impl ServerCertVerifier for NoCertificateVerification {
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.signature_verification_algorithms.supported_schemes()
    }

    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        crypto::verify_tls12_signature(message, cert, dss, &self.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        crypto::verify_tls13_signature(message, cert, dss, &self.signature_verification_algorithms)
    }
}

pub(crate) struct ServerCertificateHashVerification {
    hash_provider: &'static dyn Hash,
    server_certificate_hashes: Vec<Vec<u8>>,
    signature_verification_algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertificateHashVerification {
    pub(crate) fn new(
        server_certificate_hashes: Vec<Vec<u8>>,
        provider: &CryptoProvider,
    ) -> io::Result<Self> {
        let hash_provider = provider
            .cipher_suites
            .iter()
            .filter_map(SupportedCipherSuite::tls13)
            .map(|cipher_suite| cipher_suite.common.hash_provider)
            .find(|hash_provider| hash_provider.algorithm() == HashAlgorithm::SHA256)
            .ok_or_else(|| Error::from(ErrorKind::Unsupported))?;

        Ok(Self {
            hash_provider,
            server_certificate_hashes,
            signature_verification_algorithms: provider.signature_verification_algorithms,
        })
    }
}

impl Debug for ServerCertificateHashVerification {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerCertificateHashVerification")
            .field("server_certificate_hashes", &self.server_certificate_hashes)
            .field(
                "signature_verification_algorithms",
                &self.signature_verification_algorithms,
            )
            .finish_non_exhaustive()
    }
}

impl ServerCertVerifier for ServerCertificateHashVerification {
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.signature_verification_algorithms.supported_schemes()
    }

    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        let certificate_hash = self.hash_provider.hash(end_entity);

        if self
            .server_certificate_hashes
            .iter()
            .any(|server_certificate_hash| {
                server_certificate_hash.as_slice() == certificate_hash.as_ref()
            })
        {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(RustlsError::InvalidCertificate(
                CertificateError::UnknownIssuer,
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        crypto::verify_tls12_signature(message, cert, dss, &self.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        crypto::verify_tls13_signature(message, cert, dss, &self.signature_verification_algorithms)
    }
}

pub(crate) fn generate_certificate(
    host: &str,
    cafile: &Path,
    certfile: &Path,
    keyfile: &Path,
    is_client: bool,
    validity_days: u32,
) -> io::Result<()> {
    let now = OffsetDateTime::now_utc();
    let not_before = now - NOT_BEFORE_OFFSET;
    let not_after = now
        .checked_add(Duration::days(i64::from(validity_days)))
        .ok_or_else(|| Error::from(ErrorKind::InvalidInput))?;

    let ca_parameters = build_ca_parameters(not_before, not_after);
    let ca_key_pair = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384).map_err(Error::other)?;
    let ca_certificate = ca_parameters
        .self_signed(&ca_key_pair)
        .map_err(Error::other)?;

    let ca_issuer = Issuer::new(ca_parameters, &ca_key_pair);

    let parameters = build_certificate_parameters(host, is_client, not_before, not_after)?;
    let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).map_err(Error::other)?;
    let certificate = parameters
        .signed_by(&key_pair, &ca_issuer)
        .map_err(Error::other)?;

    fs::write(cafile, ca_certificate.pem())?;
    fs::write(certfile, certificate.pem())?;

    let mut keyfile = File::create(keyfile)?;

    #[cfg(unix)]
    {
        let mut permissions = keyfile.metadata()?.permissions();
        permissions.set_mode(0o600);
        keyfile.set_permissions(permissions)?;
    }

    keyfile.write_all(key_pair.serialize_pem().as_bytes())?;

    Ok(())
}

pub(crate) fn load_certificates(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_file_iter(path)
        .and_then(Iterator::collect)
        .map_err(|e| match e {
            RustlsPemError::Io(e) => e,
            e => Error::new(ErrorKind::InvalidData, e),
        })
}

pub(crate) fn load_private_key(path: &Path) -> io::Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path).map_err(|e| match e {
        RustlsPemError::Io(e) => e,
        e => Error::new(ErrorKind::InvalidData, e),
    })
}

fn build_ca_parameters(not_before: OffsetDateTime, not_after: OffsetDateTime) -> CertificateParams {
    let mut parameters = CertificateParams::default();

    let mut distinguished_name = DistinguishedName::new();
    distinguished_name.push(DnType::CountryName, "US");
    distinguished_name.push(DnType::StateOrProvinceName, "CA");
    distinguished_name.push(DnType::LocalityName, "San Francisco");
    distinguished_name.push(DnType::OrganizationName, "WTransport");
    distinguished_name.push(DnType::CommonName, "WTransport Root CA");
    parameters.distinguished_name = distinguished_name;

    parameters.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    parameters.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];

    parameters.not_before = not_before;
    parameters.not_after = not_after;

    parameters
}

fn build_certificate_parameters(
    host: &str,
    is_client: bool,
    not_before: OffsetDateTime,
    not_after: OffsetDateTime,
) -> io::Result<CertificateParams> {
    let mut parameters = CertificateParams::default();

    let mut distinguished_name = DistinguishedName::new();
    distinguished_name.push(DnType::CountryName, "US");
    distinguished_name.push(DnType::StateOrProvinceName, "CA");
    distinguished_name.push(DnType::LocalityName, "San Francisco");
    distinguished_name.push(DnType::OrganizationName, "WTransport");
    distinguished_name.push(DnType::CommonName, host);
    parameters.distinguished_name = distinguished_name;

    let subject_alt_name = if let Ok(host) = IpAddr::from_str(host) {
        SanType::IpAddress(host)
    } else {
        let host = Ia5String::try_from(host).map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
        SanType::DnsName(host)
    };

    parameters.subject_alt_names = vec![subject_alt_name];

    let extended_key_usage = if is_client {
        ExtendedKeyUsagePurpose::ClientAuth
    } else {
        ExtendedKeyUsagePurpose::ServerAuth
    };

    parameters.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    parameters.extended_key_usages = vec![extended_key_usage];

    parameters.not_before = not_before;
    parameters.not_after = not_after;

    Ok(parameters)
}

#[cfg(test)]
mod tests;
