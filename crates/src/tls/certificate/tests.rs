//! Unit tests for the `crate::tls::certificate` module.

use std::env;
use std::fs;
use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use rcgen::{
    CertificateParams, ExtendedKeyUsagePurpose, KeyPair, KeyUsagePurpose, PKCS_ECDSA_P256_SHA256,
    SanType,
};
use rstest::rstest;
use rustls::client;
use rustls::crypto::aws_lc_rs;
use rustls::crypto::hash::HashAlgorithm;
use rustls::internal::msgs::codec::{Codec, Reader};
use rustls::pki_types::alg_id::{ECDSA_P384, ECDSA_SHA384};
use rustls::pki_types::{CertificateDer, ServerName, SignatureVerificationAlgorithm, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::{CertificateError, DigitallySignedStruct, Error as RustlsError, RootCertStore};
use time::{Duration, OffsetDateTime};

use super::*;

#[test]
fn test_build_certificate_parameters_ip_address_host_success() {
    let host = "127.0.0.1";

    let result = build_certificate_parameters(
        host,
        false,
        OffsetDateTime::UNIX_EPOCH,
        OffsetDateTime::UNIX_EPOCH,
    );

    assert!(result.is_ok(), "should succeed");

    let Ok(parameters) = result else { return };

    assert!(matches!(
        parameters.subject_alt_names.first(),
        Some(SanType::IpAddress(_))
    ));
}

#[rstest]
#[case(ExtendedKeyUsagePurpose::ClientAuth, true)]
#[case(ExtendedKeyUsagePurpose::ServerAuth, false)]
fn test_build_certificate_parameters_key_usages_success(
    #[case] expected_extended_key_usage: ExtendedKeyUsagePurpose,
    #[case] is_client: bool,
) {
    let host = "example.com";

    let result = build_certificate_parameters(
        host,
        is_client,
        OffsetDateTime::UNIX_EPOCH,
        OffsetDateTime::UNIX_EPOCH,
    );

    assert!(result.is_ok(), "should succeed");

    let Ok(parameters) = result else { return };

    assert_eq!(parameters.key_usages, [KeyUsagePurpose::DigitalSignature]);
    assert_eq!(
        parameters.extended_key_usages,
        [expected_extended_key_usage]
    );
}

#[test]
fn test_build_certificate_parameters_logic_defaults_success() {
    let host = "example.com";
    let not_before = OffsetDateTime::UNIX_EPOCH;
    let not_after = not_before + Duration::days(30);

    let result = build_certificate_parameters(host, false, not_before, not_after);

    assert!(result.is_ok(), "should succeed");

    let Ok(parameters) = result else { return };

    assert_eq!(parameters.subject_alt_names.len(), 1);
    assert_eq!(parameters.not_before, not_before);
    assert_eq!(parameters.not_after, not_after);
}

#[test]
fn test_build_certificate_parameters_utf8_host_rejection_failure() {
    let host = "测试.com";

    let result = build_certificate_parameters(
        host,
        false,
        OffsetDateTime::UNIX_EPOCH,
        OffsetDateTime::UNIX_EPOCH,
    );

    assert!(result.is_err(), "should fail");

    if let Err(e) = result {
        assert_eq!(e.kind(), ErrorKind::InvalidInput);
    }
}

#[test]
fn test_generate_certificate_fails_with_missing_directory() {
    let output_directory = env::temp_dir().join("pywebtransport_cert_gen_missing_directory_test");
    drop(fs::remove_dir_all(&output_directory));
    let ca_path = output_directory.join("ca.pem");
    let certificate_path = output_directory.join("cert.pem");
    let key_path = output_directory.join("key.pem");
    let host = "test-node";

    let result = generate_certificate(host, &ca_path, &certificate_path, &key_path, false, 1);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::NotFound);
}

#[test]
fn test_generate_certificate_fails_with_validity_overflow() {
    let output_directory = env::temp_dir().join("pywebtransport_cert_gen_validity_overflow_test");
    let ca_path = output_directory.join("ca.pem");
    let certificate_path = output_directory.join("cert.pem");
    let key_path = output_directory.join("key.pem");
    let host = "test-node";

    let result = generate_certificate(
        host,
        &ca_path,
        &certificate_path,
        &key_path,
        false,
        u32::MAX,
    );

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[test]
fn test_generate_certificate_io_operations_success() {
    let output_directory = env::temp_dir().join("pywebtransport_cert_gen_test");
    drop(fs::remove_dir_all(&output_directory));
    let ca_path = output_directory.join("ca.pem");
    let certificate_path = output_directory.join("cert.pem");
    let key_path = output_directory.join("key.pem");
    let host = "test-node";
    assert!(
        fs::create_dir_all(&output_directory).is_ok(),
        "should succeed"
    );

    let result = generate_certificate(host, &ca_path, &certificate_path, &key_path, false, 1);

    assert!(result.is_ok(), "should succeed");
    assert!(ca_path.exists());
    assert!(certificate_path.exists());
    assert!(key_path.exists());

    let ca_content = fs::read_to_string(ca_path).unwrap_or_default();
    let certificate_content = fs::read_to_string(certificate_path).unwrap_or_default();
    let key_content = fs::read_to_string(key_path).unwrap_or_default();

    assert!(ca_content.contains("BEGIN CERTIFICATE"));
    assert!(certificate_content.contains("BEGIN CERTIFICATE"));
    assert!(
        KeyPair::from_pem(&key_content)
            .is_ok_and(|key_pair| key_pair.algorithm() == &PKCS_ECDSA_P256_SHA256)
    );

    drop(fs::remove_dir_all(&output_directory));
}

#[cfg(unix)]
#[test]
fn test_generate_certificate_key_permissions_unix_success() {
    let output_directory = env::temp_dir().join("pywebtransport_perm_test");
    drop(fs::remove_dir_all(&output_directory));
    let ca_path = output_directory.join("ca.pem");
    let certificate_path = output_directory.join("cert.pem");
    let key_path = output_directory.join("key.pem");
    let host = "secure-node";
    assert!(
        fs::create_dir_all(&output_directory).is_ok(),
        "should succeed"
    );

    let result = generate_certificate(host, &ca_path, &certificate_path, &key_path, false, 1);

    assert!(result.is_ok(), "should succeed");

    let metadata_result = fs::metadata(key_path);

    assert!(metadata_result.is_ok(), "should succeed");

    let Ok(metadata) = metadata_result else {
        return;
    };
    let mode = metadata.permissions().mode();

    assert_eq!(mode & 0o777, 0o600);

    drop(fs::remove_dir_all(&output_directory));
}

#[test]
fn test_generate_certificate_signed_by_p384_certificate_authority() {
    let output_directory = env::temp_dir().join("pywebtransport_cert_gen_p384_test");
    drop(fs::remove_dir_all(&output_directory));
    let ca_path = output_directory.join("ca.pem");
    let certificate_path = output_directory.join("cert.pem");
    let key_path = output_directory.join("key.pem");
    let host = "p384-node";
    assert!(
        fs::create_dir_all(&output_directory).is_ok(),
        "should succeed"
    );
    let provider = aws_lc_rs::default_provider();
    let algorithms: Vec<&dyn SignatureVerificationAlgorithm> = provider
        .signature_verification_algorithms
        .all
        .iter()
        .copied()
        .filter(|algorithm| {
            algorithm.public_key_alg_id() == ECDSA_P384
                && algorithm.signature_alg_id() == ECDSA_SHA384
        })
        .collect();

    let Ok(()) = generate_certificate(host, &ca_path, &certificate_path, &key_path, false, 1)
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    let Ok(ca_certificates) = load_certificates(&ca_path) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(ca_certificates);
    let Ok(certificates) = load_certificates(&certificate_path) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Some(Ok(certificate)) = certificates.first().map(ParsedCertificate::try_from) else {
        assert_eq!("some", "none");
        unreachable!()
    };

    let result = client::verify_server_cert_signed_by_trust_anchor(
        &certificate,
        &roots,
        &[],
        UnixTime::now(),
        &algorithms,
    );

    assert!(result.is_ok(), "should succeed");

    drop(fs::remove_dir_all(&output_directory));
}

#[test]
fn test_load_certificates_fails_with_invalid_path() {
    let path = Path::new("/non/existent/path/certs.pem");

    let result = load_certificates(path);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::NotFound);
}

#[test]
fn test_load_certificates_fails_with_malformed_pem() {
    let output_directory = env::temp_dir().join("pywebtransport_load_certs_malformed_test");
    drop(fs::remove_dir_all(&output_directory));
    let path = output_directory.join("certs.pem");
    assert!(
        fs::create_dir_all(&output_directory).is_ok(),
        "should succeed"
    );
    assert!(
        fs::write(&path, "-----BEGIN CERTIFICATE-----\n").is_ok(),
        "should succeed"
    );

    let result = load_certificates(&path);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidData);

    drop(fs::remove_dir_all(&output_directory));
}

#[test]
fn test_load_certificates_succeeds_with_valid_pem() {
    let output_directory = env::temp_dir().join("pywebtransport_load_certs_test");
    drop(fs::remove_dir_all(&output_directory));
    let ca_path = output_directory.join("ca.pem");
    let certificate_path = output_directory.join("cert.pem");
    let key_path = output_directory.join("key.pem");
    let host = "load-certs-node";
    assert!(
        fs::create_dir_all(&output_directory).is_ok(),
        "should succeed"
    );

    let Ok(()) = generate_certificate(host, &ca_path, &certificate_path, &key_path, false, 1)
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    let result = load_certificates(&ca_path);

    let Ok(certificates) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    assert_eq!(certificates.len(), 1);

    drop(fs::remove_dir_all(&output_directory));
}

#[test]
fn test_load_private_key_fails_with_invalid_path() {
    let path = Path::new("/non/existent/path/key.pem");

    let result = load_private_key(path);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::NotFound);
}

#[test]
fn test_load_private_key_fails_without_private_key() {
    let output_directory = env::temp_dir().join("pywebtransport_load_private_key_test");
    drop(fs::remove_dir_all(&output_directory));
    let ca_path = output_directory.join("ca.pem");
    let certificate_path = output_directory.join("cert.pem");
    let key_path = output_directory.join("key.pem");
    let host = "load-private-key-node";
    assert!(
        fs::create_dir_all(&output_directory).is_ok(),
        "should succeed"
    );

    let Ok(()) = generate_certificate(host, &ca_path, &certificate_path, &key_path, false, 1)
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    let result = load_private_key(&ca_path);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidData);

    drop(fs::remove_dir_all(&output_directory));
}

#[test]
fn test_no_certificate_verification_accepts_any_certificate() {
    let provider = aws_lc_rs::default_provider();
    let verifier = NoCertificateVerification::new(&provider);
    let certificate = CertificateDer::from(vec![0x30, 0x03, 0x02, 0x01, 0x00]);
    let Ok(server_name) = ServerName::try_from("localhost") else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let now = UnixTime::now();

    let schemes = verifier.supported_verify_schemes();
    let result = verifier.verify_server_cert(&certificate, &[], &server_name, &[], now);

    assert_eq!(
        schemes,
        provider
            .signature_verification_algorithms
            .supported_schemes()
    );
    assert!(result.is_ok(), "should succeed");
}

#[test]
fn test_no_certificate_verification_rejects_invalid_signature() {
    let provider = aws_lc_rs::default_provider();
    let verifier = NoCertificateVerification::new(&provider);
    let Ok(key_pair) = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(parameters) = CertificateParams::new(vec!["localhost".to_owned()]) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(certificate) = parameters.self_signed(&key_pair) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(dss) = DigitallySignedStruct::read(&mut Reader::init(&[0x04, 0x03, 0x00, 0x00])) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    let tls12_result = verifier.verify_tls12_signature(b"message", certificate.der(), &dss);
    let tls13_result = verifier.verify_tls13_signature(b"message", certificate.der(), &dss);

    assert!(matches!(
        tls12_result,
        Err(RustlsError::InvalidCertificate(
            CertificateError::BadSignature
        ))
    ));
    assert!(matches!(
        tls13_result,
        Err(RustlsError::InvalidCertificate(
            CertificateError::BadSignature
        ))
    ));
}

#[test]
fn test_server_certificate_hash_verification_accepts_listed_hash() {
    let provider = aws_lc_rs::default_provider();
    let certificate = CertificateDer::from(b"abc".to_vec());
    let certificate_hash = vec![
        0xBA, 0x78, 0x16, 0xBF, 0x8F, 0x01, 0xCF, 0xEA, 0x41, 0x41, 0x40, 0xDE, 0x5D, 0xAE, 0x22,
        0x23, 0xB0, 0x03, 0x61, 0xA3, 0x96, 0x17, 0x7A, 0x9C, 0xB4, 0x10, 0xFF, 0x61, 0xF2, 0x00,
        0x15, 0xAD,
    ];
    let Ok(verifier) =
        ServerCertificateHashVerification::new(vec![vec![0; 32], certificate_hash], &provider)
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(server_name) = ServerName::try_from("localhost") else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let now = UnixTime::now();

    let schemes = verifier.supported_verify_schemes();
    let result = verifier.verify_server_cert(&certificate, &[], &server_name, &[], now);

    assert_eq!(
        schemes,
        provider
            .signature_verification_algorithms
            .supported_schemes()
    );
    assert!(result.is_ok(), "should succeed");
}

#[test]
fn test_server_certificate_hash_verification_debug_lists_hashes() {
    let provider = aws_lc_rs::default_provider();
    let Ok(verifier) = ServerCertificateHashVerification::new(vec![vec![0; 32]], &provider) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    let debug_output = format!("{verifier:?}");

    assert!(debug_output.contains("ServerCertificateHashVerification"));
    assert!(debug_output.contains("server_certificate_hashes: [[0, 0"));
}

#[test]
fn test_server_certificate_hash_verification_new_fails_without_sha256() {
    let mut provider = aws_lc_rs::default_provider();
    provider.cipher_suites.retain(|cipher_suite| {
        cipher_suite.tls13().is_some_and(|cipher_suite| {
            cipher_suite.common.hash_provider.algorithm() != HashAlgorithm::SHA256
        })
    });

    let result = ServerCertificateHashVerification::new(Vec::new(), &provider);

    assert!(matches!(result, Err(e) if e.kind() == ErrorKind::Unsupported));
}

#[test]
fn test_server_certificate_hash_verification_rejects_invalid_signature() {
    let provider = aws_lc_rs::default_provider();
    let Ok(verifier) = ServerCertificateHashVerification::new(Vec::new(), &provider) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(key_pair) = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(parameters) = CertificateParams::new(vec!["localhost".to_owned()]) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(certificate) = parameters.self_signed(&key_pair) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(dss) = DigitallySignedStruct::read(&mut Reader::init(&[0x04, 0x03, 0x00, 0x00])) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    let tls12_result = verifier.verify_tls12_signature(b"message", certificate.der(), &dss);
    let tls13_result = verifier.verify_tls13_signature(b"message", certificate.der(), &dss);

    assert!(matches!(
        tls12_result,
        Err(RustlsError::InvalidCertificate(
            CertificateError::BadSignature
        ))
    ));
    assert!(matches!(
        tls13_result,
        Err(RustlsError::InvalidCertificate(
            CertificateError::BadSignature
        ))
    ));
}

#[test]
fn test_server_certificate_hash_verification_rejects_unlisted_hash() {
    let provider = aws_lc_rs::default_provider();
    let Ok(verifier) = ServerCertificateHashVerification::new(vec![vec![0; 32]], &provider) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let certificate = CertificateDer::from(b"abc".to_vec());
    let Ok(server_name) = ServerName::try_from("localhost") else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let now = UnixTime::now();

    let result = verifier.verify_server_cert(&certificate, &[], &server_name, &[], now);

    assert!(matches!(
        result,
        Err(RustlsError::InvalidCertificate(
            CertificateError::UnknownIssuer
        ))
    ));
}
