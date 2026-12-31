//! QUIC configuration.

use std::io::{self, Error, ErrorKind};
use std::sync::{Arc, LazyLock};

use quinn_proto::congestion::{
    BbrConfig as QuicBbrConfig, CubicConfig as QuicCubicConfig, NewRenoConfig as QuicNewRenoConfig,
};
use quinn_proto::crypto::rustls::{
    QuicClientConfig as QuicCryptoClientConfig, QuicServerConfig as QuicCryptoServerConfig,
};
use quinn_proto::{
    ClientConfig as QuicClientConfig, EndpointConfig as QuicEndpointConfig,
    IdleTimeout as QuicIdleTimeout, MtuDiscoveryConfig as QuicMtuDiscoveryConfig,
    ServerConfig as QuicServerConfig, TransportConfig as QuicTransportConfig, VarInt as QuicVarInt,
};
use rustls::crypto::aws_lc_rs;
use rustls::server::WebPkiClientVerifier;
use rustls::version::TLS13;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use webpki_roots::TLS_SERVER_ROOTS;

use crate::common::configuration::{
    RustBaseConfiguration, RustClientConfiguration, RustServerConfiguration,
};
use crate::common::constants::H3_ALPN_PROTOCOL_ID;
use crate::tls::certificate::{self, NoCertificateVerification, ServerCertificateHashVerification};

static NATIVE_ROOT_CERTIFICATES: LazyLock<RootCertStore> = LazyLock::new(|| {
    let mut store = RootCertStore::empty();
    let native_certificates = rustls_native_certs::load_native_certs();
    let mut valid_count = 0;

    for certificate in native_certificates.certs {
        if store.add(certificate).is_ok() {
            valid_count += 1;
        }
    }

    if valid_count == 0 {
        store.extend(TLS_SERVER_ROOTS.iter().cloned());
    }

    store
});

pub(crate) fn build_client_configuration(
    configuration: &RustClientConfiguration,
) -> io::Result<QuicClientConfig> {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&TLS13])
        .map_err(|e| Error::new(ErrorKind::Unsupported, e))?;

    let builder = if !configuration.verify_server_certificate {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification::new(&provider)))
    } else if let Some(server_certificate_hashes) = &configuration.server_certificate_hashes {
        let verifier =
            ServerCertificateHashVerification::new(server_certificate_hashes.clone(), &provider)?;

        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
    } else if let Some(ca_path) = &configuration.cafile {
        let mut root_store = RootCertStore::empty();
        let ca_certificates = certificate::load_certificates(ca_path)?;

        for certificate in ca_certificates {
            root_store
                .add(certificate)
                .map_err(|e| Error::new(ErrorKind::InvalidData, e))?;
        }

        builder.with_root_certificates(root_store)
    } else {
        builder.with_root_certificates(NATIVE_ROOT_CERTIFICATES.clone())
    };

    let mut crypto = if let (Some(certificate_path), Some(key_path)) =
        (&configuration.certfile, &configuration.keyfile)
    {
        let certificates = certificate::load_certificates(certificate_path)?;
        let key = certificate::load_private_key(key_path)?;

        builder
            .with_client_auth_cert(certificates, key)
            .map_err(|e| Error::new(ErrorKind::InvalidData, e))?
    } else {
        builder.with_no_client_auth()
    };

    crypto.alpn_protocols = vec![H3_ALPN_PROTOCOL_ID.to_vec()];

    let crypto = QuicCryptoClientConfig::try_from(crypto)
        .map_err(|e| Error::new(ErrorKind::Unsupported, e))?;
    let mut client_configuration = QuicClientConfig::new(Arc::new(crypto));
    let mut transport_configuration = build_transport_configuration(&configuration.base)?;

    transport_configuration.keep_alive_interval(configuration.keep_alive_interval);

    client_configuration.transport_config(Arc::new(transport_configuration));

    Ok(client_configuration)
}

pub(crate) fn build_endpoint_configuration(
    configuration: &RustBaseConfiguration,
) -> io::Result<QuicEndpointConfig> {
    let mut endpoint_configuration = QuicEndpointConfig::default();

    let max_udp_payload_size = u16::try_from(configuration.max_udp_payload_size)
        .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;

    endpoint_configuration
        .max_udp_payload_size(max_udp_payload_size)
        .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;

    Ok(endpoint_configuration)
}

pub(crate) fn build_server_configuration(
    configuration: &RustServerConfiguration,
) -> io::Result<QuicServerConfig> {
    let certificates = certificate::load_certificates(&configuration.certfile)?;
    let key = certificate::load_private_key(&configuration.keyfile)?;

    let provider = Arc::new(aws_lc_rs::default_provider());
    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&TLS13])
        .map_err(|e| Error::new(ErrorKind::Unsupported, e))?;

    let mut crypto = if configuration.verify_client_certificate {
        let mut root_store = RootCertStore::empty();

        if let Some(ca_path) = &configuration.cafile {
            let ca_certificates = certificate::load_certificates(ca_path)?;

            for certificate in ca_certificates {
                root_store
                    .add(certificate)
                    .map_err(|e| Error::new(ErrorKind::InvalidData, e))?;
            }
        }

        let verifier_builder =
            WebPkiClientVerifier::builder_with_provider(Arc::new(root_store), provider);
        let verifier_builder = if configuration.require_client_certificate {
            verifier_builder
        } else {
            verifier_builder.allow_unauthenticated()
        };
        let verifier = verifier_builder
            .build()
            .map_err(|e| Error::new(ErrorKind::InvalidData, e))?;

        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certificates, key)
            .map_err(|e| Error::new(ErrorKind::InvalidData, e))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certificates, key)
            .map_err(|e| Error::new(ErrorKind::InvalidData, e))?
    };

    crypto.alpn_protocols = vec![H3_ALPN_PROTOCOL_ID.to_vec()];

    let crypto = QuicCryptoServerConfig::try_from(crypto)
        .map_err(|e| Error::new(ErrorKind::Unsupported, e))?;
    let mut server_configuration = QuicServerConfig::with_crypto(Arc::new(crypto));
    let transport_configuration = build_transport_configuration(&configuration.base)?;

    server_configuration.transport_config(Arc::new(transport_configuration));

    Ok(server_configuration)
}

fn build_transport_configuration(
    base_configuration: &RustBaseConfiguration,
) -> io::Result<QuicTransportConfig> {
    let mut configuration = QuicTransportConfig::default();

    match base_configuration.congestion_control_algorithm.as_str() {
        "bbr" => {
            configuration.congestion_controller_factory(Arc::new(QuicBbrConfig::default()));
        }
        "cubic" => {
            configuration.congestion_controller_factory(Arc::new(QuicCubicConfig::default()));
        }
        "reno" => {
            configuration.congestion_controller_factory(Arc::new(QuicNewRenoConfig::default()));
        }
        _ => {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "configuration_congestion_control_algorithm validate invalid",
            ));
        }
    }

    configuration.datagram_send_buffer_size(
        usize::try_from(base_configuration.datagram_send_buffer_size).unwrap_or(usize::MAX),
    );

    configuration.initial_rtt(base_configuration.initial_rtt);

    let max_streams_bidi = QuicVarInt::try_from(base_configuration.max_streams_bidi)
        .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
    configuration.max_concurrent_bidi_streams(max_streams_bidi);

    let max_streams_uni = QuicVarInt::try_from(base_configuration.max_streams_uni)
        .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
    configuration.max_concurrent_uni_streams(max_streams_uni);

    let max_idle_timeout = QuicIdleTimeout::try_from(base_configuration.max_idle_timeout)
        .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
    configuration.max_idle_timeout(Some(max_idle_timeout));

    let max_send_udp_payload_size = u16::try_from(base_configuration.max_send_udp_payload_size)
        .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
    let mut mtu_discovery_configuration = QuicMtuDiscoveryConfig::default();
    mtu_discovery_configuration.upper_bound(max_send_udp_payload_size);
    configuration.mtu_discovery_config(Some(mtu_discovery_configuration));

    let connection_receive_window =
        QuicVarInt::try_from(base_configuration.connection_receive_window)
            .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
    configuration.receive_window(connection_receive_window);

    configuration.send_window(base_configuration.connection_send_window);

    let stream_receive_window = QuicVarInt::try_from(base_configuration.stream_receive_window)
        .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
    configuration.stream_receive_window(stream_receive_window);

    Ok(configuration)
}

#[cfg(test)]
mod tests;
