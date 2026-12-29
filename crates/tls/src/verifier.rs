use std::{
    collections::BTreeSet,
    error::Error,
    fmt::{self, Display, Formatter},
    sync::Arc,
};

use rustls::{
    CertificateError, DigitallySignedStruct, DistinguishedName, OtherError, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature},
    server::danger::{ClientCertVerified, ClientCertVerifier},
};
use rustls_pki_types::{CertificateDer, ServerName, TrustAnchor, UnixTime};
use webpki::{EndEntityCert, KeyUsage, anchor_from_trusted_cert};

use crate::{
    certificate::{Certificate, Purpose},
    rule::{Mismatch, Policy, Scrutiny},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    Untrusted(String),
    Mismatched(BTreeSet<Mismatch>),
}

impl Refusal {
    pub fn reasons(&self) -> Vec<&'static str> {
        match self {
            Self::Untrusted(_) => vec!["preverification failed"],
            Self::Mismatched(mismatches) => mismatches
                .iter()
                .map(|mismatch| match mismatch {
                    Mismatch::Subject => "Cert subject match failure",
                    Mismatch::Issuer => "Cert issuer match failure",
                    Mismatch::Root => "Root subject match failure",
                })
                .collect(),
        }
    }

    pub fn within(error: &rustls::Error) -> Option<&Self> {
        match error {
            rustls::Error::InvalidCertificate(CertificateError::Other(OtherError(refusal))) => {
                refusal.downcast_ref()
            }
            _ => None,
        }
    }
}

impl Display for Refusal {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.reasons().join(", "))
    }
}

impl Error for Refusal {}

impl From<Refusal> for rustls::Error {
    fn from(refusal: Refusal) -> Self {
        Self::InvalidCertificate(CertificateError::Other(OtherError(Arc::new(refusal))))
    }
}

#[derive(Debug)]
struct Anchor {
    trust: TrustAnchor<'static>,
    certificate: Certificate,
}

#[derive(Debug)]
pub struct Verifier {
    policy: Policy,
    anchors: Vec<Anchor>,
    issuers: Vec<CertificateDer<'static>>,
    algorithms: WebPkiSupportedAlgorithms,
}

fn untrusted(problem: impl Display) -> Refusal {
    Refusal::Untrusted(problem.to_string())
}

impl Verifier {
    pub fn new(
        policy: Policy,
        authorities: &[Certificate],
        algorithms: WebPkiSupportedAlgorithms,
    ) -> Self {
        let (roots, issuers): (Vec<_>, Vec<_>) = authorities
            .iter()
            .partition(|authority| authority.is_self_issued());
        let anchors = roots.into_iter().filter_map(|root| {
            let trust = anchor_from_trusted_cert(root.der()).ok()?.to_owned();
            Some(Anchor {
                trust,
                certificate: root.clone(),
            })
        });
        Self {
            policy,
            anchors: anchors.collect(),
            issuers: issuers.into_iter().map(|it| it.der().clone()).collect(),
            algorithms,
        }
    }

    fn examine(
        &self,
        leaf: &CertificateDer,
        company: &[CertificateDer],
        now: UnixTime,
        purpose: Purpose,
    ) -> Result<(), Refusal> {
        match self.policy.scrutiny() {
            Scrutiny::None => Ok(()),
            Scrutiny::Full => {
                let certificate =
                    Certificate::read(leaf).ok_or_else(|| untrusted("unreadable certificate"))?;
                let pinned = self
                    .anchors
                    .iter()
                    .find(|anchor| anchor.certificate.der() == leaf);
                let root = match pinned {
                    Some(anchor) => Self::examine_pinned(&anchor.certificate, now, purpose),
                    None => self.examine_chain(leaf, company, now, purpose),
                }?;
                let verdict = self.policy.admits(&certificate, root);
                verdict.map_err(Refusal::Mismatched)
            }
        }
    }

    fn examine_pinned(
        own: &Certificate,
        now: UnixTime,
        purpose: Purpose,
    ) -> Result<&Certificate, Refusal> {
        match (own.is_alive(now), own.serves(purpose)) {
            (false, _) => Err(untrusted("certificate has expired or is not yet valid")),
            (true, false) => Err(untrusted("unsupported certificate purpose")),
            (true, true) => Ok(own),
        }
    }

    fn examine_chain(
        &self,
        leaf: &CertificateDer,
        company: &[CertificateDer],
        now: UnixTime,
        purpose: Purpose,
    ) -> Result<&Certificate, Refusal> {
        let leaf = EndEntityCert::try_from(leaf).map_err(untrusted)?;
        let anchors: Vec<TrustAnchor> = self.anchors.iter().map(|it| it.trust.clone()).collect();
        let issuers: Vec<CertificateDer> = company.iter().chain(&self.issuers).cloned().collect();
        let usage = match purpose {
            Purpose::Server => KeyUsage::server_auth(),
            Purpose::Client => KeyUsage::client_auth(),
        };
        let path = leaf
            .verify_for_usage(
                self.algorithms.all,
                &anchors,
                &issuers,
                now,
                usage,
                None,
                None,
            )
            .map_err(untrusted)?;
        let mut roots = self.anchors.iter().filter(|it| it.trust == *path.anchor());
        let root = roots.find(|root| root.certificate.is_alive(now));
        root.map(|root| &root.certificate)
            .ok_or_else(|| untrusted("the root certificate has expired or is not yet valid"))
    }

    fn check_tls12(
        &self,
        message: &[u8],
        certificate: &CertificateDer,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, certificate, signed, &self.algorithms)
    }

    fn check_tls13(
        &self,
        message: &[u8],
        certificate: &CertificateDer,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, certificate, signed, &self.algorithms)
    }
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        leaf: &CertificateDer,
        company: &[CertificateDer],
        _name: &ServerName,
        _stapled: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.examine(leaf, company, now, Purpose::Server)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.check_tls12(message, certificate, signed)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.check_tls13(message, certificate, signed)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

impl ClientCertVerifier for Verifier {
    fn client_auth_mandatory(&self) -> bool {
        false
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        leaf: &CertificateDer,
        company: &[CertificateDer],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.examine(leaf, company, now, Purpose::Client)?;
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.check_tls12(message, certificate, signed)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.check_tls13(message, certificate, signed)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}
