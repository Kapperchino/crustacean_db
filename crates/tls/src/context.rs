use std::{
    fmt::{self, Display, Formatter},
    iter::successors,
    net::IpAddr,
    sync::Arc,
};

use pkcs8::EncryptedPrivateKeyInfo;
use rustls::{
    ClientConfig, ClientConnection, Connection, ServerConfig, ServerConnection, SignatureScheme,
    client::{ResolvesClientCert, Resumption},
    crypto::{CryptoProvider, ring},
    server::{ClientHello, NoServerSessionStorage, ResolvesServerCert},
    sign::CertifiedKey,
};
use rustls_pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, pem::PemObject,
};

use crate::{certificate::Certificate, rule::Policy, settings::Loaded, verifier::Verifier};

const SEALED_KEY: &str = "ENCRYPTED PRIVATE KEY";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unusable(pub String);

impl Display for Unusable {
    fn fmt(&self, formatter: &mut Formatter) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

fn unusable(problem: impl Display) -> Unusable {
    Unusable(problem.to_string())
}

#[derive(Debug)]
struct Identity(Option<Arc<CertifiedKey>>);

impl ResolvesServerCert for Identity {
    fn resolve(&self, _hello: ClientHello) -> Option<Arc<CertifiedKey>> {
        self.0.clone()
    }
}

impl ResolvesClientCert for Identity {
    fn resolve(&self, _hints: &[&[u8]], _schemes: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        self.0.clone()
    }

    fn has_certs(&self) -> bool {
        self.0.is_some()
    }
}

fn certificates(pem: &[u8]) -> Result<Vec<Certificate>, Unusable> {
    CertificateDer::pem_slice_iter(pem)
        .map(|der| {
            let der = der.map_err(unusable)?;
            Certificate::read(&der).ok_or_else(|| unusable("unreadable certificate"))
        })
        .collect()
}

fn unsealed(pem: &[u8], password: &str) -> Result<Option<PrivateKeyDer<'static>>, Unusable> {
    let text = String::from_utf8_lossy(pem);
    let (begin, end) = (
        format!("-----BEGIN {SEALED_KEY}-----"),
        format!("-----END {SEALED_KEY}-----"),
    );
    let sealed = text
        .split_once(&begin)
        .and_then(|(_, rest)| rest.split_once(&end))
        .map(|(body, _)| format!("{begin}{body}{end}\n").replace("\r\n", "\n"));
    let open = |sealed: String| {
        let (_, document) = pkcs8::SecretDocument::from_pem(&sealed).map_err(unusable)?;
        let info = EncryptedPrivateKeyInfo::try_from(document.as_bytes()).map_err(unusable)?;
        let key = info.decrypt(password).map_err(unusable)?;
        let key = PrivatePkcs8KeyDer::from(key.as_bytes().to_vec());
        Ok(PrivateKeyDer::from(key))
    };
    sealed.map(open).transpose()
}

fn key(loaded: &Loaded) -> Result<Option<PrivateKeyDer<'static>>, Unusable> {
    match loaded.key.is_empty() {
        true => Ok(None),
        false => match unsealed(&loaded.key, &loaded.password)? {
            Some(key) => Ok(Some(key)),
            None => PrivateKeyDer::from_pem_slice(&loaded.key)
                .map(Some)
                .map_err(unusable),
        },
    }
}

fn completed(own: &Certificate, authorities: &[Certificate]) -> Vec<CertificateDer<'static>> {
    let issuer = |last: &&Certificate| {
        let mut issuers = authorities.iter().filter(|it| last.is_issued_by(it));
        issuers.next().filter(|_| !last.is_self_issued())
    };
    successors(Some(own), issuer)
        .take(authorities.len() + 1)
        .map(|it| it.der().clone())
        .collect()
}

fn identity(
    loaded: &Loaded,
    authorities: &[Certificate],
    provider: &CryptoProvider,
) -> Result<Identity, Unusable> {
    let key = key(loaded)?;
    let own = certificates(&loaded.certificate)?;
    (loaded.certificate.is_empty() || !own.is_empty())
        .then_some(())
        .ok_or_else(|| unusable("no start line"))?;
    let pair = key.filter(|_| !own.is_empty()).map(|key| {
        let chain = match &own[..] {
            [only] => completed(only, authorities),
            _ => own.iter().map(|it| it.der().clone()).collect(),
        };
        match CertifiedKey::from_der(chain, key, provider) {
            Ok(pair) => Ok(Some(Arc::new(pair))),
            Err(rustls::Error::InconsistentKeys(_)) => Ok(None),
            Err(error) => Err(unusable(error)),
        }
    });
    pair.transpose().map(|pair| Identity(pair.flatten()))
}

#[derive(Clone, Debug)]
pub struct Context {
    client: Arc<ClientConfig>,
    server: Arc<ServerConfig>,
}

impl Context {
    pub fn of(loaded: &Loaded) -> Result<Self, Unusable> {
        let provider = Arc::new(ring::default_provider());
        let policy = Policy::read(&loaded.verify_peers);
        let policy = policy.map_err(|_| unusable("malformed peer verification"))?;
        let authorities = certificates(&loaded.authorities)?;
        let identity = Arc::new(identity(loaded, &authorities, &provider)?);
        let algorithms = provider.signature_verification_algorithms;
        let verifier = Arc::new(Verifier::new(policy, &authorities, algorithms));
        let mut client = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(unusable)?
            .dangerous()
            .with_custom_certificate_verifier(verifier.clone())
            .with_client_cert_resolver(identity.clone());
        client.enable_sni = false;
        client.resumption = Resumption::disabled();
        let mut server = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(unusable)?
            .with_client_cert_verifier(verifier)
            .with_cert_resolver(identity);
        server.session_storage = Arc::new(NoServerSessionStorage {});
        server.send_tls13_tickets = 0;
        Ok(Self {
            client: Arc::new(client),
            server: Arc::new(server),
        })
    }

    pub fn calling(&self, far_end: IpAddr) -> Result<Connection, rustls::Error> {
        let name = ServerName::IpAddress(far_end.into());
        ClientConnection::new(self.client.clone(), name).map(Connection::Client)
    }

    pub fn answering(&self) -> Result<Connection, rustls::Error> {
        ServerConnection::new(self.server.clone()).map(Connection::Server)
    }
}
