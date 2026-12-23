use std::io::{self, Write};
use std::path::Path;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

pub(crate) struct Identity {
    pub cert: CertificateDer<'static>,
    pub key: PrivateKeyDer<'static>,
    pub id: String,
}

pub(crate) fn fingerprint(cert: &[u8]) -> String {
    blake3::hash(cert).to_hex().to_string()
}

impl Identity {
    pub fn load_or_create(dir: &Path) -> io::Result<Identity> {
        let path = dir.join("identity.pem");
        if !path.exists() {
            let made = rcgen::generate_simple_self_signed(vec!["sharebench".to_owned()])
                .map_err(io::Error::other)?;
            let mut file = tempfile::NamedTempFile::new_in(dir)?;
            file.write_all(made.cert.pem().as_bytes())?;
            file.write_all(made.signing_key.serialize_pem().as_bytes())?;
            match file.persist_noclobber(&path) {
                Ok(_) => log::info!("created a new identity"),
                Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.error),
            }
        }
        let pem = std::fs::read(&path)?;
        let cert = CertificateDer::from_pem_slice(&pem).map_err(io::Error::other)?;
        let key = PrivateKeyDer::from_pem_slice(&pem).map_err(io::Error::other)?;
        let id = fingerprint(&cert);
        Ok(Identity { cert, key, id })
    }
}
