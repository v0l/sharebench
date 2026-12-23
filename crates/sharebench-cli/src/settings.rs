use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Settings {
    pub name: String,
    pub inbox: PathBuf,
    pub listen: SocketAddr,
    pub mdns: bool,
    pub log: String,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            name: gethostname::gethostname().to_string_lossy().into_owned(),
            inbox: dirs::download_dir()
                .or_else(dirs::home_dir)
                .unwrap_or_default()
                .join("sharebench"),
            listen: SocketAddr::from(([0, 0, 0, 0], 0)),
            mdns: true,
            log: "info".to_owned(),
        }
    }
}

impl Settings {
    pub fn load(path: &Path, required: bool) -> io::Result<Settings> {
        match std::fs::read_to_string(path) {
            Ok(text) => toml::from_str(&text)
                .map_err(|e| io::Error::other(format!("{}: {e}", path.display()))),
            Err(e) if e.kind() == io::ErrorKind::NotFound && !required => Ok(Settings::default()),
            Err(e) => Err(io::Error::other(format!("{}: {e}", path.display()))),
        }
    }
}
