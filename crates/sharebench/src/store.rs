use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Peer {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    Sent,
    Received,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    #[serde(default)]
    pub time: u64,
    pub direction: Direction,
    pub peer: String,
    pub name: String,
    pub bytes: u64,
    pub outcome: String,
}

pub(crate) struct Store {
    dir: PathBuf,
    lock: Mutex<()>,
}

impl Store {
    pub fn new(dir: &Path) -> Store {
        Store {
            dir: dir.to_owned(),
            lock: Mutex::new(()),
        }
    }

    pub fn peers(&self) -> io::Result<Vec<Peer>> {
        match std::fs::read(self.dir.join("peers.json")) {
            Ok(data) => serde_json::from_slice(&data).map_err(io::Error::other),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }

    pub fn is_paired(&self, id: &str) -> bool {
        match self.peers() {
            Ok(peers) => peers.iter().any(|p| p.id == id),
            Err(e) => {
                log::error!("cannot read paired peers: {e}");
                false
            }
        }
    }

    pub fn update_peers(&self, change: impl FnOnce(&mut Vec<Peer>)) -> io::Result<()> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut peers = self.peers()?;
        change(&mut peers);
        let mut file = tempfile::NamedTempFile::new_in(&self.dir)?;
        file.write_all(&serde_json::to_vec_pretty(&peers)?)?;
        file.persist(self.dir.join("peers.json"))?;
        Ok(())
    }

    pub fn record(&self, mut entry: Entry) {
        entry.time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default();
        let written = serde_json::to_string(&entry)
            .map_err(io::Error::other)
            .and_then(|line| {
                let mut file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(self.dir.join("history.jsonl"))?;
                file.write_all(format!("{line}\n").as_bytes())
            });
        if let Err(e) = written {
            log::error!("cannot write history: {e}");
        }
    }

    pub fn history(&self) -> io::Result<Vec<Entry>> {
        match std::fs::read_to_string(self.dir.join("history.jsonl")) {
            Ok(text) => Ok(text
                .lines()
                .filter_map(|l| serde_json::from_str(l).ok())
                .collect()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }
}
