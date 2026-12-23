use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use tokio::io::AsyncWriteExt;

use crate::wire::FileInfo;
use crate::{Error, Result};

const IDLE_LIMIT: Duration = Duration::from_secs(60);
const PARTIAL_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

pub(crate) struct Staging {
    root: PathBuf,
    locks: Mutex<HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>,
}

pub(crate) fn check_path(path: &str) -> Result<()> {
    let bad = path
        .split('/')
        .any(|c| c.is_empty() || c == "." || c == "..");
    if bad {
        return Err(Error::BadPath(path.to_owned()));
    }
    Ok(())
}

impl Staging {
    pub fn new(data_dir: &Path) -> Staging {
        Staging {
            root: data_dir.join("partial"),
            locks: Mutex::default(),
        }
    }

    fn peer_dir(&self, peer: &str) -> PathBuf {
        self.root.join(&peer[..16.min(peer.len())])
    }

    pub fn path(&self, peer: &str, file: &FileInfo) -> PathBuf {
        let key = blake3::hash(format!("{}\n{}", file.path, file.hash).as_bytes());
        self.peer_dir(peer).join(format!("{}.part", key.to_hex()))
    }

    pub fn forget(&self, peer: &str) -> io::Result<()> {
        let dir = self.peer_dir(peer);
        match std::fs::remove_dir_all(&dir) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    pub fn expire(&self) -> io::Result<usize> {
        self.expire_at(SystemTime::now(), PARTIAL_MAX_AGE)
    }

    pub fn expire_at(&self, now: SystemTime, max_age: Duration) -> io::Result<usize> {
        let peers = match std::fs::read_dir(&self.root) {
            Ok(peers) => peers,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e),
        };
        let mut removed = 0;
        for peer in peers {
            let dir = peer?.path();
            if !dir.is_dir() {
                continue;
            }
            let mut files = match std::fs::read_dir(&dir) {
                Ok(files) => files,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let mut empty = true;
            for file in files.by_ref() {
                let file = file?;
                let meta = match file.metadata() {
                    Ok(meta) => meta,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e),
                };
                let stale = meta
                    .modified()
                    .is_ok_and(|t| now.duration_since(t).is_ok_and(|age| age > max_age));
                if stale {
                    std::fs::remove_file(file.path())?;
                    removed += 1;
                    log::info!("removed stale partial {}", file.path().display());
                    continue;
                }
                empty = false;
            }
            if empty {
                let _ = std::fs::remove_dir(&dir);
            }
        }
        Ok(removed)
    }

    fn lock(&self, path: &Path) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        locks.entry(path.to_owned()).or_default().clone()
    }

    pub async fn offset(&self, peer: &str, file: &FileInfo) -> u64 {
        let path = self.path(peer, file);
        let lock = self.lock(&path);
        let _guard = lock.lock().await;
        match tokio::fs::metadata(&path).await {
            Ok(meta) if meta.len() <= file.size => meta.len(),
            _ => 0,
        }
    }

    pub async fn write<E: std::fmt::Display>(
        &self,
        peer: &str,
        file: &FileInfo,
        offset: u64,
        body: impl Stream<Item = std::result::Result<Bytes, E>>,
    ) -> Result<()> {
        let path = self.path(peer, file);
        let lock = self.lock(&path);
        let _guard = lock.lock().await;
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let mut out = tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .await?;
        let have = out.metadata().await?.len();
        if offset > have || offset > file.size {
            return Err(Error::Peer(format!("offset {offset} is past {have}")));
        }
        out.set_len(offset).await?;
        tokio::io::AsyncSeekExt::seek(&mut out, io::SeekFrom::Start(offset)).await?;
        let mut length = offset;
        let mut body = std::pin::pin!(body);
        let cut = loop {
            match tokio::time::timeout(IDLE_LIMIT, body.next()).await {
                Ok(Some(Ok(chunk))) => {
                    length += chunk.len() as u64;
                    if length > file.size {
                        drop(out);
                        tokio::fs::remove_file(&path).await?;
                        return Err(Error::Corrupt);
                    }
                    out.write_all(&chunk).await?;
                }
                Ok(Some(Err(e))) => break Some(e.to_string()),
                Ok(None) => break None,
                Err(_) => break Some("no data received".to_owned()),
            }
        };
        out.flush().await?;
        drop(out);
        if length < file.size {
            let cause = cut.unwrap_or_else(|| "stream ended early".to_owned());
            log::warn!("kept {length} of {} bytes: {cause}", file.size);
            return Err(Error::Interrupted(cause));
        }
        self.verify(&path, file).await
    }

    async fn verify(&self, path: &Path, file: &FileInfo) -> Result<()> {
        let target = path.to_owned();
        let hash = tokio::task::spawn_blocking(move || {
            let mut hasher = blake3::Hasher::new();
            hasher.update_reader(std::fs::File::open(target)?)?;
            io::Result::Ok(hasher.finalize().to_hex().to_string())
        })
        .await
        .map_err(io::Error::other)??;
        if hash != file.hash {
            log::error!("hash mismatch for {:?}, discarding", file.path);
            tokio::fs::remove_file(path).await?;
            return Err(Error::Corrupt);
        }
        Ok(())
    }
}
