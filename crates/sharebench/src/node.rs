use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::identity::Identity;
use crate::stage::Staging;
use crate::store::{Direction, Entry, Peer, Store};
use crate::wire::{FileInfo, ItemInfo, Offer, clean_name};
use crate::{Error, Item, Result};

pub struct Arrival {
    pub peer: Peer,
    pub offer: Offer,
    pub files: Vec<(String, PathBuf)>,
}

pub trait Handler: Send + Sync + 'static {
    fn confirm_pair(&self, peer: &Peer, code: &str) -> bool;
    fn accept(&self, peer: &Peer, offer: &Offer) -> bool;
    fn receive(&self, arrival: Arrival) -> io::Result<()>;
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct Report {
    pub name: String,
    pub bytes: u64,
    pub resumed: u64,
}

pub(crate) struct Inner {
    pub identity: Identity,
    pub name: String,
    pub store: Store,
    pub staging: Staging,
    pub handler: Arc<dyn Handler>,
    pub items: Mutex<HashMap<String, Item>>,
}

#[derive(Clone)]
pub struct Node(pub(crate) Arc<Inner>);

pub struct Listening {
    pub addr: SocketAddr,
    pub(crate) task: tokio::task::JoinHandle<()>,
}

impl Listening {
    pub async fn wait(mut self) {
        if let Err(e) = (&mut self.task).await {
            log::error!("listener stopped: {e}");
        }
    }
}

impl Drop for Listening {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Node {
    pub fn open(data_dir: &Path, name: &str, handler: Arc<dyn Handler>) -> Result<Node> {
        std::fs::create_dir_all(data_dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(data_dir, std::fs::Permissions::from_mode(0o700))?;
        }
        let staging = Staging::new(data_dir);
        if let Err(e) = staging.expire() {
            log::warn!("cannot expire stale partials: {e}");
        }
        Ok(Node(Arc::new(Inner {
            identity: Identity::load_or_create(data_dir)?,
            name: clean_name(name),
            store: Store::new(data_dir),
            staging,
            handler,
            items: Mutex::default(),
        })))
    }

    pub fn id(&self) -> &str {
        &self.0.identity.id
    }

    pub fn name(&self) -> &str {
        &self.0.name
    }

    pub fn offer(&self, item: Item) {
        log::info!("offering {:?} ({} bytes)", item.name, item.size());
        self.items().insert(item.name.clone(), item);
    }

    pub fn withdraw(&self, name: &str) {
        self.items().remove(name);
    }

    pub fn offered(&self) -> Vec<ItemInfo> {
        let mut list: Vec<ItemInfo> = self
            .items()
            .values()
            .map(|i| ItemInfo {
                name: i.name.clone(),
                kind: i.kind.clone(),
                size: i.size(),
            })
            .collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }

    pub(crate) fn items(&self) -> std::sync::MutexGuard<'_, HashMap<String, Item>> {
        self.0.items.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn peers(&self) -> Result<Vec<Peer>> {
        Ok(self.0.store.peers()?)
    }

    pub fn unpair(&self, id: &str) -> Result<()> {
        self.0.store.update_peers(|p| p.retain(|p| p.id != id))?;
        self.0.staging.forget(id)?;
        log::info!("unpaired {id}");
        Ok(())
    }

    pub fn history(&self) -> Result<Vec<Entry>> {
        Ok(self.0.store.history()?)
    }

    pub(crate) fn remember(&self, peer: Peer) -> Result<()> {
        log::info!("paired with {:?} {}", peer.name, peer.id);
        self.0.store.update_peers(|peers| {
            peers.retain(|p| p.id != peer.id);
            peers.push(peer);
        })?;
        Ok(())
    }

    pub(crate) fn peer(&self, id: &str) -> Result<Peer> {
        self.peers()?
            .into_iter()
            .find(|p| p.id == id)
            .ok_or(Error::NotPaired)
    }

    pub(crate) fn record<T>(
        &self,
        direction: Direction,
        peer: &str,
        name: &str,
        bytes: u64,
        result: &Result<T>,
    ) {
        let outcome = match result {
            Ok(_) => "ok".to_owned(),
            Err(e) => e.to_string(),
        };
        log::info!("{direction:?} {name:?} ({bytes} bytes) peer {peer}: {outcome}");
        self.0.store.record(Entry {
            time: 0,
            direction,
            peer: peer.to_owned(),
            name: name.to_owned(),
            bytes,
            outcome,
        });
    }

    pub(crate) async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(Arc<Inner>) -> T + Send + 'static,
    ) -> Result<T> {
        let inner = self.0.clone();
        tokio::task::spawn_blocking(move || work(inner))
            .await
            .map_err(|e| Error::Io(io::Error::other(e)))
    }

    pub(crate) async fn deliver(&self, peer: Peer, offer: Offer) -> Result<()> {
        let files: Vec<(String, PathBuf)> = offer
            .files
            .iter()
            .map(|f| (f.path.clone(), self.0.staging.path(&peer.id, f)))
            .collect();
        let staged: Vec<PathBuf> = files.iter().map(|f| f.1.clone()).collect();
        let arrival = Arrival { peer, offer, files };
        self.blocking(move |inner| inner.handler.receive(arrival))
            .await??;
        for path in staged {
            match std::fs::remove_file(path) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => {
                    log::warn!("cannot remove staged file: {e}")
                }
                _ => {}
            }
        }
        Ok(())
    }
}

pub(crate) fn describe(item: &Item) -> io::Result<Vec<FileInfo>> {
    item.parts
        .iter()
        .map(|part| {
            let mut hasher = blake3::Hasher::new();
            hasher.update_reader(part.source.open(0)?)?;
            Ok(FileInfo {
                path: part.path.clone(),
                size: part.source.size(),
                hash: hasher.finalize().to_hex().to_string(),
            })
        })
        .collect()
}

fn safe(component: &str) -> String {
    let options = sanitize_filename::Options {
        windows: true,
        truncate: true,
        replacement: "_",
    };
    let cleaned = sanitize_filename::sanitize_with_options(component, options);
    match cleaned.as_str() {
        "" | "." | ".." => "_".to_owned(),
        _ => cleaned,
    }
}

fn unused(dir: &Path, name: &str) -> PathBuf {
    let (stem, ext) = match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => (stem, format!(".{ext}")),
        _ => (name, String::new()),
    };
    let mut path = dir.join(name);
    let mut number = 1;
    while path.symlink_metadata().is_ok() {
        path = dir.join(format!("{stem} ({number}){ext}"));
        number += 1;
    }
    path
}

pub fn save_into(dir: &Path, arrival: &Arrival) -> io::Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let mut roots: HashMap<String, PathBuf> = HashMap::new();
    let mut saved = Vec::new();
    for (path, staged) in &arrival.files {
        crate::stage::check_path(path).map_err(io::Error::other)?;
        let mut parts = path.split('/');
        let first = safe(parts.next().unwrap_or_default());
        let mut target = roots
            .entry(first.clone())
            .or_insert_with(|| unused(dir, &first))
            .clone();
        for part in parts {
            target.push(safe(part));
        }
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if let Err(e) = std::fs::hard_link(staged, &target) {
            log::debug!("cannot link, copying instead: {e}");
            let mut out = std::fs::File::create_new(&target)?;
            io::copy(&mut std::fs::File::open(staged)?, &mut out)?;
        }
        saved.push(target);
    }
    Ok(saved)
}
