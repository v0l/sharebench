use std::fs::File;
use std::io::{self, Cursor, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub trait Source: Send + Sync + 'static {
    fn size(&self) -> u64;
    fn open(&self, offset: u64) -> io::Result<Box<dyn Read + Send>>;
}

struct FileSource {
    path: PathBuf,
    size: u64,
}

impl Source for FileSource {
    fn size(&self) -> u64 {
        self.size
    }

    fn open(&self, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(offset))?;
        Ok(Box::new(file.take(self.size.saturating_sub(offset))))
    }
}

struct Bytes(Arc<[u8]>);

impl Source for Bytes {
    fn size(&self) -> u64 {
        self.0.len() as u64
    }

    fn open(&self, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        let mut cursor = Cursor::new(self.0.clone());
        cursor.set_position(offset);
        Ok(Box::new(cursor))
    }
}

#[derive(Clone)]
pub struct Part {
    pub path: String,
    pub source: Arc<dyn Source>,
}

#[derive(Clone)]
pub struct Item {
    pub name: String,
    pub kind: String,
    pub parts: Vec<Part>,
}

impl Item {
    pub fn new(name: &str, kind: &str, source: impl Source) -> Item {
        Item {
            name: name.into(),
            kind: kind.into(),
            parts: vec![Part {
                path: name.into(),
                source: Arc::new(source),
            }],
        }
    }

    pub fn bytes(name: &str, kind: &str, data: impl Into<Arc<[u8]>>) -> Item {
        Item::new(name, kind, Bytes(data.into()))
    }

    pub fn from_path(path: &Path, kind: &str) -> io::Result<Item> {
        let path = path.canonicalize()?;
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| io::Error::other("path has no usable name"))?
            .to_owned();
        let mut parts = Vec::new();
        walk(&path, name.clone(), &mut parts)?;
        Ok(Item {
            name,
            kind: kind.into(),
            parts,
        })
    }

    pub fn size(&self) -> u64 {
        self.parts.iter().map(|p| p.source.size()).sum()
    }
}

fn walk(path: &Path, relative: String, parts: &mut Vec<Part>) -> io::Result<()> {
    let meta = path.symlink_metadata()?;
    if meta.is_dir() {
        let mut entries = std::fs::read_dir(path)?.collect::<io::Result<Vec<_>>>()?;
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let name = entry.file_name();
            let name = name
                .to_str()
                .ok_or_else(|| io::Error::other("file name is not unicode"))?;
            walk(&entry.path(), format!("{relative}/{name}"), parts)?;
        }
    } else if meta.is_file() {
        parts.push(Part {
            path: relative,
            source: Arc::new(FileSource {
                path: path.to_owned(),
                size: meta.len(),
            }),
        });
    } else {
        log::warn!("skipping {path:?}: not a regular file or folder");
    }
    Ok(())
}
