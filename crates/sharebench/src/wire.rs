use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileInfo {
    pub path: String,
    pub size: u64,
    pub hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Offer {
    pub name: String,
    pub kind: String,
    pub files: Vec<FileInfo>,
}

impl Offer {
    pub fn size(&self) -> u64 {
        self.files.iter().map(|f| f.size).sum()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ItemInfo {
    pub name: String,
    pub kind: String,
    pub size: u64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PairStart {
    pub name: String,
    pub commit: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PairChallenge {
    pub name: String,
    pub nonce: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PairReveal {
    pub nonce: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PairAnswer {
    pub accepted: bool,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Accepted {
    pub id: String,
    pub offsets: Vec<u64>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Offset {
    pub offset: u64,
}

pub(crate) fn pairing_code(initiator: &str, responder: &str, a: &str, b: &str) -> String {
    let input = [initiator, responder, a, b].join("\n");
    let key = blake3::derive_key("sharebench v1 pairing code", input.as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&key[..8]);
    let number = u64::from_le_bytes(first) % 1_000_000;
    format!("{:03} {:03}", number / 1000, number % 1000)
}

pub(crate) fn random_hex() -> std::io::Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| std::io::Error::other(e.to_string()))?;
    Ok(blake3::Hash::from_bytes(bytes).to_hex().to_string())
}

pub(crate) fn clean_name(name: &str) -> String {
    name.chars().filter(|c| !c.is_control()).take(64).collect()
}
