use std::io::{self, Read};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use bytes::Bytes;
use futures_util::Stream;
use http_body_util::{BodyExt, BodyStream};
use hyper::body::Incoming;
use hyper::client::conn::http1::SendRequest;
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::identity::fingerprint;
use crate::node::{Node, Report, describe};
use crate::stage::check_path;
use crate::store::{Direction, Peer};
use crate::wire::*;
use crate::{Error, Item, Result, Source, tls};

const CHUNK: usize = 64 * 1024;
const CONNECT_LIMIT: Duration = Duration::from_secs(10);

pub(crate) fn source_body(
    source: Arc<dyn Source>,
    offset: u64,
) -> impl Stream<Item = io::Result<Bytes>> + Send {
    let (sender, receiver) = tokio::sync::mpsc::channel::<io::Result<Bytes>>(4);
    tokio::task::spawn_blocking(move || {
        let mut reader = match source.open(offset) {
            Ok(reader) => reader,
            Err(e) => return drop(sender.blocking_send(Err(e))),
        };
        let mut buffer = vec![0; CHUNK];
        loop {
            let item = match reader.read(&mut buffer) {
                Ok(0) => return,
                Ok(n) => Ok(Bytes::copy_from_slice(&buffer[..n])),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    log::error!("cannot read source: {e}");
                    Err(e)
                }
            };
            let failed = item.is_err();
            if sender.blocking_send(item).is_err() || failed {
                return;
            }
        }
    });
    futures_util::stream::unfold(receiver, |mut receiver| async {
        receiver.recv().await.map(|item| (item, receiver))
    })
}

struct Connection {
    sender: SendRequest<Body>,
    id: String,
}

fn cut(error: impl std::fmt::Display) -> Error {
    Error::Interrupted(error.to_string())
}

fn segment(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

impl Connection {
    async fn send(&mut self, method: Method, path: &str, body: Body) -> Result<Incoming> {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "sharebench")
            .header("content-type", "application/json")
            .body(body)
            .map_err(|e| Error::Peer(e.to_string()))?;
        self.sender.ready().await.map_err(cut)?;
        let response = self.sender.send_request(request).await.map_err(cut)?;
        let status = response.status();
        if status.is_success() {
            return Ok(response.into_body());
        }
        let text = response
            .into_body()
            .collect()
            .await
            .map_err(cut)?
            .to_bytes();
        let text = clean_name(&String::from_utf8_lossy(&text));
        Err(match status {
            StatusCode::UNAUTHORIZED => Error::NotPaired,
            StatusCode::FORBIDDEN => Error::Declined,
            StatusCode::NOT_FOUND => Error::NotFound(text),
            StatusCode::UNPROCESSABLE_ENTITY => Error::Corrupt,
            StatusCode::REQUEST_TIMEOUT => Error::Interrupted(text),
            _ => Error::Peer(text),
        })
    }

    async fn read<T: DeserializeOwned>(body: Incoming) -> Result<T> {
        let bytes = body.collect().await.map_err(cut)?.to_bytes();
        serde_json::from_slice(&bytes).map_err(|e| Error::Peer(e.to_string()))
    }

    async fn get<T: DeserializeOwned>(&mut self, path: &str) -> Result<T> {
        let body = self.send(Method::GET, path, Body::empty()).await?;
        Self::read(body).await
    }

    async fn post(&mut self, path: &str, value: &impl Serialize) -> Result<Incoming> {
        let json = serde_json::to_vec(value).map_err(io::Error::other)?;
        self.send(Method::POST, path, Body::from(json)).await
    }
}

impl Node {
    async fn connect(&self, addrs: &[SocketAddr]) -> Result<Connection> {
        let mut failure = "no address".to_owned();
        for addr in addrs {
            let connected = tokio::time::timeout(CONNECT_LIMIT, self.connect_one(*addr))
                .await
                .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
            match connected {
                Ok(connection) => return Ok(connection),
                Err(e) => {
                    log::warn!("cannot connect to {addr}: {e}");
                    failure = e.to_string();
                }
            }
        }
        Err(Error::Connect(failure))
    }

    async fn connect_one(&self, addr: SocketAddr) -> io::Result<Connection> {
        let tcp = TcpStream::connect(addr).await?;
        let connector = TlsConnector::from(tls::client(&self.0.identity)?);
        let name = ServerName::try_from("sharebench").map_err(io::Error::other)?;
        let stream = connector.connect(name, tcp).await?;
        let id = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|c| c.first())
            .map(|c| fingerprint(c))
            .ok_or_else(|| io::Error::other("peer sent no certificate"))?;
        let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(io::Error::other)?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                log::debug!("connection ended: {e}");
            }
        });
        Ok(Connection { sender, id })
    }

    async fn connect_paired(
        &self,
        addrs: &[SocketAddr],
        expected: Option<&str>,
    ) -> Result<(Connection, Peer)> {
        let connection = self.connect(addrs).await?;
        if expected.is_some_and(|id| id != connection.id) {
            return Err(Error::NotPaired);
        }
        let peer = self.peer(&connection.id)?;
        Ok((connection, peer))
    }

    pub async fn pair(&self, addrs: &[SocketAddr]) -> Result<Peer> {
        let mut connection = self.connect(addrs).await?;
        let nonce = random_hex()?;
        let start = PairStart {
            name: self.name().to_owned(),
            commit: blake3::hash(nonce.as_bytes()).to_hex().to_string(),
        };
        let body = connection.post("/v1/pair/start", &start).await?;
        let challenge: PairChallenge = Connection::read(body).await?;
        let peer = Peer {
            id: connection.id.clone(),
            name: clean_name(&challenge.name),
        };
        let code = pairing_code(self.id(), &peer.id, &nonce, &challenge.nonce);
        let asked = peer.clone();
        let mine = self.blocking(move |inner| inner.handler.confirm_pair(&asked, &code));
        let theirs = async {
            let body = connection
                .post("/v1/pair/reveal", &PairReveal { nonce })
                .await?;
            Connection::read::<PairAnswer>(body).await
        };
        let (mine, theirs) = tokio::join!(mine, theirs);
        let accepted = mine? && theirs?.accepted;
        let _ = connection
            .post("/v1/pair/confirm", &PairAnswer { accepted })
            .await?;
        self.remember(peer.clone())?;
        Ok(peer)
    }

    pub async fn items_of(
        &self,
        addrs: &[SocketAddr],
        expected: Option<&str>,
    ) -> Result<Vec<ItemInfo>> {
        let (mut connection, _) = self.connect_paired(addrs, expected).await?;
        let mut items: Vec<ItemInfo> = connection.get("/v1/items").await?;
        for item in &mut items {
            item.name = clean_name(&item.name);
            item.kind = clean_name(&item.kind);
        }
        Ok(items)
    }

    pub async fn send(
        &self,
        addrs: &[SocketAddr],
        expected: Option<&str>,
        item: &Item,
    ) -> Result<Report> {
        let (mut connection, peer) = self.connect_paired(addrs, expected).await?;
        let result = self.push(&mut connection, item).await;
        self.record(Direction::Sent, &peer.id, &item.name, item.size(), &result);
        result
    }

    async fn push(&self, connection: &mut Connection, item: &Item) -> Result<Report> {
        let described = item.clone();
        let offer = self
            .blocking(move |_| {
                Ok::<_, io::Error>(Offer {
                    files: describe(&described)?,
                    name: described.name,
                    kind: described.kind,
                })
            })
            .await??;
        let body = connection.post("/v1/offers", &offer).await?;
        let accepted: Accepted = Connection::read(body).await?;
        if accepted.offsets.len() != offer.files.len() {
            return Err(Error::Peer("wrong number of offsets".into()));
        }
        let mut resumed = 0;
        for (index, (part, &offset)) in item.parts.iter().zip(&accepted.offsets).enumerate() {
            resumed += offset;
            log::info!("sending {:?} from {offset}", part.path);
            let path = format!(
                "/v1/offers/{}/files/{index}?offset={offset}",
                segment(&accepted.id)
            );
            let body = Body::from_stream(source_body(part.source.clone(), offset));
            let _ = connection.send(Method::PUT, &path, body).await?;
        }
        let path = format!("/v1/offers/{}/done", segment(&accepted.id));
        let _ = connection.send(Method::POST, &path, Body::empty()).await?;
        Ok(Report {
            name: offer.name.clone(),
            bytes: offer.size(),
            resumed,
        })
    }

    pub async fn fetch(
        &self,
        addrs: &[SocketAddr],
        expected: Option<&str>,
        name: &str,
    ) -> Result<Report> {
        let (mut connection, peer) = self.connect_paired(addrs, expected).await?;
        let base = format!("/v1/items/{}", segment(name));
        let offer: Offer = connection.get(&base).await?;
        let mut offer = offer;
        offer.name = clean_name(&offer.name);
        offer.kind = clean_name(&offer.kind);
        let id = peer.id.clone();
        let result = self.pull(&mut connection, &base, peer, offer.clone()).await;
        self.record(Direction::Received, &id, &offer.name, offer.size(), &result);
        result
    }

    async fn pull(
        &self,
        connection: &mut Connection,
        base: &str,
        peer: Peer,
        offer: Offer,
    ) -> Result<Report> {
        for file in &offer.files {
            check_path(&file.path)?;
        }
        let mut resumed = 0;
        for (index, file) in offer.files.iter().enumerate() {
            let offset = self.0.staging.offset(&peer.id, file).await;
            resumed += offset;
            log::info!("fetching {:?} from {offset}", file.path);
            let path = format!("{base}/files/{index}?offset={offset}");
            let body = connection.send(Method::GET, &path, Body::empty()).await?;
            let data = futures_util::StreamExt::filter_map(BodyStream::new(body), |frame| async {
                frame.map(|f| f.into_data().ok()).transpose()
            });
            self.0.staging.write(&peer.id, file, offset, data).await?;
        }
        let report = Report {
            name: offer.name.clone(),
            bytes: offer.size(),
            resumed,
        };
        self.deliver(peer, offer).await?;
        let done = format!("{base}/done");
        if let Err(e) = connection.send(Method::POST, &done, Body::empty()).await {
            log::warn!("could not tell the peer the fetch finished: {e}");
        }
        Ok(report)
    }
}
