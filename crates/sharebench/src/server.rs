use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Extension, Json, Router};
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

use crate::client::source_body;
use crate::identity::fingerprint;
use crate::node::{Listening, Node, describe};
use crate::stage::check_path;
use crate::store::{Direction, Peer};
use crate::wire::*;
use crate::{Error, Result, tls};

const HANDSHAKE_LIMIT: Duration = Duration::from_secs(10);

#[derive(Clone)]
struct PeerId(String);

type Session = Arc<Mutex<Option<Pairing>>>;

enum Pairing {
    Challenged {
        name: String,
        commit: String,
        nonce: String,
    },
    Accepted(Peer),
}

struct Incoming {
    peer: Peer,
    offer: Offer,
}

struct App {
    node: Node,
    asking: Arc<tokio::sync::Mutex<()>>,
    offers: Mutex<HashMap<String, Arc<Incoming>>>,
}

type Shared = State<Arc<App>>;

fn status(error: &Error) -> StatusCode {
    match error {
        Error::NotPaired => StatusCode::UNAUTHORIZED,
        Error::Declined => StatusCode::FORBIDDEN,
        Error::NotFound(_) => StatusCode::NOT_FOUND,
        Error::Corrupt => StatusCode::UNPROCESSABLE_ENTITY,
        Error::Interrupted(_) => StatusCode::REQUEST_TIMEOUT,
        Error::BadPath(_) | Error::Peer(_) => StatusCode::BAD_REQUEST,
        Error::Connect(_) | Error::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        log::warn!("request refused: {self}");
        (status(&self), self.to_string()).into_response()
    }
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

async fn paired_only(
    State(app): Shared,
    Extension(PeerId(id)): Extension<PeerId>,
    request: Request,
    next: Next,
) -> Response {
    if !app.node.0.store.is_paired(&id) {
        return Error::NotPaired.into_response();
    }
    next.run(request).await
}

async fn pair_start(
    State(app): Shared,
    Extension(session): Extension<Session>,
    Json(start): Json<PairStart>,
) -> Result<Json<PairChallenge>> {
    let nonce = random_hex()?;
    *locked(&session) = Some(Pairing::Challenged {
        name: clean_name(&start.name),
        commit: start.commit,
        nonce: nonce.clone(),
    });
    Ok(Json(PairChallenge {
        name: app.node.name().to_owned(),
        nonce,
    }))
}

async fn pair_reveal(
    State(app): Shared,
    Extension(PeerId(id)): Extension<PeerId>,
    Extension(session): Extension<Session>,
    Json(reveal): Json<PairReveal>,
) -> Result<Json<PairAnswer>> {
    let challenged = locked(&session).take();
    let Some(Pairing::Challenged {
        name,
        commit,
        nonce,
    }) = challenged
    else {
        return Err(Error::Peer("no pairing in progress".into()));
    };
    if blake3::hash(reveal.nonce.as_bytes()).to_hex().as_str() != commit {
        return Err(Error::Peer("pairing commitment does not match".into()));
    }
    let code = pairing_code(&id, app.node.id(), &reveal.nonce, &nonce);
    let peer = Peer {
        id: id.clone(),
        name,
    };
    let Ok(asking) = app.asking.clone().try_lock_owned() else {
        return Err(Error::Peer("busy with another question".into()));
    };
    let asked = peer.clone();
    let accepted = app
        .node
        .blocking(move |inner| {
            let _asking = asking;
            inner.handler.confirm_pair(&asked, &code)
        })
        .await?;
    if accepted {
        *locked(&session) = Some(Pairing::Accepted(peer));
    }
    Ok(Json(PairAnswer { accepted }))
}

async fn pair_confirm(
    State(app): Shared,
    Extension(session): Extension<Session>,
    Json(answer): Json<PairAnswer>,
) -> Result<()> {
    match locked(&session).take() {
        Some(Pairing::Accepted(peer)) if answer.accepted => app.node.remember(peer),
        _ => Err(Error::Declined),
    }
}

async fn list_items(State(app): Shared) -> Json<Vec<ItemInfo>> {
    Json(app.node.offered())
}

fn item(app: &App, name: &str) -> Result<crate::Item> {
    app.node
        .items()
        .get(name)
        .cloned()
        .ok_or_else(|| Error::NotFound(name.to_owned()))
}

async fn item_manifest(State(app): Shared, Path(name): Path<String>) -> Result<Json<Offer>> {
    let item = item(&app, &name)?;
    let offer = app
        .node
        .blocking(move |_| {
            Ok::<_, io::Error>(Offer {
                files: describe(&item)?,
                name: item.name,
                kind: item.kind,
            })
        })
        .await??;
    Ok(Json(offer))
}

async fn item_file(
    State(app): Shared,
    Extension(PeerId(id)): Extension<PeerId>,
    Path((name, index)): Path<(String, usize)>,
    Query(Offset { offset }): Query<Offset>,
) -> Result<Body> {
    let item = item(&app, &name)?;
    let part = item
        .parts
        .get(index)
        .ok_or_else(|| Error::NotFound(name.clone()))?;
    if offset > part.source.size() {
        return Err(Error::Peer(format!("offset {offset} is past the end")));
    }
    log::info!("serving {:?} from {offset} to {id}", part.path);
    Ok(Body::from_stream(source_body(part.source.clone(), offset)))
}

async fn item_done(
    State(app): Shared,
    Extension(PeerId(id)): Extension<PeerId>,
    Path(name): Path<String>,
) -> Result<()> {
    let bytes = item(&app, &name)?.size();
    app.node.record(Direction::Sent, &id, &name, bytes, &Ok(()));
    Ok(())
}

async fn offer(
    State(app): Shared,
    Extension(PeerId(id)): Extension<PeerId>,
    Json(mut offer): Json<Offer>,
) -> Result<Json<Accepted>> {
    offer.name = clean_name(&offer.name);
    offer.kind = clean_name(&offer.kind);
    for file in &offer.files {
        check_path(&file.path)?;
    }
    let peer = app.node.peer(&id)?;
    let asking = app.asking.clone().lock_owned().await;
    let (asked, question) = (peer.clone(), offer.clone());
    let accepted = app
        .node
        .blocking(move |inner| {
            let _asking = asking;
            inner.handler.accept(&asked, &question)
        })
        .await?;
    if !accepted {
        let declined: Result<()> = Err(Error::Declined);
        app.node.record(
            Direction::Received,
            &id,
            &offer.name,
            offer.size(),
            &declined,
        );
        return Err(Error::Declined);
    }
    let mut offsets = Vec::with_capacity(offer.files.len());
    for file in &offer.files {
        offsets.push(app.node.0.staging.offset(&id, file).await);
    }
    let transfer = random_hex()?;
    log::info!(
        "accepted {:?} from {id}, already have {} bytes",
        offer.name,
        offsets.iter().sum::<u64>()
    );
    locked(&app.offers).insert(transfer.clone(), Arc::new(Incoming { peer, offer }));
    Ok(Json(Accepted {
        id: transfer,
        offsets,
    }))
}

fn incoming(app: &App, transfer: &str, peer: &str) -> Result<Arc<Incoming>> {
    locked(&app.offers)
        .get(transfer)
        .filter(|i| i.peer.id == peer)
        .cloned()
        .ok_or_else(|| Error::NotFound(transfer.to_owned()))
}

async fn upload(
    State(app): Shared,
    Extension(PeerId(id)): Extension<PeerId>,
    Path((transfer, index)): Path<(String, usize)>,
    Query(Offset { offset }): Query<Offset>,
    body: Body,
) -> Result<()> {
    let incoming = incoming(&app, &transfer, &id)?;
    let file = incoming
        .offer
        .files
        .get(index)
        .ok_or_else(|| Error::NotFound(transfer.clone()))?;
    let written = app
        .node
        .0
        .staging
        .write(&id, file, offset, body.into_data_stream())
        .await;
    if written.is_err() {
        locked(&app.offers).remove(&transfer);
        let offer = &incoming.offer;
        app.node.record(
            Direction::Received,
            &id,
            &offer.name,
            offer.size(),
            &written,
        );
    }
    written
}

async fn finish(
    State(app): Shared,
    Extension(PeerId(id)): Extension<PeerId>,
    Path(transfer): Path<String>,
) -> Result<()> {
    let incoming = incoming(&app, &transfer, &id)?;
    locked(&app.offers).remove(&transfer);
    let offer = incoming.offer.clone();
    let complete = offer.files.iter().all(|f| {
        std::fs::metadata(app.node.0.staging.path(&id, f)).is_ok_and(|m| m.len() == f.size)
    });
    let result = if complete {
        app.node.deliver(incoming.peer.clone(), offer.clone()).await
    } else {
        Err(Error::Interrupted("files are missing".into()))
    };
    app.node
        .record(Direction::Received, &id, &offer.name, offer.size(), &result);
    result
}

fn router(app: Arc<App>) -> Router {
    let pairing = Router::new()
        .route("/v1/pair/start", post(pair_start))
        .route("/v1/pair/reveal", post(pair_reveal))
        .route("/v1/pair/confirm", post(pair_confirm));
    Router::new()
        .route("/v1/items", get(list_items))
        .route("/v1/items/{name}", get(item_manifest))
        .route("/v1/items/{name}/done", post(item_done))
        .route("/v1/items/{name}/files/{index}", get(item_file))
        .route("/v1/offers", post(offer))
        .route("/v1/offers/{id}/done", post(finish))
        .route("/v1/offers/{id}/files/{index}", put(upload))
        .layer(DefaultBodyLimit::disable())
        .route_layer(from_fn_with_state(app.clone(), paired_only))
        .merge(pairing)
        .with_state(app)
}

impl Node {
    pub async fn listen(&self, addr: SocketAddr) -> Result<Listening> {
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let acceptor = TlsAcceptor::from(tls::server(&self.0.identity)?);
        let routes = router(Arc::new(App {
            node: self.clone(),
            asking: Arc::default(),
            offers: Mutex::default(),
        }));
        log::info!("listening on {addr}");
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (socket, from) = match listener.accept().await {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        log::warn!("accept failed: {e}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                while connections.try_join_next().is_some() {}
                let (acceptor, routes) = (acceptor.clone(), routes.clone());
                connections.spawn(async move {
                    let handshake =
                        tokio::time::timeout(HANDSHAKE_LIMIT, acceptor.accept(socket)).await;
                    let stream = match handshake {
                        Ok(Ok(stream)) => stream,
                        Ok(Err(e)) => return log::warn!("handshake with {from} failed: {e}"),
                        Err(_) => return log::warn!("handshake with {from} timed out"),
                    };
                    let Some(cert) = stream
                        .get_ref()
                        .1
                        .peer_certificates()
                        .and_then(|c| c.first())
                    else {
                        return log::warn!("{from} sent no certificate");
                    };
                    let service = TowerToHyperService::new(
                        routes
                            .layer(Extension(PeerId(fingerprint(cert))))
                            .layer(Extension(Session::default())),
                    );
                    let served = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                    if let Err(e) = served {
                        log::debug!("connection from {from} ended: {e}");
                    }
                });
            }
        });
        Ok(Listening { addr, task })
    }
}
