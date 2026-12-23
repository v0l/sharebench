mod output;
mod settings;

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use flexi_logger::{Cleanup, Criterion, Duplicate, FileSpec, Logger, LoggerHandle, Naming};
use serde_json::json;
use sharebench::discovery::{self, Found};
use sharebench::{Arrival, Error, Handler, Item, Node, Offer, Peer, save_into};

use crate::output::Output;
use crate::settings::Settings;

#[derive(Parser)]
#[command(
    version,
    about = "Share files and configs between your own machines",
    after_help = "Exit codes: 0 done, 1 error, 2 usage, 3 peer or item not found, 4 not paired, \
                  5 declined, 6 failed verification, 7 interrupted (run again to resume), \
                  8 cannot connect"
)]
struct Cli {
    #[arg(long, global = true, env = "SHAREBENCH_DIR")]
    data_dir: Option<PathBuf>,
    #[arg(long, global = true, env = "SHAREBENCH_CONFIG")]
    config: Option<PathBuf>,
    #[arg(long, global = true)]
    json: bool,
    #[arg(long, global = true, env = "SHAREBENCH_LOG")]
    log: Option<String>,
    #[arg(long, global = true, default_value_t = 3)]
    wait: u64,
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// List paired machines and the ones visible on the network
    Peers,
    /// Pair with a machine that is running `receive` or `offer`
    Pair { peer: String },
    /// Forget a paired machine
    Unpair { peer: String },
    /// Offer files or folders for paired machines to fetch
    Offer {
        #[arg(required = true)]
        paths: Vec<PathBuf>,
        #[arg(long, default_value = "file")]
        kind: String,
    },
    /// Wait for pairing requests and incoming files
    Receive {
        #[arg(long)]
        into: Option<PathBuf>,
        /// Accept every offer from a paired machine without asking
        #[arg(long)]
        yes: bool,
    },
    /// Send files or folders to a paired machine
    Send {
        peer: String,
        #[arg(required = true)]
        paths: Vec<PathBuf>,
        #[arg(long, default_value = "file")]
        kind: String,
    },
    /// List what a paired machine offers
    Items { peer: String },
    /// Fetch an offered item from a paired machine
    Fetch {
        peer: String,
        item: String,
        #[arg(long)]
        into: Option<PathBuf>,
    },
    /// Show what was sent and received
    History,
    /// Show the effective settings
    Config,
}

struct Terminal {
    output: Output,
    inbox: PathBuf,
    yes: bool,
}

impl Handler for Terminal {
    fn confirm_pair(&self, peer: &Peer, code: &str) -> bool {
        self.output.ask(
            "confirm_pair",
            json!({"peer": peer, "code": code}),
            format!(
                "Pair with {:?}? Say yes only if it shows the code {code}",
                peer.name
            ),
        )
    }

    fn accept(&self, peer: &Peer, offer: &Offer) -> bool {
        let value = json!({
            "peer": peer,
            "name": offer.name,
            "kind": offer.kind,
            "bytes": offer.size(),
            "files": offer.files.len(),
        });
        let question = format!(
            "Accept {:?} ({} files, {} bytes) from {:?}?",
            offer.name,
            offer.files.len(),
            offer.size(),
            peer.name
        );
        if self.yes {
            self.output
                .emit("accepted", value, format!("{question} yes"));
            return true;
        }
        self.output.ask("confirm_offer", value, question)
    }

    fn receive(&self, arrival: Arrival) -> io::Result<()> {
        let saved = save_into(&self.inbox, &arrival)?;
        self.output.emit(
            "received",
            json!({"peer": arrival.peer, "name": arrival.offer.name, "files": saved}),
            format!(
                "Received {:?} into {}",
                arrival.offer.name,
                self.inbox.display()
            ),
        );
        Ok(())
    }
}

struct Target {
    addrs: Vec<SocketAddr>,
    id: Option<String>,
}

fn matches(wanted: &str, id: &str, name: &str) -> bool {
    name == wanted || (wanted.len() >= 6 && id.starts_with(wanted))
}

fn only<T>(mut found: Vec<T>, wanted: &str) -> sharebench::Result<Option<T>> {
    if found.len() > 1 {
        return Err(Error::NotFound(format!(
            "{wanted:?} matches several machines, use a longer id"
        )));
    }
    Ok(found.pop())
}

async fn browse(wait: u64, id: Option<String>) -> sharebench::Result<Vec<Found>> {
    let found = tokio::task::spawn_blocking(move || {
        discovery::browse(Duration::from_secs(wait), |list| {
            id.as_ref()
                .is_some_and(|id| list.iter().any(|f| &f.id == id))
        })
    })
    .await
    .map_err(io::Error::other)??;
    Ok(found)
}

async fn resolve(node: &Node, wanted: &str, mdns: bool, wait: u64) -> sharebench::Result<Target> {
    if let Ok(addr) = wanted.parse::<SocketAddr>() {
        return Ok(Target {
            addrs: vec![addr],
            id: None,
        });
    }
    let paired = node
        .peers()?
        .into_iter()
        .filter(|p| matches(wanted, &p.id, &p.name))
        .collect();
    let paired = only(paired, wanted)?;
    let missing = || Error::NotFound(format!("{wanted:?} is not visible on the network"));
    if !mdns {
        return Err(missing());
    }
    let visible = browse(wait, paired.as_ref().map(|p| p.id.clone()))
        .await?
        .into_iter()
        .filter(|f| match &paired {
            Some(peer) => f.id == peer.id,
            None => matches(wanted, &f.id, &f.name),
        })
        .collect();
    let found = only(visible, wanted)?.ok_or_else(missing)?;
    Ok(Target {
        addrs: found.addrs,
        id: Some(found.id),
    })
}

fn items(paths: &[PathBuf], kind: &str) -> io::Result<Vec<Item>> {
    paths
        .iter()
        .map(|p| {
            Item::from_path(p, kind).map_err(|e| io::Error::other(format!("{}: {e}", p.display())))
        })
        .collect()
}

async fn serve(node: &Node, settings: &Settings, output: Output) -> sharebench::Result<()> {
    let listening = node.listen(settings.listen).await?;
    let addr = listening.addr;
    let advert = settings
        .mdns
        .then(|| discovery::advertise(node, addr.port()))
        .transpose()?;
    output.emit(
        "listening",
        json!({"addr": addr, "id": node.id(), "name": node.name()}),
        format!("{:?} listening on {addr}, Ctrl+C to stop", node.name()),
    );
    tokio::select! {
        signal = tokio::signal::ctrl_c() => signal?,
        () = listening.wait() => return Err(Error::Io(io::Error::other("listener stopped"))),
    }
    drop(advert);
    Ok(())
}

async fn run(
    cli: Cli,
    settings: Settings,
    data_dir: &Path,
    output: Output,
) -> sharebench::Result<()> {
    let (inbox, yes) = match &cli.command {
        Action::Receive { into, yes } => (into.clone(), *yes),
        Action::Fetch { into, .. } => (into.clone(), false),
        _ => (None, false),
    };
    let handler = Arc::new(Terminal {
        output,
        inbox: inbox.unwrap_or_else(|| settings.inbox.clone()),
        yes,
    });
    let node = Node::open(data_dir, &settings.name, handler)?;
    let find = async |peer: &str| resolve(&node, peer, settings.mdns, cli.wait).await;
    match cli.command {
        Action::Peers => {
            let paired = node.peers()?;
            let visible = match settings.mdns {
                true => browse(cli.wait, None).await?,
                false => Vec::new(),
            };
            for found in visible.iter().filter(|f| f.id != node.id()) {
                let known = paired.iter().any(|p| p.id == found.id);
                output.emit(
                    "peer",
                    json!({"id": found.id, "name": found.name, "addrs": found.addrs,
                           "paired": known, "visible": true}),
                    format!(
                        "{}  {}  {}{}",
                        &found.id[..12],
                        found.name,
                        found.addrs[0],
                        if known { "  paired" } else { "" }
                    ),
                );
            }
            for peer in paired {
                if visible.iter().all(|f| f.id != peer.id) {
                    output.emit(
                        "peer",
                        json!({"id": peer.id, "name": peer.name, "addrs": [],
                               "paired": true, "visible": false}),
                        format!(
                            "{}  {}  paired, not visible",
                            peer.id.get(..12).unwrap_or(&peer.id),
                            peer.name
                        ),
                    );
                }
            }
        }
        Action::Pair { peer } => {
            let target = find(&peer).await?;
            let paired = node.pair(&target.addrs).await?;
            output.emit(
                "paired",
                json!({"peer": paired}),
                format!("Paired with {:?}", paired.name),
            );
        }
        Action::Unpair { peer } => {
            let found = node
                .peers()?
                .into_iter()
                .filter(|p| matches(&peer, &p.id, &p.name))
                .collect();
            let found = only(found, &peer)?.ok_or(Error::NotFound(peer))?;
            node.unpair(&found.id)?;
            output.emit(
                "unpaired",
                json!({"peer": found}),
                format!("Forgot {:?}", found.name),
            );
        }
        Action::Offer { paths, kind } => {
            for item in items(&paths, &kind)? {
                output.emit(
                    "offering",
                    json!({"name": item.name, "bytes": item.size()}),
                    format!("Offering {:?} ({} bytes)", item.name, item.size()),
                );
                node.offer(item);
            }
            serve(&node, &settings, output).await?;
        }
        Action::Receive { .. } => serve(&node, &settings, output).await?,
        Action::Send { peer, paths, kind } => {
            let items = items(&paths, &kind)?;
            let target = find(&peer).await?;
            for item in items {
                let started = Instant::now();
                let report = node
                    .send(&target.addrs, target.id.as_deref(), &item)
                    .await?;
                log::info!("send took {:?}", started.elapsed());
                output.emit(
                    "sent",
                    json!(report),
                    format!(
                        "Sent {:?}: {} bytes, {} already there",
                        report.name, report.bytes, report.resumed
                    ),
                );
            }
        }
        Action::Items { peer } => {
            let target = find(&peer).await?;
            for item in node
                .items_of(&target.addrs, target.id.as_deref())
                .await?
            {
                output.emit(
                    "item",
                    json!(item),
                    format!("{}  {}  {} bytes", item.name, item.kind, item.size),
                );
            }
        }
        Action::Fetch { peer, item, .. } => {
            let target = find(&peer).await?;
            let started = Instant::now();
            let report = node
                .fetch(&target.addrs, target.id.as_deref(), &item)
                .await?;
            log::info!("fetch took {:?}", started.elapsed());
            output.emit(
                "fetched",
                json!(report),
                format!(
                    "Fetched {:?}: {} bytes, {} already here",
                    report.name, report.bytes, report.resumed
                ),
            );
        }
        Action::History => {
            for entry in node.history()? {
                output.emit(
                    "history",
                    json!(entry),
                    format!(
                        "{}  {:?}  {}  {} bytes  {}",
                        entry.time, entry.direction, entry.name, entry.bytes, entry.outcome
                    ),
                );
            }
        }
        Action::Config => output.emit(
            "config",
            json!({"data_dir": data_dir, "id": node.id(), "settings": settings}),
            format!(
                "data_dir = {data_dir:?}\nname = {:?}\ninbox = {:?}\nlisten = \"{}\"\nmdns = {}\nlog = {:?}",
                settings.name, settings.inbox, settings.listen, settings.mdns, settings.log
            ),
        ),
    }
    Ok(())
}

fn start_log(
    data_dir: &Path,
    level: &str,
    adjustable: bool,
) -> Result<LoggerHandle, flexi_logger::FlexiLoggerError> {
    let console = match level.parse::<log::LevelFilter>() {
        Ok(log::LevelFilter::Debug | log::LevelFilter::Trace) => Duplicate::All,
        _ => Duplicate::Warn,
    };
    let logger = Logger::try_with_str(level)?
        .log_to_file(FileSpec::default().directory(data_dir.join("logs")))
        .rotate(
            Criterion::Size(5_000_000),
            Naming::Numbers,
            Cleanup::KeepLogFiles(5),
        )
        .append()
        .format_for_files(flexi_logger::detailed_format)
        .duplicate_to_stderr(console);
    let handle = if adjustable {
        let spec = data_dir.join("logspec.toml");
        let _ = std::fs::remove_file(&spec);
        logger.start_with_specfile(spec)?
    } else {
        logger.start()?
    };
    log_panics::init();
    Ok(handle)
}

fn code(error: &Error) -> u8 {
    match error {
        Error::NotFound(_) => 3,
        Error::NotPaired => 4,
        Error::Declined => 5,
        Error::Corrupt => 6,
        Error::Interrupted(_) => 7,
        Error::Connect(_) => 8,
        Error::Peer(_) | Error::BadPath(_) | Error::Io(_) => 1,
    }
}

fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text = format!("{text}: {cause}");
        source = cause.source();
    }
    text
}

fn fail(output: Output, code: u8, message: String) -> ExitCode {
    log::error!("{message}");
    if output.json {
        output.emit(
            "error",
            json!({"code": code, "message": message}),
            String::new(),
        );
    }
    ExitCode::from(code)
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let output = Output { json: cli.json };
    let Some(data_dir) = cli
        .data_dir
        .clone()
        .or_else(|| dirs::data_dir().map(|d| d.join("sharebench")))
    else {
        eprintln!("no data directory, pass --data-dir");
        return ExitCode::FAILURE;
    };
    let path = cli
        .config
        .clone()
        .unwrap_or_else(|| data_dir.join("config.toml"));
    let mut settings = match Settings::load(&path, cli.config.is_some()) {
        Ok(settings) => settings,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    if let Some(level) = &cli.log {
        settings.log = level.clone();
    }
    let long_running = matches!(cli.command, Action::Offer { .. } | Action::Receive { .. });
    let _logger = match start_log(&data_dir, &settings.log, long_running) {
        Ok(logger) => logger,
        Err(e) => {
            eprintln!("cannot start logging: {}", chain(&e));
            return ExitCode::FAILURE;
        }
    };
    log::info!(
        "sharebench {} {} on {} {}, data {data_dir:?}, config {path:?}, {settings:?}",
        env!("CARGO_PKG_VERSION"),
        env!("SHAREBENCH_REVISION"),
        std::env::consts::OS,
        std::env::consts::ARCH,
    );
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => return fail(output, 1, chain(&e)),
    };
    let result = runtime.block_on(run(cli, settings, &data_dir, output));
    runtime.shutdown_background();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => fail(output, code(&e), chain(&e)),
    }
}
