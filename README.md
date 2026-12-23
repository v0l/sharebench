# sharebench

Share configs, sources, logs and files between your own machines on the local network.
A Rust library (`crates/sharebench`) and a command line tool (`sharebench`).

## Build and test

```
cargo build --release
cargo test
```

## Use

On the receiving machine:

```
sharebench receive
```

On the sending machine:

```
sharebench peers
sharebench pair <name>
sharebench send <name> app.conf captures/
```

Pairing shows a six digit code on both sides. Say yes only when they match. Every offer then
needs a yes on the receiver (`receive --yes` accepts everything from paired machines).

`sharebench offer <paths>` publishes files that paired machines list with `items` and get with
`fetch`. Run a cut transfer again and it carries on where it stopped. Partial transfers that are
unused for 7 days are removed when the node opens, and `unpair` removes them for that machine.
`history` shows what was
done, `unpair` forgets a machine. A peer is a name, the start of its id, or `ip:port`.
`--json` prints one JSON object per line; `--help` lists the exit codes.

## Settings

`config.toml` in the data directory (`--data-dir`, or `--config` for another file). All keys are
optional, unknown keys are an error, and `sharebench config` prints what is in effect.

| Key | Meaning |
|---|---|
| `name` | how this machine appears to others, default the host name |
| `inbox` | where received files go, default `Downloads/sharebench` |
| `listen` | address for `receive` and `offer`, default `0.0.0.0:0` (any free port) |
| `mdns` | announce and search on the network, default `true` |
| `log` | log level, default `info`; also `--log` or `SHAREBENCH_LOG` |

Logs are in `logs/` in the data directory. While `receive` or `offer` runs, edit `logspec.toml`
there to change the level. A firewall must allow mDNS (UDP 5353) and the listen port.

## Library

```rust
let node = sharebench::Node::open(data_dir, "workshop", handler)?;
node.offer(sharebench::Item::from_path(path, "log")?);
let listening = node.listen("0.0.0.0:0".parse()?).await?;
let advert = sharebench::discovery::advertise(&node, listening.addr.port())?;
```

`handler` implements `sharebench::Handler`: confirm a pairing code, accept an offer, take what
arrived (`sharebench::save_into` writes it to a folder).

## How it works

Each machine has its own self signed certificate. TLS 1.3 (rustls) runs both ways over HTTP, and a
paired peer is one whose certificate fingerprint was remembered. The pairing code is derived with
BLAKE3 from both fingerprints and two nonces, one committed before the other is shown. Every file
is checked against its BLAKE3 hash before it is handed over.

## Crates used

| Crate | Why |
|---|---|
| mdns-sd | mDNS on Linux, macOS and Windows with no system daemon or async runtime |
| rustls, tokio-rustls, aws-lc-rs | maintained TLS with no OpenSSL to install |
| rcgen | makes the certificate, from the rustls project |
| hyper, axum | plain HTTP with streaming bodies; hyper on the client so both ends use our TLS setup |
| blake3 | fast enough to hash large captures |
| flexi_logger, log, log-panics | rotating log files and a level that can change while running |
| clap, toml, serde, dirs | arguments, settings and data directories |
| sanitize-filename | safe names for received files on every system |
