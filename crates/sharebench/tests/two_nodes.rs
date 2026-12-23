use std::io::{self, Read};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use sharebench::{Arrival, Error, Handler, Item, Listening, Node, Offer, Peer, Source, save_into};
use tempfile::TempDir;

struct Test {
    inbox: PathBuf,
    pair: AtomicBool,
    yes: AtomicBool,
    codes: Mutex<Vec<String>>,
    asked: AtomicUsize,
}

impl Handler for Test {
    fn confirm_pair(&self, _: &Peer, code: &str) -> bool {
        self.codes.lock().unwrap().push(code.to_owned());
        self.pair.load(Ordering::SeqCst)
    }

    fn accept(&self, _: &Peer, _: &Offer) -> bool {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.yes.load(Ordering::SeqCst)
    }

    fn receive(&self, arrival: Arrival) -> io::Result<()> {
        save_into(&self.inbox, &arrival).map(drop)
    }
}

struct Machine {
    dir: TempDir,
    handler: Arc<Test>,
    node: Node,
}

impl Machine {
    fn new(name: &str) -> Machine {
        let dir = tempfile::tempdir().unwrap();
        let handler = Arc::new(Test {
            inbox: dir.path().join("inbox"),
            pair: true.into(),
            yes: true.into(),
            codes: Mutex::default(),
            asked: 0.into(),
        });
        let node = Node::open(&dir.path().join("data"), name, handler.clone()).unwrap();
        Machine { dir, handler, node }
    }

    async fn listen(&self) -> (Listening, [SocketAddr; 1]) {
        let listening = self
            .node
            .listen("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addrs = [listening.addr];
        (listening, addrs)
    }

    fn received(&self, path: &str) -> io::Result<Vec<u8>> {
        std::fs::read(self.handler.inbox.join(path))
    }
}

struct Flaky {
    data: Arc<Vec<u8>>,
    cut_at: usize,
    cuts: AtomicUsize,
    corrupt: bool,
    opens: Mutex<Vec<u64>>,
}

impl Flaky {
    fn new(cuts: usize, corrupt: bool) -> Arc<Flaky> {
        Arc::new(Flaky {
            data: Arc::new((0..3_000_000u32).map(|i| (i % 251) as u8).collect()),
            cut_at: 1_000_000,
            cuts: cuts.into(),
            corrupt,
            opens: Mutex::default(),
        })
    }

    fn item(self: &Arc<Self>) -> Item {
        Item::new("capture.bin", "capture", Shared(self.clone()))
    }
}

struct Shared(Arc<Flaky>);

struct Cut;

impl Read for Cut {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        std::thread::sleep(Duration::from_millis(200));
        Err(io::Error::other("cut"))
    }
}

impl Source for Shared {
    fn size(&self) -> u64 {
        self.0.data.len() as u64
    }

    fn open(&self, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        let flaky = &self.0;
        let mut opens = flaky.opens.lock().unwrap();
        opens.push(offset);
        let mut data = flaky.data[offset as usize..].to_vec();
        let hashing = opens.len() == 1;
        if hashing {
            return Ok(Box::new(io::Cursor::new(data)));
        }
        if flaky.corrupt {
            data[0] ^= 1;
        }
        let left = flaky.cuts.load(Ordering::SeqCst);
        if left > 0 {
            flaky.cuts.store(left - 1, Ordering::SeqCst);
            data.truncate(flaky.cut_at);
            return Ok(Box::new(io::Cursor::new(data).chain(Cut)));
        }
        Ok(Box::new(io::Cursor::new(data)))
    }
}

async fn paired() -> (Machine, Machine) {
    let (a, b) = (Machine::new("alpha"), Machine::new("beta"));
    let (_listening, addrs) = b.listen().await;
    a.node.pair(&addrs).await.unwrap();
    (a, b)
}

fn folder(root: &Path) -> PathBuf {
    let folder = root.join("logs");
    std::fs::create_dir_all(folder.join("old")).unwrap();
    std::fs::write(folder.join("a.log"), "first").unwrap();
    std::fs::write(folder.join("old/b.log"), "second").unwrap();
    std::fs::write(folder.join("empty"), "").unwrap();
    folder
}

#[tokio::test(flavor = "multi_thread")]
async fn pairing_shows_both_sides_the_same_code_and_remembers_them() {
    let (a, b) = paired().await;
    assert_eq!(
        *a.handler.codes.lock().unwrap(),
        *b.handler.codes.lock().unwrap()
    );
    assert_eq!(a.node.peers().unwrap()[0].id, b.node.id());
    assert_eq!(a.node.peers().unwrap()[0].name, "beta");
    assert_eq!(b.node.peers().unwrap()[0].id, a.node.id());
    let again = Node::open(&a.dir.path().join("data"), "alpha", a.handler.clone()).unwrap();
    assert_eq!(again.id(), a.node.id());
    assert_eq!(again.peers().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn either_side_saying_no_pairs_neither() {
    for refuser in [0, 1] {
        let (a, b) = (Machine::new("alpha"), Machine::new("beta"));
        [&a, &b][refuser]
            .handler
            .pair
            .store(false, Ordering::SeqCst);
        let (_listening, addrs) = b.listen().await;
        assert!(matches!(a.node.pair(&addrs).await, Err(Error::Declined)));
        assert!(a.node.peers().unwrap().is_empty());
        assert!(b.node.peers().unwrap().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn unpaired_peer_is_refused() {
    let (a, b) = (Machine::new("alpha"), Machine::new("beta"));
    b.node.offer(Item::bytes("secret", "config", *b"x"));
    let (_listening, addrs) = b.listen().await;
    let item = Item::bytes("c", "config", *b"hello");
    assert!(matches!(
        a.node.send(&addrs, None, &item).await,
        Err(Error::NotPaired)
    ));
    a.node.pair(&addrs).await.unwrap();
    b.node.unpair(a.node.id()).unwrap();
    assert!(matches!(
        a.node.send(&addrs, None, &item).await,
        Err(Error::NotPaired)
    ));
    assert!(matches!(
        a.node.items_of(&addrs, None).await,
        Err(Error::NotPaired)
    ));
    assert!(matches!(
        a.node.fetch(&addrs, None, "secret").await,
        Err(Error::NotPaired)
    ));
    assert_eq!(b.handler.asked.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_different_certificate_at_the_address_is_refused() {
    let (a, b) = paired().await;
    let (_listening, addrs) = b.listen().await;
    let item = Item::bytes("c", "config", *b"hello");
    let sent = a.node.send(&addrs, Some(a.node.id()), &item).await;
    assert!(matches!(sent, Err(Error::NotPaired)));
}

#[tokio::test(flavor = "multi_thread")]
async fn folder_arrives_only_after_a_yes() {
    let (a, b) = paired().await;
    let (_listening, addrs) = b.listen().await;
    let item = Item::from_path(&folder(a.dir.path()), "log").unwrap();

    b.handler.yes.store(false, Ordering::SeqCst);
    assert!(matches!(
        a.node.send(&addrs, None, &item).await,
        Err(Error::Declined)
    ));
    assert!(!b.handler.inbox.exists());
    assert!(!b.dir.path().join("data/partial").exists());

    b.handler.yes.store(true, Ordering::SeqCst);
    let report = a.node.send(&addrs, None, &item).await.unwrap();
    assert_eq!((report.bytes, report.resumed), (11, 0));
    assert_eq!(b.received("logs/a.log").unwrap(), b"first");
    assert_eq!(b.received("logs/old/b.log").unwrap(), b"second");
    assert_eq!(b.received("logs/empty").unwrap(), b"");

    a.node.send(&addrs, None, &item).await.unwrap();
    assert_eq!(b.received("logs (1)/a.log").unwrap(), b"first");

    let outcomes: Vec<String> = b
        .node
        .history()
        .unwrap()
        .into_iter()
        .map(|e| e.outcome)
        .collect();
    assert_eq!(outcomes, ["declined", "ok", "ok"]);
    assert_eq!(a.node.history().unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_send_resumes_where_it_stopped() {
    let (a, b) = paired().await;
    let (_listening, addrs) = b.listen().await;
    let flaky = Flaky::new(1, false);
    let item = flaky.item();
    assert!(a.node.send(&addrs, None, &item).await.is_err());
    assert!(!b.handler.inbox.exists());
    flaky.opens.lock().unwrap().clear();
    let report = a.node.send(&addrs, None, &item).await.unwrap();
    assert!(report.resumed > 0 && report.resumed <= 1_000_000);
    assert_eq!(flaky.opens.lock().unwrap().last(), Some(&report.resumed));
    assert_eq!(b.received("capture.bin").unwrap(), *flaky.data);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cut_fetch_resumes_where_it_stopped() {
    let (a, b) = paired().await;
    let flaky = Flaky::new(1, false);
    b.node.offer(flaky.item());
    let (_listening, addrs) = b.listen().await;
    assert_eq!(
        a.node.items_of(&addrs, None).await.unwrap()[0].size,
        3_000_000
    );
    assert!(matches!(
        a.node.fetch(&addrs, None, "capture.bin").await,
        Err(Error::Interrupted(_))
    ));
    flaky.opens.lock().unwrap().clear();
    let report = a.node.fetch(&addrs, None, "capture.bin").await.unwrap();
    assert!(report.resumed > 0 && report.resumed <= 1_000_000);
    assert_eq!(a.received("capture.bin").unwrap(), *flaky.data);
}

#[tokio::test(flavor = "multi_thread")]
async fn corrupted_data_is_refused_and_discarded() {
    let (a, b) = paired().await;
    let (_listening, addrs) = b.listen().await;
    let flaky = Flaky::new(0, true);
    assert!(matches!(
        a.node.send(&addrs, None, &flaky.item()).await,
        Err(Error::Corrupt)
    ));
    assert!(!b.handler.inbox.exists());
    let good = Flaky::new(0, false);
    let report = a.node.send(&addrs, None, &good.item()).await.unwrap();
    assert_eq!(report.resumed, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn names_that_climb_out_are_refused() {
    let (a, b) = paired().await;
    let (_listening, addrs) = b.listen().await;
    for name in ["../up", "/root", "a//b", "a/..", ""] {
        let item = Item::bytes(name, "config", *b"x");
        let sent = a.node.send(&addrs, None, &item).await;
        assert!(matches!(sent, Err(Error::Peer(_))), "{name:?}: {sent:?}");
    }
    assert!(!b.handler.inbox.exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn unpairing_removes_the_peers_partials() {
    let (a, b) = paired().await;
    let (_listening, addrs) = b.listen().await;
    let flaky = Flaky::new(1, false);
    assert!(a.node.send(&addrs, None, &flaky.item()).await.is_err());
    let partials = b.dir.path().join("data/partial");
    let peer_dir = partials.join(&a.node.id()[..16]);
    assert!(std::fs::read_dir(&peer_dir).unwrap().next().is_some());
    b.node.unpair(a.node.id()).unwrap();
    assert!(!peer_dir.exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn stale_partials_are_removed_on_open_and_fresh_ones_kept() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let peer = data.join("partial/abcdef0123456789");
    std::fs::create_dir_all(&peer).unwrap();
    let old = peer.join("old.part");
    let fresh = peer.join("fresh.part");
    std::fs::write(&old, b"old").unwrap();
    std::fs::write(&fresh, b"fresh").unwrap();
    let eight_days = SystemTime::now() - Duration::from_secs(8 * 24 * 60 * 60);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&old)
        .unwrap()
        .set_modified(eight_days)
        .unwrap();
    let handler = Arc::new(Test {
        inbox: dir.path().join("inbox"),
        pair: true.into(),
        yes: true.into(),
        codes: Mutex::default(),
        asked: 0.into(),
    });
    let _node = Node::open(&data, "beta", handler).unwrap();
    assert!(!old.exists());
    assert!(fresh.exists());
}
