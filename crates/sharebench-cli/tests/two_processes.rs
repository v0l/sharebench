use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Output, Stdio};

use serde_json::Value;

struct Machine {
    dir: tempfile::TempDir,
}

impl Machine {
    fn new(name: &str) -> Machine {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::write(
            data.join("config.toml"),
            format!("name = \"{name}\"\nmdns = false\nlisten = \"127.0.0.1:0\"\n"),
        )
        .unwrap();
        Machine { dir }
    }

    fn data(&self) -> PathBuf {
        self.dir.path().join("data")
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_sharebench"));
        command
            .env_remove("SHAREBENCH_LOG")
            .env_remove("SHAREBENCH_CONFIG")
            .arg("--data-dir")
            .arg(self.data())
            .arg("--json")
            .args(args);
        command
    }

    fn run(&self, args: &[&str], input: &str) -> Output {
        let mut child = self
            .command(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        child.wait_with_output().unwrap()
    }

    fn start(&self, args: &[&str]) -> Server {
        let mut child = self
            .command(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let mut server = Server {
            child,
            stdin,
            stdout,
            addr: String::new(),
        };
        server.addr = server.until("listening")["addr"].as_str().unwrap().into();
        server
    }
}

struct Server {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    addr: String,
}

impl Server {
    fn until(&mut self, event: &str) -> Value {
        loop {
            let mut line = String::new();
            assert!(
                self.stdout.read_line(&mut line).unwrap() > 0,
                "no {event} event"
            );
            let value: Value = serde_json::from_str(&line).unwrap();
            if value["event"] == event {
                return value;
            }
        }
    }

    fn say(&mut self, answer: &str) {
        writeln!(self.stdin, "{answer}").unwrap();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn events(output: &Output) -> Vec<Value> {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn pair(client: &Machine, server: &mut Server) -> (Value, Output) {
    let addr = server.addr.clone();
    std::thread::scope(|scope| {
        let paired = scope.spawn(|| client.run(&["pair", &addr], "y\n"));
        let asked = server.until("confirm_pair");
        server.say("y");
        (asked, paired.join().unwrap())
    })
}

fn logs(dir: &Path) -> String {
    std::fs::read_dir(dir.join("logs"))
        .unwrap()
        .map(|f| std::fs::read_to_string(f.unwrap().path()).unwrap())
        .collect()
}

#[test]
fn pair_send_fetch_and_history() {
    let (a, b) = (Machine::new("alpha"), Machine::new("beta"));
    let secret = "canary-7f3a91-contents";
    let file = a.dir.path().join("app.conf");
    std::fs::write(&file, secret).unwrap();
    let file = file.to_str().unwrap();
    let inbox = b.dir.path().join("inbox");
    let mut receiver = b.start(&["receive", "--into", inbox.to_str().unwrap()]);
    let addr = receiver.addr.clone();

    let refused = a.run(&["send", &addr, file], "");
    assert_eq!(refused.status.code(), Some(4), "{refused:?}");

    let (asked, paired) = pair(&a, &mut receiver);
    assert!(paired.status.success(), "{paired:?}");
    assert_eq!(events(&paired)[0]["code"], asked["code"]);

    let declined = std::thread::scope(|scope| {
        let sent = scope.spawn(|| a.run(&["send", &addr, file], ""));
        receiver.until("confirm_offer");
        receiver.say("n");
        sent.join().unwrap()
    });
    assert_eq!(declined.status.code(), Some(5), "{declined:?}");
    assert!(!inbox.exists());

    let sent = std::thread::scope(|scope| {
        let sent = scope.spawn(|| a.run(&["send", &addr, file], ""));
        receiver.until("confirm_offer");
        receiver.say("y");
        sent.join().unwrap()
    });
    assert!(sent.status.success(), "{sent:?}");
    assert_eq!(
        std::fs::read_to_string(inbox.join("app.conf")).unwrap(),
        secret
    );
    drop(receiver);

    let offering = b.start(&["offer", file]);
    let listed = a.run(&["items", &offering.addr], "");
    assert_eq!(events(&listed)[0]["name"], "app.conf");
    let into = a.dir.path().join("got");
    let fetched = a.run(
        &[
            "fetch",
            &offering.addr,
            "app.conf",
            "--into",
            into.to_str().unwrap(),
        ],
        "",
    );
    assert!(fetched.status.success(), "{fetched:?}");
    assert_eq!(
        std::fs::read_to_string(into.join("app.conf")).unwrap(),
        secret
    );
    let missing = a.run(&["fetch", &offering.addr, "nothing"], "");
    assert_eq!(missing.status.code(), Some(3), "{missing:?}");

    let history = events(&a.run(&["history"], ""));
    assert_eq!(history.len(), 3);
    assert_eq!(history[2]["direction"], "received");

    let log = logs(&a.data()) + &logs(&b.data());
    assert!(log.contains("paired with"));
    assert!(!log.contains(secret));
    assert!(!log.contains("PRIVATE KEY"));
    assert!(!log.contains(asked["code"].as_str().unwrap()));
}

#[test]
fn unknown_settings_and_arguments_are_refused() {
    let a = Machine::new("alpha");
    assert_eq!(a.run(&["nonsense"], "").status.code(), Some(2));
    std::fs::write(a.data().join("config.toml"), "colour = 1\n").unwrap();
    let refused = a.run(&["config"], "");
    assert_eq!(refused.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("colour"));
}
