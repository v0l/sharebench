use std::io::{self, BufRead, Write};

use serde_json::Value;

#[derive(Clone, Copy)]
pub struct Output {
    pub json: bool,
}

fn line(text: &str) {
    let mut out = io::stdout().lock();
    if let Err(e) = writeln!(out, "{text}").and_then(|()| out.flush()) {
        log::debug!("cannot write output: {e}");
    }
}

impl Output {
    pub fn emit(self, event: &str, mut value: Value, text: String) {
        if self.json {
            value["event"] = event.into();
            line(&value.to_string());
        } else {
            line(&text);
        }
    }

    pub fn ask(self, event: &str, value: Value, question: String) -> bool {
        self.emit(event, value, format!("{question} [y/N]"));
        let mut answer = String::new();
        if let Err(e) = io::stdin().lock().read_line(&mut answer) {
            log::error!("cannot read the answer: {e}");
            return false;
        }
        matches!(answer.trim().to_lowercase().as_str(), "y" | "yes")
    }
}
