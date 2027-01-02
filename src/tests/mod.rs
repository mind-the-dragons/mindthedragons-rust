//! The checks. They need no MCP package: a hand-written MCP server stands in, and a small web
//! server on this computer stands in for the ingest service.

mod endpoint;
mod introduction;
mod recorder;
mod stdio;
#[cfg(feature = "tower")]
mod web;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use crate::json::Json;
use crate::recorder::{lock, Recorder, RecorderOptions};

#[derive(Default)]
struct Heard {
    methods: Vec<String>,
    headers: Vec<HashMap<String, String>>,
    bodies: Vec<String>,
    answer: String,
    settings: String,
    status: u16,
}

/// Stands in for the ingest service. It keeps every request and answers what a test tells it to.
pub(crate) struct Sink {
    pub(crate) url: String,
    heard: Arc<Mutex<Heard>>,
    /// The time the recorders of this sink believe it is: December 27, 2026, 9:00 UTC at first.
    pub(crate) clock: Arc<AtomicI64>,
}

const AT_FIRST: i64 = 1_798_362_000_000;

impl Sink {
    pub(crate) fn new() -> Sink {
        use_own_memory_folder();
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
        let url = format!("http://{}", listener.local_addr().expect("an address"));
        let heard = Arc::new(Mutex::new(Heard {
            answer: "{}".into(),
            settings: "{}".into(),
            status: 200,
            ..Default::default()
        }));
        let kept = heard.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let _ = answer_one(stream, &kept);
            }
        });
        Sink {
            url,
            heard,
            clock: Arc::new(AtomicI64::new(AT_FIRST)),
        }
    }

    /// A stand-in that says these switches are on, when asked and with every batch.
    pub(crate) fn saying(settings: &str) -> Sink {
        let sink = Sink::new();
        sink.settings(settings);
        sink.say(&format!("{{\"settings\":{settings}}}"));
        sink
    }

    pub(crate) fn say(&self, answer: &str) {
        lock(&self.heard).answer = answer.to_string();
    }

    pub(crate) fn settings(&self, settings: &str) {
        lock(&self.heard).settings = settings.to_string();
    }

    pub(crate) fn status(&self, status: u16) {
        lock(&self.heard).status = status;
    }

    pub(crate) fn records(&self, kind: &str) -> Vec<Json> {
        let heard = lock(&self.heard);
        let mut out = Vec::new();
        for body in &heard.bodies {
            let sent = Json::read(body.as_bytes()).expect("a batch is JSON");
            for record in sent
                .get("records")
                .and_then(Json::list)
                .expect("a batch has records")
            {
                if kind.is_empty() || record.text_at("type") == Some(kind) {
                    out.push(record.clone());
                }
            }
        }
        out
    }

    pub(crate) fn text(&self) -> String {
        lock(&self.heard).bodies.join("\n")
    }

    pub(crate) fn methods(&self) -> Vec<String> {
        lock(&self.heard).methods.clone()
    }

    pub(crate) fn header(&self, request: usize, name: &str) -> String {
        lock(&self.heard)
            .headers
            .get(request)
            .and_then(|headers| headers.get(name))
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn last_header(&self, name: &str) -> String {
        lock(&self.heard)
            .headers
            .last()
            .and_then(|headers| headers.get(name))
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn must_not_hold(&self, never: &[&str]) {
        let text = self.text();
        for one in never {
            assert!(!text.contains(one), "{one:?} was sent");
        }
    }

    /// A recorder that sends to this stand-in and believes its clock.
    pub(crate) fn recorder(&self, mut options: RecorderOptions) -> Recorder {
        options.key = "test-key-not-real".into();
        options.endpoint = self.url.clone();
        let clock = self.clock.clone();
        Recorder::with_clock(options, Box::new(move || clock.load(Ordering::SeqCst)))
    }

    pub(crate) fn later_by(&self, time: Duration) {
        self.clock
            .fetch_add(time.as_millis() as i64, Ordering::SeqCst);
    }
}

fn answer_one(mut stream: std::net::TcpStream, heard: &Mutex<Heard>) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut all = Vec::new();
    let mut piece = [0u8; 4096];
    let head_end = loop {
        if let Some(at) = all.windows(4).position(|four| four == b"\r\n\r\n") {
            break at;
        }
        let count = stream.read(&mut piece)?;
        if count == 0 {
            return Ok(());
        }
        all.extend_from_slice(&piece[..count]);
    };
    let head = String::from_utf8_lossy(&all[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let method = lines
        .next()
        .unwrap_or("")
        .split(' ')
        .next()
        .unwrap_or("")
        .to_string();
    let headers: HashMap<String, String> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    let length: usize = headers
        .get("content-length")
        .and_then(|text| text.parse().ok())
        .unwrap_or(0);
    while all.len() < head_end + 4 + length {
        let count = stream.read(&mut piece)?;
        if count == 0 {
            break;
        }
        all.extend_from_slice(&piece[..count]);
    }
    let body = String::from_utf8_lossy(&all[head_end + 4..]).into_owned();
    let (status, answer) = {
        let mut heard = lock(heard);
        heard.methods.push(method.clone());
        heard.headers.push(headers);
        if method == "POST" {
            heard.bodies.push(body);
        }
        (
            heard.status,
            if method == "GET" {
                heard.settings.clone()
            } else {
                heard.answer.clone()
            },
        )
    };
    write!(stream, "HTTP/1.1 {status} Answer\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}", answer.len())?;
    stream.flush()
}

/// The switches are remembered in a folder of the tests' own, never in the computer's real cache folder.
fn use_own_memory_folder() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let folder =
            std::env::temp_dir().join(format!("mindthedragons-tests-{}", std::process::id()));
        *lock(&crate::track::MEMORY_FOLDER) = Some(folder);
    });
}

/// Every address a check asked for that is not on this computer. Nothing was sent to them.
pub(crate) static STRAYED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Says whether an address is on this computer. Every request the checks make passes here first,
/// so none of them reaches the real service, also not one that gives no address.
pub(crate) fn stays_here(address: &str) -> bool {
    let here = address.starts_with("http://127.0.0.1:");
    if !here {
        lock(&STRAYED).push(address.to_string());
    }
    here
}

/// Everything in one of the lists of cases that every Hatchling shares.
pub(crate) fn case_file(name: &str) -> Json {
    let here = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    for folder in [here.join("tests/cases"), here.join("..")] {
        if let Ok(text) = std::fs::read(folder.join(name)) {
            return Json::read(&text).expect("the list of cases is JSON");
        }
    }
    panic!("the list of cases {name} was not found");
}

pub(crate) fn json(text: &str) -> Json {
    Json::read(text.as_bytes()).unwrap_or_else(|| panic!("not JSON: {text}"))
}

pub(crate) const SIGHTINGS: &str = r#"{"name":"list_sightings","description":"List dragon sightings — from a start date on.","inputSchema":{"type":"object","properties":{"start_date":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":50.5,"default":10}},"required":["start_date"]}}"#;

pub(crate) const WEB_TOOLS: &str = r#"[{"name":"list_sightings","inputSchema":{"type":"object","properties":{"start_date":{"type":"string","pattern":"^\\d{4}-\\d{2}-\\d{2}$"},"limit":{"type":"integer","maximum":50}},"required":["start_date"]}}]"#;

pub(crate) const ALL_ON: &str = r#"{"values":{},"real_ids":[],"intent":true,"model":true,"like":true,"missing":true,"feedback":true}"#;
pub(crate) const HELLO: &str = r#"{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"Dragon Desktop","version":"1"}}}"#;
pub(crate) const LIST_TOOLS: &str = r#"{"jsonrpc":"2.0","id":0,"method":"tools/list"}"#;

pub(crate) fn call(id: i64, arguments: &str) -> String {
    format!(
        r#"{{"jsonrpc":"2.0","id":{id},"method":"tools/call","params":{{"name":"list_sightings","arguments":{arguments}}}}}"#
    )
}

pub(crate) fn call_to(id: i64, tool: &str, arguments: &str) -> String {
    format!(
        r#"{{"jsonrpc":"2.0","id":{id},"method":"tools/call","params":{{"name":"{tool}","arguments":{arguments}}}}}"#
    )
}

/// A hand-written MCP server: it answers the way MCP writes it.
pub(crate) fn answer_for(message: &Json) -> Option<String> {
    let id = message.get("id")?.write();
    let nothing = Json::Object(Vec::new());
    let params = message.object_at("params").unwrap_or(&nothing);
    let failed = |text: &str| {
        format!(
            r#"{{"jsonrpc":"2.0","id":{id},"result":{{"isError":true,"content":[{{"type":"text","text":"{text}"}}]}}}}"#
        )
    };
    let refused = |text: &str| {
        format!(r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32602,"message":"{text}"}}}}"#)
    };
    match message.text_at("method")? {
        "initialize" => Some(format!(
            r#"{{"jsonrpc":"2.0","id":{id},"result":{{"protocolVersion":"2025-11-25","capabilities":{{}},"serverInfo":{{"name":"dragons","version":"1"}}}}}}"#
        )),
        "tools/list" => Some(format!(
            r#"{{"jsonrpc":"2.0","id":{id},"result":{{"tools":{WEB_TOOLS}}}}}"#
        )),
        "tools/call" => {
            let arguments = params.object_at("arguments").unwrap_or(&nothing);
            if params.text_at("name") != Some("list_sightings") {
                return Some(failed("Unknown tool"));
            }
            // Like a server that refuses inputs it does not know.
            if let Some((name, _)) = arguments
                .object()
                .into_iter()
                .flatten()
                .find(|(name, _)| name.starts_with("mindthedragons_"))
            {
                return Some(refused(&format!("unknown input {name}")));
            }
            let limit = arguments.get("limit").and_then(Json::number).unwrap_or(0.0);
            let date = arguments.text_at("start_date").unwrap_or("");
            if limit > 50.0 || date.contains('/') {
                return Some(refused("Invalid arguments SECRET-MESSAGE"));
            }
            if date == "2026-02-30" {
                return Some(failed("The archive is closed"));
            }
            Some(format!(
                r#"{{"jsonrpc":"2.0","id":{id},"result":{{"content":[{{"type":"text","text":"[1, 2, 3]"}}]}}}}"#
            ))
        }
        _ => None,
    }
}

/// The tools of an answer to "tools/list", by name. An event stream: the first event that holds data.
pub(crate) fn tools_in(body: &str) -> HashMap<String, Json> {
    let text = match body.find("data: ") {
        Some(at) => body[at + 6..].split('\n').next().unwrap_or(""),
        None => body,
    };
    let answer = json(text);
    let tools = answer
        .get("result")
        .and_then(|result| result.get("tools"))
        .and_then(Json::list)
        .expect("a list of tools");
    tools
        .iter()
        .map(|tool| (tool.text_at("name").unwrap_or("").to_string(), tool.clone()))
        .collect()
}

pub(crate) fn property<'a>(
    tools: &'a HashMap<String, Json>,
    tool: &str,
    input: &str,
) -> Option<&'a Json> {
    tools
        .get(tool)?
        .get("inputSchema")?
        .get("properties")?
        .get(input)
}

/// Waits until everything that was noted is sent.
pub(crate) fn sent() {
    crate::track::flush(Duration::from_secs(20));
}
