//! The recorder.
//!
//! It keeps the facts of finished tool calls in a list in memory and sends them afterwards, on a
//! thread of its own. Rules this file must keep:
//!   - It never slows or breaks a tool call. `record` only adds to a list in memory. Sending
//!     happens on another thread and gives up after a short time. Neither one ever panics.
//!   - By default it sends no value an agent sent, and it never sends what a tool sent back.
//!     There is one exception, and it is off until the customer turns it on in the Mind the
//!     Dragons app, for one tool and one input: the value of that input is then sent, either on
//!     every call or only when a call was rejected because of it. The ingest service says what is
//!     turned on in its answer to each batch. Such a value goes through `safe_value` first, which
//!     leaves out secrets. With `never_send_values` the customer's own code rules it out,
//!     whatever the app says.
//!   - The name of an input is sent only when that name is in the tool's own definition.
//!   - An ID the customer's code gives for a call (its user, its account, or an ID of the
//!     customer's own naming) is scrambled here, with a secret that is on this server, before it
//!     is sent. The ID itself is sent only for an ID the customer turned on in the Mind the
//!     Dragons app, only when it is a plain ID, and never when it is an email address.
//!     `never_send_real_ids` rules it out.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, SyncSender, TrySendError};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use regex::Regex;

use crate::filters::{
    id_name, plain_id, private_name, public_address, safe_model, safe_reason, safe_value,
    says_when_created, MAX_LOOKED_AT,
};
use crate::json::{cut_bytes, cut_chars, number_text, stable, utf16_length, Json};
use crate::memory::Remembered;
use crate::sha::{hex, hmac_sha256, sha256};

/// Which Hatchling this is. It is sent with every request to the ingest service, in the header
/// "X-MTD-SDK", so that Mind the Dragons can see which servers run an old version. It says
/// nothing about the customer's server.
const SDK_NAME: &str = "hatchling-rust";

/// The version of this Hatchling.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// How a call ended.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Outcome {
    /// The tool did what was asked.
    Success,
    /// A long job that is not finished yet.
    Pending,
    /// The tool asks the user for something before it can go on.
    InputRequired,
    /// The call was rejected because of what the agent sent.
    InvalidArguments,
    /// The call did not work.
    Error,
    /// The call took too long.
    Timeout,
    /// The call was cancelled.
    Cancelled,
    /// How the call ended is not known.
    #[default]
    Unknown,
}

impl Outcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Outcome::Success => "success",
            Outcome::Pending => "pending",
            Outcome::InputRequired => "input_required",
            Outcome::InvalidArguments => "invalid_arguments",
            Outcome::Error => "error",
            Outcome::Timeout => "timeout",
            Outcome::Cancelled => "cancelled",
            Outcome::Unknown => "unknown",
        }
    }
}

const FAILURE_KINDS: &[&str] = &[
    "validation",
    "permission",
    "timeout",
    "rate_limited",
    "upstream_4xx",
    "upstream_5xx",
    "cancelled",
    "internal",
];

/// Why an input was not valid. A fixed list. Anything else is sent as "other".
const INVALID_REASONS: &[&str] = &[
    "missing",
    "wrong_type",
    "not_allowed_value",
    "wrong_format",
    "out_of_range",
    "other",
];

/// The fields of a call's "_meta" in which AI apps send the ID of the chat a call belongs to.
pub(crate) const CHAT_SOURCES: &[&str] = &[
    "openai/session",
    "com.anthropic/session",
    "vscode.conversationId",
    "gen_ai.conversation.id",
    "sessionId",
];

/// The name a chat's ID is scrambled under. It is not a name an ID of the customer's can have.
const CHAT_NAME: &str = "(chat)";

const FORMAT_VERSION: i64 = 1;
const MAX_QUEUE: usize = 1000;
const MAX_BATCH: usize = 200;
const SECOND: i64 = 1000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;
const PAUSE_ASK_EVERY: i64 = HOUR;
const MAX_PAUSE: i64 = 32 * DAY;
const MAX_INVALID_INPUTS: usize = 20;
const MAX_VALUES: usize = 20;
const SETTINGS_FRESH: i64 = MINUTE;
pub(crate) const REMEMBERED: i64 = 30 * DAY;
const ASK_BEFORE_SENDING: Duration = Duration::from_secs(3);
const ASK_EVERY: i64 = 30 * SECOND;
const MAX_REQUEST_CHARACTERS: usize = 200_000;
const MAX_ANSWER_BYTES: u64 = 64 * 1024;
const MAX_OWN_IDS: usize = 3;
const MAX_ID_LENGTH: usize = 512;
const MAX_NAMES: usize = 50;
const NAMES_AGAIN: i64 = DAY;
const MAX_REMEMBERED_IDS: usize = 5000;
const MAX_ANSWER_FACT: usize = 1_000_000_000;
const MAX_REPORTS: usize = 100;

static SAFE_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9_.$-]{1,64}$").expect("a pattern of the Hatchling"));
static SAFE_TOOL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9_.-]{1,128}$").expect("a pattern of the Hatchling"));
static ISO_TIME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt ]([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\.([0-9]{1,9}))?)? ?([Zz]|[+-][0-9]{2}(?::?[0-9]{2})?)?$").expect("a pattern of the Hatchling")
});
static DATE_ONLY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$").expect("a pattern of the Hatchling")
});
static HTTP_TIME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[A-Za-z]{3}, [0-9]{1,2} [A-Za-z]{3} [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} (GMT|UTC|[+-][0-9]{4})$").expect("a pattern of the Hatchling")
});
static RFC_TIME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt]([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.([0-9]+))?(?:[Zz]|([+-])([0-9]{2}):([0-9]{2}))$").expect("a pattern of the Hatchling")
});

/// Takes a lock, also when a thread that held it panicked.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Runs a piece of the Hatchling's own work. A problem in it must never reach the customer's server.
pub(crate) fn guarded<T>(work: impl FnOnce() -> T) -> Option<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).ok()
}

/// The time of the computer's clock, in milliseconds since 1970.
pub(crate) fn clock() -> i64 {
    millis(SystemTime::now())
}

pub(crate) fn millis(moment: SystemTime) -> i64 {
    match moment.duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_millis()).unwrap_or(i64::MAX),
        Err(before) => -i64::try_from(before.duration().as_millis()).unwrap_or(i64::MAX),
    }
}

/// Who a call is for. `user` and `account` are the two IDs every screen knows. `other` holds up
/// to three IDs of your own naming, such as "project". Each ID is scrambled on this server
/// before it is sent.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Identity {
    /// The ID of the user. Empty when there is none.
    pub user: String,
    /// The ID of the account the user belongs to. Empty when there is none.
    pub account: String,
    /// When the user's account was created. Optional. It is never sent. This server works out
    /// from it whether the account is less than a day old, and sends only that yes or no.
    pub user_created: Option<SystemTime>,
    /// Up to three IDs of your own naming.
    pub other: BTreeMap<String, String>,
}

impl Identity {
    /// An identity with the ID of a user.
    pub fn user(id: impl Into<String>) -> Self {
        Identity {
            user: id.into(),
            ..Default::default()
        }
    }

    /// Adds the ID of the account.
    pub fn account(mut self, id: impl Into<String>) -> Self {
        self.account = id.into();
        self
    }

    /// Adds when the user's account was created.
    pub fn created(mut self, at: SystemTime) -> Self {
        self.user_created = Some(at);
        self
    }

    /// Adds an ID of your own naming, such as "project".
    pub fn with(mut self, name: impl Into<String>, id: impl Into<String>) -> Self {
        self.other.insert(name.into(), id.into());
        self
    }
}

/// Adds what `more` says to what `base` says. `more` wins where both name the same ID.
pub(crate) fn merged(base: Option<Identity>, more: Option<&Identity>) -> Option<Identity> {
    let Some(more) = more else { return base };
    let mut out = base.unwrap_or_default();
    if !more.user.is_empty() {
        out.user = more.user.clone();
    }
    if !more.account.is_empty() {
        out.account = more.account.clone();
    }
    if more.user_created.is_some() {
        out.user_created = more.user_created;
    }
    for (name, value) in &more.other {
        out.other.insert(name.clone(), value.clone());
    }
    Some(out)
}

/// One input of a rejected call that was not valid, and why. `reason` is one of "missing",
/// "wrong_type", "not_allowed_value", "wrong_format", "out_of_range" and "other".
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InvalidInput {
    /// The name of the input, as the tool's definition has it.
    pub name: String,
    /// Why it was not valid.
    pub reason: String,
}

impl InvalidInput {
    pub(crate) fn of(name: &str, reason: &str) -> Self {
        InvalidInput {
            name: name.to_string(),
            reason: reason.to_string(),
        }
    }
}

/// What a server's own code tells a [`Recorder`] about one finished tool call.
#[derive(Clone, Debug, Default)]
pub struct Call {
    /// The tool's name.
    pub tool: String,
    /// How the call ended.
    pub outcome: Outcome,
    /// More about a call that did not work: "validation", "permission", "timeout",
    /// "rate_limited", "upstream_4xx", "upstream_5xx", "cancelled" or "internal". Optional.
    pub failure_kind: Option<String>,
    /// For a rejected call, which inputs were not valid. A name outside the tool's definition is counted, not sent.
    pub invalid_inputs: Vec<InvalidInput>,
    /// What the agent sent, as the JSON text of an object. Optional. It stays in memory on this
    /// server. A value is sent only for an input the customer turned on in the Mind the Dragons
    /// app, after the filter for secrets.
    pub inputs: Option<String>,
    /// Who the call is for. Optional.
    pub identity: Option<Identity>,
    /// How long the call took. Optional.
    pub duration: Option<Duration>,
    /// When the call happened. Default: now.
    pub time: Option<SystemTime>,
    /// The name the AI app gives for itself. Optional.
    pub client: Option<String>,
    /// The request's User-Agent header. Optional.
    pub user_agent: Option<String>,
}

/// Facts about what a tool sent back. Never the answer itself.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct AnswerFacts {
    pub(crate) empty: bool,
    pub(crate) items: Option<usize>,
    pub(crate) bytes: usize,
}

/// Everything the Hatchling itself works out about a call.
#[derive(Clone, Debug, Default)]
pub(crate) struct Facts {
    pub(crate) tool: String,
    pub(crate) outcome: Outcome,
    pub(crate) failure_kind: String,
    pub(crate) invalid_inputs: Vec<InvalidInput>,
    pub(crate) inputs: Option<Json>,
    pub(crate) identity: Option<Identity>,
    pub(crate) duration_ms: Option<i64>,
    pub(crate) time: Option<i64>,
    pub(crate) client: String,
    pub(crate) user_agent: String,
    pub(crate) vendor_client: String,
    pub(crate) server_address: String,
    pub(crate) answer: Option<AnswerFacts>,
    pub(crate) input_bytes: Option<usize>,
    pub(crate) error_text: String,
    pub(crate) chat: String,
    pub(crate) chat_source: String,
    pub(crate) switches: bool,
    pub(crate) intent_text: Option<Json>,
    pub(crate) model_text: Option<Json>,
    pub(crate) like_text: Option<Json>,
}

pub(crate) struct KnownTool {
    definition: Json,
    inputs: Vec<String>,
    input_set: HashSet<String>,
    required: Vec<String>,
    version: OnceLock<String>,
}

struct Queued {
    id: String,
    time: i64,
    facts: Facts,
    known: Option<Arc<KnownTool>>,
    invalid: Vec<InvalidInput>,
    not_in_definition: usize,
    given: Vec<(String, String)>,
    sent: HashSet<String>,
    version: String,
    identity: Vec<(String, String)>,
    new_user: Option<bool>,
    intent: &'static str,
    intent_text: String,
    model: &'static str,
    model_name: String,
    liked: String,
    error_text: String,
    chat: String,
    chat_source: String,
    chat_value: String,
    ids: Vec<(String, String)>,
}

impl Queued {
    fn new(time: i64) -> Self {
        Queued {
            id: new_id(),
            time,
            facts: Facts::default(),
            known: None,
            invalid: Vec::new(),
            not_in_definition: 0,
            given: Vec::new(),
            sent: HashSet::new(),
            version: String::new(),
            identity: Vec::new(),
            new_user: None,
            intent: "",
            intent_text: String::new(),
            model: "",
            model_name: String::new(),
            liked: String::new(),
            error_text: String::new(),
            chat: String::new(),
            chat_source: String::new(),
            chat_value: String::new(),
            ids: Vec::new(),
        }
    }
}

struct Outgoing {
    record: Json,
    definition: Option<Json>,
    version: String,
}

/// Which switches are on in the app, as this copy of the server last knew it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SwitchesOn {
    pub(crate) intent: bool,
    pub(crate) model: bool,
    pub(crate) like: bool,
    pub(crate) missing: bool,
    pub(crate) feedback: bool,
}

impl SwitchesOn {
    pub(crate) fn any(self) -> bool {
        self.intent || self.model || self.like || self.missing || self.feedback
    }

    /// Whether one of the switches is on that the server's introduction asks agents about.
    pub(crate) fn introduced(self) -> bool {
        self.intent || self.like || self.missing || self.feedback
    }
}

#[derive(Default)]
pub(crate) struct State {
    scrambled: HashMap<String, String>,
    names_sent: HashMap<String, i64>,
    real_ids: HashSet<String>,
    turned_on: HashMap<String, HashMap<String, String>>,
    turned_on_at: i64,
    heard: bool,
    pub(crate) intent_on: bool,
    pub(crate) missing_on: bool,
    pub(crate) feedback_on: bool,
    pub(crate) model_on: bool,
    pub(crate) like_on: bool,
    pub(crate) errors_on: bool,
    pub(crate) known: bool,
    pub(crate) known_at: i64,
    asked_at: Option<i64>,
    ask_failed_at: Option<i64>,
    tools: HashMap<String, Arc<KnownTool>>,
    queue: Vec<Queued>,
    reports: Vec<Queued>,
    dropped: usize,
    reached_at: String,
    paused_until: i64,
    pause_asked_at: Option<i64>,
    /// Where the switches are remembered between one start and the next, and what was last written there.
    pub(crate) memory_file: Option<PathBuf>,
    pub(crate) remembered_what: Option<Remembered>,
    pub(crate) remembered_at: i64,
}

pub(crate) struct Inner {
    pub(crate) key: String,
    usable: bool,
    address: String,
    settings_address: String,
    timeout: Duration,
    agent: ureq::Agent,
    pub(crate) no_values: AtomicBool,
    no_real_ids: AtomicBool,
    no_address: AtomicBool,
    id_secret: Vec<u8>,
    now: Box<dyn Fn() -> i64 + Send + Sync>,
    pub(crate) state: Mutex<State>,
    sending: Mutex<()>,
    wake: OnceLock<SyncSender<()>>,
}

/// The settings of a [`Recorder`].
#[derive(Clone, Debug, Default)]
pub struct RecorderOptions {
    /// The key for this server. With no key the recorder does nothing.
    pub key: String,
    /// The address records are sent to. Leave it empty: the usual address is then used. With an
    /// address that cannot be used the recorder does nothing, and says so once on standard error.
    pub endpoint: String,
    /// The server's list of tools, exactly as it gives it to AI apps: the JSON text of a list.
    pub tools: Option<String>,
    /// A secret of your own that IDs are scrambled with. Optional. Without it the server's key
    /// is used, and the scrambled IDs start over when that key is replaced.
    pub id_secret: Option<String>,
    /// Makes sure no value an agent sends and no error message ever leaves this server.
    pub never_send_values: bool,
    /// Makes sure no ID ever leaves this server unscrambled.
    pub never_send_real_ids: bool,
    /// Makes sure nothing about where this server is reached is sent.
    pub never_send_address: bool,
    /// How long one try at sending may take. Default 10 seconds.
    pub timeout: Option<Duration>,
}

/// Where records go when the customer's code gives no address. It is the same for every server.
pub(crate) const DEFAULT_ENDPOINT: &str = "https://ingest.mindthedragons.com";

/// True once the log was told about an address that cannot be used, so it is said only once.
static TOLD_ABOUT_ENDPOINT: AtomicBool = AtomicBool::new(false);

/// The address to send to, made safe: "https://" is added when it is missing, "http://" becomes
/// "https://", and nothing given means the usual address. The key goes out with every request, so
/// it never travels unprotected. Only a stand-in on this same computer may be reached over "http://".
///
/// An address that cannot be used gives `None`: then nothing is sent, and standard error says so
/// once. It never repeats what was given, because that could be the key, put in the wrong place.
pub(crate) fn clean_endpoint(given: &str) -> Option<String> {
    static WEB_ADDRESS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\A(?:(https?)://)?([a-z0-9-]+(?:\.[a-z0-9-]+)*|\[::1\])(:[0-9]{1,5})?(/[a-z0-9._~%/-]*)?\z")
            .expect("a pattern")
    });
    let text = given.trim();
    if text.is_empty() {
        return Some(DEFAULT_ENDPOINT.to_string());
    }
    // Only plain letters: without regard to case, a pattern also takes some letters of other
    // alphabets for an "s" or a "k".
    let parts = (text.len() <= 500 && text.is_ascii())
        .then(|| WEB_ADDRESS.captures(text))
        .flatten();
    let part = |number: usize| {
        parts
            .as_ref()
            .and_then(|parts| parts.get(number))
            .map_or("", |part| part.as_str())
    };
    let host = part(2);
    let here = ["localhost", "127.0.0.1", "[::1]"]
        .iter()
        .any(|name| host.eq_ignore_ascii_case(name));
    if !here && !host.contains('.') {
        tell_about_endpoint();
        return None;
    }
    let plain = part(1).eq_ignore_ascii_case("http");
    let scheme = if plain && here { "http" } else { "https" };
    // Port 80 is the port of "http://". It means nothing once the address is "https://".
    let port = if plain && !here && part(3) == ":80" {
        ""
    } else {
        part(3)
    };
    let path = part(4).trim_end_matches('/');
    Some(format!("{scheme}://{host}{port}{path}"))
}

/// Standard output is never written to: it can be the connection to the AI app. A standard error
/// that is closed changes nothing.
fn tell_about_endpoint() {
    use std::io::Write;
    if !TOLD_ABOUT_ENDPOINT.swap(true, Ordering::Relaxed) {
        let line = format!("Mind the Dragons: the \"endpoint\" setting is not a web address, so nothing is sent. Leave it out, or use {DEFAULT_ENDPOINT}\n");
        let _ = std::io::stderr().write_all(line.as_bytes());
    }
}

/// What records are sent with. It follows no redirect, and hands back every answer, whatever
/// its status. How it encrypts is set for this sender alone, never for the whole program.
fn sender(timeout: Duration) -> ureq::Agent {
    ureq::Agent::config_builder()
        .http_status_as_error(false)
        .max_redirects(0)
        .timeout_global(Some(timeout))
        .build()
        .into()
}

static ALL_RECORDERS: Mutex<Vec<Arc<Inner>>> = Mutex::new(Vec::new());

pub(crate) fn all_recorders() -> Vec<Arc<Inner>> {
    lock(&ALL_RECORDERS).clone()
}

/// Keeps the facts of tool calls in memory and sends them to Mind the Dragons. It is for a
/// server the one line does not cover: your own code tells it about each tool call with
/// [`Recorder::record`]. What it records is sent in the background. `record` never panics and
/// never waits on the network.
#[derive(Clone)]
pub struct Recorder {
    pub(crate) inner: Arc<Inner>,
    auto: bool,
}

impl Recorder {
    /// Makes a recorder.
    pub fn new(options: RecorderOptions) -> Recorder {
        let mut recorder = Recorder::with_clock(options, Box::new(clock));
        recorder.auto = true;
        recorder
    }

    pub(crate) fn with_clock(
        options: RecorderOptions,
        now: Box<dyn Fn() -> i64 + Send + Sync>,
    ) -> Recorder {
        let base = clean_endpoint(&options.endpoint);
        let timeout = options
            .timeout
            .filter(|timeout| !timeout.is_zero())
            .unwrap_or(Duration::from_secs(10));
        let secret = options
            .id_secret
            .clone()
            .filter(|secret| !secret.is_empty())
            .unwrap_or_else(|| options.key.clone());
        let agent = sender(timeout);
        let inner = Arc::new(Inner {
            // Without a usable address nothing leaves this server.
            usable: !options.key.is_empty() && base.is_some(),
            key: options.key.clone(),
            address: format!("{}/v1/records", base.as_deref().unwrap_or_default()),
            settings_address: format!("{}/v1/settings", base.as_deref().unwrap_or_default()),
            timeout,
            agent,
            no_values: AtomicBool::new(options.never_send_values),
            no_real_ids: AtomicBool::new(options.never_send_real_ids),
            no_address: AtomicBool::new(options.never_send_address),
            id_secret: secret.into_bytes(),
            now,
            state: Mutex::new(State::default()),
            sending: Mutex::new(()),
            wake: OnceLock::new(),
        });
        if let Some(tools) = options
            .tools
            .as_deref()
            .and_then(|text| Json::read(text.as_bytes()))
        {
            inner.set_tools(tools.list().map(Vec::as_slice).unwrap_or(&[]));
        }
        lock(&ALL_RECORDERS).push(inner.clone());
        Recorder { inner, auto: false }
    }

    /// Tells the recorder the server's list of tools, as the JSON text of a list. Call it again
    /// whenever the list changes. A text that is not a list changes nothing.
    pub fn set_tools(&self, tools: &str) {
        guarded(|| {
            if let Some(Json::List(tools)) = Json::read(tools.as_bytes()) {
                self.inner.set_tools(&tools);
            }
        });
    }

    /// Adds one call to the list in memory. Fast, and never panics.
    pub fn record(&self, call: Call) {
        guarded(|| {
            let facts = Facts {
                tool: call.tool,
                outcome: call.outcome,
                failure_kind: call.failure_kind.unwrap_or_default(),
                invalid_inputs: call.invalid_inputs,
                inputs: call
                    .inputs
                    .as_deref()
                    .and_then(|text| Json::read(text.as_bytes())),
                identity: call.identity,
                duration_ms: call
                    .duration
                    .map(|took| i64::try_from((took.as_micros() + 500) / 1000).unwrap_or(i64::MAX))
                    .or(call.time.map(|_| 0)),
                time: call.time.map(millis),
                client: call.client.unwrap_or_default(),
                user_agent: call.user_agent.unwrap_or_default(),
                ..Default::default()
            };
            self.inner.record(facts);
            if self.auto {
                self.inner.send_soon();
            }
        });
    }

    /// Sends what is in the list and waits until that is done. A server does not need it: what
    /// is recorded is sent in the background. Use it where the platform stops all work once an
    /// answer is out, or before the program ends. It never panics. It waits on the network, so
    /// in async code call it from a thread that may block.
    pub fn flush(&self) {
        self.inner.flush();
    }

    /// How many records were given up on since the start.
    pub fn dropped(&self) -> usize {
        lock(&self.inner.state).dropped
    }

    /// Whether the service has paused this server: its plan takes no more records for now.
    pub fn paused(&self) -> bool {
        self.inner.paused()
    }
}

impl Inner {
    pub(crate) fn now(&self) -> i64 {
        (self.now)()
    }

    /// Takes the server's list of tools. The inputs of each tool keep the order its definition lists them in.
    pub(crate) fn set_tools(&self, tools: &[Json]) {
        let mut known = HashMap::new();
        for definition in tools {
            let Some(name) = definition.text_at("name") else {
                continue;
            };
            let mut tool = KnownTool {
                definition: definition.clone(),
                inputs: Vec::new(),
                input_set: HashSet::new(),
                required: Vec::new(),
                version: OnceLock::new(),
            };
            if let Some(schema) = definition.object_at("inputSchema") {
                if let Some(properties) = schema.get("properties").and_then(Json::object) {
                    for (input, _) in properties {
                        if tool.input_set.insert(input.clone()) {
                            tool.inputs.push(input.clone());
                        }
                    }
                }
                if let Some(required) = schema.get("required").and_then(Json::list) {
                    tool.required = required
                        .iter()
                        .filter_map(Json::text)
                        .map(str::to_string)
                        .collect();
                }
            }
            known.insert(name.to_string(), Arc::new(tool));
        }
        lock(&self.state).tools = known;
    }

    /// Two servers can share one recorder. What either of them never wants sent is never sent for both.
    pub(crate) fn restrict(&self, no_values: bool, no_real_ids: bool, no_address: bool) {
        let mut state = lock(&self.state);
        self.no_values.fetch_or(no_values, Ordering::Relaxed);
        self.no_real_ids.fetch_or(no_real_ids, Ordering::Relaxed);
        if self.no_address.fetch_or(no_address, Ordering::Relaxed) || no_address {
            state.reached_at = String::new();
        }
    }

    pub(crate) fn paused(&self) -> bool {
        self.now() < lock(&self.state).paused_until
    }

    fn settings_are_fresh(&self, state: &State) -> bool {
        state.heard && self.now() - state.turned_on_at <= SETTINGS_FRESH
    }

    /// Says whether this copy knows which settings are on, and came to know it in the last 30 days.
    fn knows(&self, state: &State) -> bool {
        state.known && self.now() - state.known_at <= REMEMBERED
    }

    /// What the switches in the app say, as this copy of the server last knew it. It only looks at what is in memory.
    pub(crate) fn listed(&self) -> SwitchesOn {
        let state = lock(&self.state);
        if self.no_values.load(Ordering::Relaxed) || !self.knows(&state) {
            return SwitchesOn::default();
        }
        SwitchesOn {
            intent: state.intent_on,
            model: state.model_on,
            like: state.like_on,
            missing: state.missing_on,
            feedback: state.feedback_on,
        }
    }

    /// Says whether this copy of the server knows that the switch a kind of report belongs to is off.
    pub(crate) fn known_off(&self, kind: &str) -> bool {
        let state = lock(&self.state);
        if !self.knows(&state) {
            return false;
        }
        if kind == "missing" {
            !state.missing_on
        } else {
            !state.feedback_on
        }
    }

    /// Says whether `refresh` would ask now. It only looks at what is in memory.
    pub(crate) fn refresh_is_due(&self) -> bool {
        let state = lock(&self.state);
        let now = self.now();
        self.usable
            && (!state.heard || now - state.turned_on_at >= ASK_EVERY)
            && state.asked_at.is_none_or(|at| now - at >= ASK_EVERY)
    }

    /// Asks the ingest service what is turned on, unless it said so or was asked a short while ago.
    pub(crate) fn refresh(&self) {
        guarded(|| {
            if !self.refresh_is_due() {
                return;
            }
            lock(&self.state).asked_at = Some(self.now());
            self.ask(self.timeout);
        });
    }

    /// Notes what an agent reported through an added tool: something this server cannot do, a
    /// problem, or praise. The text goes through the filter for secrets before it is kept, and it
    /// is sent with the next batch only when the ingest service said moments ago that the
    /// customer has the switch for that kind of report turned on. `seen` says who sent it, the
    /// way a call does.
    pub(crate) fn report(&self, text: &str, kind: &str, mut seen: Facts) {
        guarded(|| {
            let mut state = lock(&self.state);
            if self.no_values.load(Ordering::Relaxed)
                || state.reports.len() >= MAX_REPORTS
                || !matches!(kind, "missing" | "problem" | "praise")
            {
                return;
            }
            let safe = safe_reason(text);
            if safe.is_empty() {
                return;
            }
            let mut item = Queued::new(seen.time.unwrap_or_else(|| self.now()));
            item.intent_text = safe;
            item.liked = kind.to_string();
            item.identity = clean_identity(seen.identity.as_ref());
            item.new_user = is_new_user(seen.identity.as_ref(), item.time);
            if let Some(chat) = clean_chat(&seen.chat, &seen.chat_source) {
                item.chat = chat;
                item.chat_source = seen.chat_source.clone();
            }
            if seen.switches {
                (item.model, item.model_name) = model_said(seen.model_text.as_ref());
            }
            seen.inputs = None;
            seen.identity = None;
            seen.chat = String::new();
            seen.model_text = None;
            item.facts = seen;
            state.reports.push(item);
        });
    }

    pub(crate) fn record(&self, call: Facts) {
        if guarded(|| self.record_one(call)).is_none() {
            lock(&self.state).dropped += 1;
        }
    }

    fn record_one(&self, mut call: Facts) {
        let mut state = lock(&self.state);
        if !call.server_address.is_empty() && !self.no_address.load(Ordering::Relaxed) {
            let address = public_address(&call.server_address);
            if !address.is_empty() {
                state.reached_at = address;
            }
        }
        if state.queue.len() >= MAX_QUEUE {
            state.dropped += 1;
            return;
        }
        // A tool's name is sent as it is. Text that is not a plain name could be something an
        // agent wrote, so such a call is not recorded at all.
        if !SAFE_TOOL.is_match(&call.tool) {
            return;
        }
        let known = state.tools.get(&call.tool).cloned();
        let mut item = Queued::new(call.time.unwrap_or_else(|| self.now()));
        for one in &call.invalid_inputs {
            // Only a name that the tool's own definition contains is kept. Anything else could be text an agent wrote.
            let allowed = known
                .as_ref()
                .is_some_and(|tool| tool.input_set.contains(&one.name))
                && SAFE_NAME.is_match(&one.name);
            if !allowed || item.invalid.len() >= MAX_INVALID_INPUTS {
                item.not_in_definition += 1;
                continue;
            }
            let reason = if INVALID_REASONS.contains(&one.reason.as_str()) {
                one.reason.as_str()
            } else {
                "other"
            };
            item.invalid.push(InvalidInput::of(&one.name, reason));
        }
        if !FAILURE_KINDS.contains(&call.failure_kind.as_str()) {
            call.failure_kind = String::new();
        }
        // The call's inputs are not kept with the facts. Only the small copy made by keep_inputs is.
        item.given = self.keep_inputs(&state, &call.tool, call.inputs.as_ref(), known.as_deref());
        item.identity = clean_identity(call.identity.as_ref());
        item.new_user = is_new_user(call.identity.as_ref(), item.time);
        if let Some(chat) = clean_chat(&call.chat, &call.chat_source) {
            item.chat = chat;
            item.chat_source = call.chat_source.clone();
        }
        // The message of a call that did not work is kept only after the filter for secrets, and
        // not at all once this copy knows that "error messages" is off, which it is unless the
        // customer turned it on.
        if !self.no_values.load(Ordering::Relaxed)
            && !call.error_text.trim().is_empty()
            && (state.errors_on || !self.knows(&state))
        {
            item.error_text = safe_reason(&call.error_text);
        }
        // What the switches in the app add. Each is kept only when the customer's code allows them.
        if call.switches && !self.no_values.load(Ordering::Relaxed) {
            item.intent = "none";
            if let Some(text) = call
                .intent_text
                .as_ref()
                .and_then(Json::text)
                .filter(|text| !text.trim().is_empty())
            {
                item.intent_text = safe_reason(text);
                item.intent = if item.intent_text.is_empty() {
                    "removed"
                } else {
                    "given"
                };
            }
            (item.model, item.model_name) = model_said(call.model_text.as_ref());
            item.liked = like_answer(call.like_text.as_ref()).to_string();
        }
        call.inputs = None;
        call.identity = None;
        call.error_text = String::new();
        call.chat = String::new();
        call.intent_text = None;
        call.model_text = None;
        call.like_text = None;
        item.known = known;
        item.facts = call;
        state.queue.push(item);
    }

    /// Keeps a small copy of what the agent sent, in memory, until the batch has gone out. Only
    /// inputs that the tool's own definition contains are kept, only text, numbers and true or
    /// false, a few of them, and a long text is cut. Nothing is kept when the customer's code
    /// rules values out, when the tool's definition is not known, or when the service said
    /// moments ago that nothing is on for this tool.
    fn keep_inputs(
        &self,
        state: &State,
        tool: &str,
        given: Option<&Json>,
        known: Option<&KnownTool>,
    ) -> Vec<(String, String)> {
        let (Some(known), Some(given)) = (known, given.and_then(Json::object)) else {
            return Vec::new();
        };
        if self.no_values.load(Ordering::Relaxed)
            || given.is_empty()
            || (self.settings_are_fresh(state) && !state.turned_on.contains_key(tool))
        {
            return Vec::new();
        }
        let mut names: Vec<&String> = given.iter().map(|(name, _)| name).collect();
        names.sort();
        names.dedup();
        let mut kept = Vec::new();
        for name in names {
            if kept.len() >= MAX_VALUES {
                break;
            }
            if !known.input_set.contains(name) || !SAFE_NAME.is_match(name) {
                continue;
            }
            let text = match given
                .iter()
                .rev()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value)
            {
                Some(Json::Text(text)) => cut_chars(text, 2 * MAX_LOOKED_AT).to_string(),
                Some(Json::Bool(value)) => value.to_string(),
                Some(number @ Json::Number(_)) => {
                    number.number().map(number_text).unwrap_or_default()
                }
                _ => continue,
            };
            kept.push((name.clone(), text));
        }
        kept
    }

    /// Scrambles one ID: a keyed fingerprint (HMAC-SHA-256) of the ID and its name, cut to 32
    /// hex characters. The same ID always gives the same text, and the text cannot be turned
    /// back into the ID without the secret.
    fn scramble(&self, state: &mut State, name: &str, id: &str) -> String {
        let what = format!("{name}\0{id}");
        if let Some(known) = state.scrambled.get(&what) {
            return known.clone();
        }
        let mac = hmac_sha256(
            &self.id_secret,
            format!("mindthedragons-id-v1\0{what}").as_bytes(),
        );
        let text = hex(&mac[..16]);
        if state.scrambled.len() >= MAX_REMEMBERED_IDS {
            state.scrambled.clear();
        }
        state.scrambled.insert(what, text.clone());
        text
    }

    /// Gives the values of one call that may be sent now and have not been sent yet: an input
    /// the customer turned on for every call, or one turned on for rejected calls when this call
    /// was rejected because of it. Nothing is sent on what the service said a while ago. Each
    /// value goes through the filter for secrets.
    fn values_of(&self, state: &State, item: &mut Queued) -> Vec<Json> {
        let mut out = Vec::new();
        if self.no_values.load(Ordering::Relaxed)
            || item.given.is_empty()
            || !self.settings_are_fresh(state)
        {
            return out;
        }
        let Some(modes) = state
            .turned_on
            .get(&item.facts.tool)
            .filter(|modes| !modes.is_empty())
        else {
            return out;
        };
        for (name, text) in &item.given {
            if item.sent.contains(name) {
                continue;
            }
            let reason = item
                .invalid
                .iter()
                .rev()
                .find(|one| &one.name == name)
                .map_or("", |one| one.reason.as_str());
            // "other" means the input was only mentioned in the server's message. That is enough
            // to count the call against the input, and not enough to send its value as the rejected one.
            let rejected = !reason.is_empty() && reason != "other";
            let mode = modes.get(name).map_or("", String::as_str);
            if mode != "all" && !(mode == "rejected" && rejected) {
                continue;
            }
            item.sent.insert(name.clone());
            let value = safe_value(name, text);
            if !value.is_empty() {
                let mut one = vec![
                    ("name".to_string(), Json::of_text(name)),
                    ("value".to_string(), Json::Text(value)),
                ];
                if rejected {
                    one.push(("rejected".to_string(), Json::Bool(true)));
                }
                out.push(Json::Object(one));
            }
        }
        out
    }

    /// Gives the real IDs of a batch that may be sent now: for an ID the customer turned on in
    /// the app, when the service said so moments ago, when it is a plain ID, and when it was not
    /// sent in the last day. Each goes next to its scrambled form.
    fn names_of(&self, state: &State, batch: &[Queued]) -> Vec<(String, String, String)> {
        let mut out = Vec::new();
        if self.no_real_ids.load(Ordering::Relaxed)
            || state.real_ids.is_empty()
            || !self.settings_are_fresh(state)
        {
            return out;
        }
        let mut taken = HashSet::new();
        for item in batch {
            for ((name, real), (_, scrambled)) in item.identity.iter().zip(&item.ids) {
                if !state.real_ids.contains(name) || !plain_id(real) {
                    continue;
                }
                let what = format!("{name}\0{scrambled}");
                if taken.contains(&what)
                    || state
                        .names_sent
                        .get(&what)
                        .is_some_and(|sent_at| self.now() - sent_at < NAMES_AGAIN)
                {
                    continue;
                }
                taken.insert(what);
                out.push((name.clone(), scrambled.clone(), real.clone()));
            }
        }
        out
    }

    fn names_records(&self, names: &[(String, String, String)]) -> Vec<Outgoing> {
        names
            .chunks(MAX_NAMES)
            .map(|some| {
                let listed = some
                    .iter()
                    .map(|(name, value, real)| {
                        Json::object_of(&[
                            ("name", Json::of_text(name)),
                            ("value", Json::of_text(value)),
                            ("real", Json::of_text(real)),
                        ])
                    })
                    .collect();
                let record = Json::object_of(&[
                    ("v", Json::of_number(FORMAT_VERSION)),
                    ("type", Json::of_text("identity_names")),
                    ("id", Json::Text(format!("idn-{}", new_id()))),
                    ("time", Json::Text(iso(self.now()))),
                    ("names", Json::List(listed)),
                ]);
                Outgoing {
                    record,
                    definition: None,
                    version: String::new(),
                }
            })
            .collect()
    }

    /// Notes which real IDs were sent. A real ID whose name the service no longer lists was not kept, so it is not noted.
    fn remember_names(&self, state: &mut State, names: &[(String, String, String)]) {
        if state.names_sent.len() + names.len() > MAX_REMEMBERED_IDS {
            state.names_sent.clear();
        }
        let fresh = self.settings_are_fresh(state);
        for (name, value, _) in names {
            if fresh && state.real_ids.contains(name) {
                state
                    .names_sent
                    .insert(format!("{name}\0{value}"), self.now());
            }
        }
    }

    /// Reads what is turned on from an answer of the ingest service. An answer without that part changes nothing.
    pub(crate) fn take_settings(&self, settings: Option<&Json>) {
        let Some(settings) = settings.filter(|settings| settings.is_object()) else {
            return;
        };
        let listed = settings.get("values").and_then(Json::object);
        let real = settings.get("real_ids").and_then(Json::list);
        if listed.is_none() && real.is_none() {
            return;
        }
        let mut state = lock(&self.state);
        // The answer says what is on. Whatever it does not list is off: values and real IDs alike.
        state.real_ids = real
            .into_iter()
            .flatten()
            .filter_map(Json::text)
            .filter(|name| id_name(name))
            .map(str::to_string)
            .collect();
        state.turned_on.clear();
        for (tool, inputs) in listed.into_iter().flatten() {
            let mut modes = HashMap::new();
            for (input, mode) in inputs.object().into_iter().flatten() {
                if let Some(mode @ ("all" | "rejected")) = mode.text() {
                    modes.insert(input.clone(), mode.to_string());
                }
            }
            state.turned_on.insert(tool.clone(), modes);
        }
        let on = |name: &str| settings.get(name).is_some_and(Json::is_true);
        state.intent_on = on("intent");
        state.missing_on = on("missing");
        state.feedback_on = on("feedback");
        state.model_on = on("model");
        state.like_on = on("like");
        // A word and not a yes or no: only the word this code knows turns it on.
        state.errors_on = settings.text_at("errors") == Some("message");
        // A moment the service names, never one further away than a little over a month: an
        // answer that is wrong cannot silence a server for good.
        let now = self.now();
        let was_paused = now < state.paused_until;
        state.paused_until = settings
            .text_at("pause_until")
            .and_then(rfc_time)
            .map_or(0, |pause| pause.min(now + MAX_PAUSE));
        if now < state.paused_until && !was_paused {
            state.pause_asked_at = Some(now);
        }
        state.turned_on_at = now;
        state.heard = true;
        state.known = true;
        state.known_at = now;
    }

    /// Is for when the service says the server's key is not valid. Nothing a switch adds is listed any more.
    fn forget(&self) {
        let mut state = lock(&self.state);
        state.errors_on = false;
        state.intent_on = false;
        state.model_on = false;
        state.like_on = false;
        state.missing_on = false;
        state.feedback_on = false;
        state.known = true;
        state.known_at = self.now();
    }

    /// Sends one request. Gives the status and the answer when it is a few lines of JSON. `None` when the service was not reached.
    fn send(&self, body: Option<&[u8]>, within: Duration) -> Option<(u16, Option<Json>)> {
        // A check never reaches further than this computer.
        #[cfg(test)]
        if !crate::tests::stays_here(match body {
            Some(_) => &self.address,
            None => &self.settings_address,
        }) {
            return None;
        }
        let version = format!("{SDK_NAME}/{VERSION}");
        let authorization = format!("Bearer {}", self.key);
        let answered = match body {
            Some(body) => {
                let mut request = self
                    .agent
                    .post(&self.address)
                    .config()
                    .timeout_global(Some(within))
                    .build();
                request = request
                    .header("Authorization", &authorization)
                    .header("X-MTD-SDK", &version)
                    .header("User-Agent", &version)
                    .header("Content-Type", "application/json");
                let reached = lock(&self.state).reached_at.clone();
                if !reached.is_empty() {
                    request = request.header("X-MTD-Address", &reached);
                }
                request.send(body)
            }
            None => {
                let request = self
                    .agent
                    .get(&self.settings_address)
                    .config()
                    .timeout_global(Some(within))
                    .build();
                request
                    .header("Authorization", &authorization)
                    .header("X-MTD-SDK", &version)
                    .header("User-Agent", &version)
                    .call()
            }
        };
        let mut response = answered.ok()?;
        let status = response.status().as_u16();
        // The answer is a few lines. One that is large is not used.
        let answer = response
            .body_mut()
            .with_config()
            .limit(MAX_ANSWER_BYTES)
            .read_to_vec()
            .ok()
            .and_then(|text| Json::read(&text))
            .filter(Json::is_object);
        Some((status, answer))
    }

    /// Asks the service once what is turned on. It never panics, and it notes when it got no usable answer.
    fn ask(&self, within: Duration) {
        let before = lock(&self.state).turned_on_at;
        match self.send(None, within) {
            Some((status, Some(settings))) if (200..300).contains(&status) => {
                self.take_settings(Some(&settings));
                self.remember();
            }
            Some((401 | 403, _)) => {
                // The key is not valid any more, for example because the server was removed in the app.
                self.forget();
                self.remember();
            }
            _ => {}
        }
        let mut state = lock(&self.state);
        if state.turned_on_at == before {
            state.ask_failed_at = Some(self.now());
        }
    }

    /// Sends one request. Two tries: the second covers a service that was still starting.
    fn post_once(&self, records: &[Json]) -> bool {
        let body = Json::object_of(&[("records", Json::List(records.to_vec()))]).write();
        for _ in 0..2 {
            let Some((status, answer)) = self.send(Some(body.as_bytes()), self.timeout) else {
                continue;
            };
            if (200..300).contains(&status) {
                if let Some(answer) = answer {
                    self.take_settings(answer.get("settings"));
                    self.remember();
                }
                return true;
            }
            // A refusal such as a wrong key will not change on a second try.
            if status < 500 && status != 429 {
                return false;
            }
        }
        false
    }

    /// Sends records in requests that stay under the ingest service's limits. Every request
    /// starts with the tool definitions its records need, because the service checks input names
    /// against them. Each record keeps its id, so a request that arrives twice is counted once.
    fn post(&self, out: Vec<Outgoing>) -> bool {
        let mut records: Vec<Json> = Vec::new();
        let mut definitions: HashSet<String> = HashSet::new();
        let mut size = 0;
        for one in out {
            let mut added = one.record.write().len();
            let mut needed = one.definition.is_some() && !definitions.contains(&one.version);
            if needed {
                added += one
                    .definition
                    .as_ref()
                    .map_or(0, |definition| definition.write().len());
            }
            if !records.is_empty()
                && (records.len() >= MAX_BATCH || size + added > MAX_REQUEST_CHARACTERS)
            {
                if !self.post_once(&records) {
                    return false;
                }
                records.clear();
                definitions.clear();
                size = 0;
                needed = one.definition.is_some();
            }
            if needed {
                if let Some(definition) = one.definition {
                    definitions.insert(one.version);
                    records.push(definition);
                }
            }
            records.push(one.record);
            size += added;
        }
        records.is_empty() || self.post_once(&records)
    }

    /// Has the list sent on the recorder's own thread. Fast, and never blocks.
    pub(crate) fn send_soon(self: &Arc<Self>) {
        let wake = self.wake.get_or_init(|| {
            let (wake, woken) = sync_channel::<()>(1);
            let recorder = self.clone();
            let _ = std::thread::Builder::new()
                .name("mindthedragons-send".to_string())
                .spawn(move || {
                    while woken.recv().is_ok() {
                        recorder.flush();
                    }
                });
            wake
        });
        match wake.try_send(()) {
            Ok(()) | Err(TrySendError::Full(())) | Err(TrySendError::Disconnected(())) => {}
        }
    }

    /// Sends what is in the list and waits until that is done. It never panics.
    pub(crate) fn flush(&self) {
        guarded(|| {
            let _one_at_a_time = lock(&self.sending);
            self.flush_now();
        });
    }

    fn flush_now(&self) {
        let (mut batch, mut told, paused, ask_pause) = {
            let mut state = lock(&self.state);
            let now = self.now();
            let paused = now < state.paused_until;
            let ask_pause = paused
                && state
                    .pause_asked_at
                    .is_none_or(|at| now - at >= PAUSE_ASK_EVERY);
            if ask_pause {
                state.pause_asked_at = Some(now);
            }
            (
                std::mem::take(&mut state.queue),
                std::mem::take(&mut state.reports),
                paused,
                ask_pause,
            )
        };
        if (batch.is_empty() && told.is_empty()) || !self.usable {
            return;
        }
        // Paused by the service: nothing is sent.
        if paused {
            if ask_pause {
                self.ask(self.timeout.min(ASK_BEFORE_SENDING));
            }
            if self.paused() {
                return;
            }
        }
        // What a switch in the app adds is sent only when the service said moments ago that the
        // customer has it turned on. This runs after the answer has gone out, so asking first
        // makes nothing wait. It is not asked again when a question got no usable answer a short
        // while ago.
        let ask = {
            let mut state = lock(&self.state);
            let wanted = !told.is_empty()
                || batch.iter().any(|item| {
                    !item.intent.is_empty() || (state.errors_on && !item.error_text.is_empty())
                });
            let now = self.now();
            let ask = wanted
                && !self.settings_are_fresh(&state)
                && state.ask_failed_at.is_none_or(|at| now - at >= ASK_EVERY);
            if ask {
                state.asked_at = Some(now);
            }
            ask
        };
        if ask {
            self.ask(self.timeout.min(ASK_BEFORE_SENDING));
        }

        let mut out = Vec::new();
        let names = {
            let mut state = lock(&self.state);
            let fresh = self.settings_are_fresh(&state) && !self.no_values.load(Ordering::Relaxed);
            let (with_intent, with_model, with_like, with_errors) = (
                state.intent_on && fresh,
                state.model_on && fresh,
                state.like_on && fresh,
                state.errors_on && fresh,
            );
            for item in &mut batch {
                // The definition of each tool goes along with every request that has a record about it.
                if let Some(known) = &item.known {
                    item.version = known
                        .version
                        .get_or_init(|| tool_version(&known.definition))
                        .clone();
                }
                item.ids = item
                    .identity
                    .iter()
                    .map(|(name, id)| (name.clone(), self.scramble(&mut state, name, id)))
                    .collect();
                if !item.chat.is_empty() {
                    item.chat_value = self.scramble(&mut state, CHAT_NAME, &item.chat);
                }
                let facts = &item.facts;
                let mut record = vec![
                    ("v", Json::of_number(FORMAT_VERSION)),
                    ("type", Json::of_text("tool_call")),
                    ("id", Json::of_text(&item.id)),
                    ("time", Json::Text(iso(item.time))),
                    ("tool", Json::of_text(&facts.tool)),
                    ("outcome", Json::of_text(facts.outcome.as_str())),
                ];
                if !item.version.is_empty() {
                    record.push(("tool_version", Json::of_text(&item.version)));
                }
                if !facts.failure_kind.is_empty() {
                    record.push(("failure_kind", Json::of_text(&facts.failure_kind)));
                }
                if !item.invalid.is_empty() {
                    let listed = item
                        .invalid
                        .iter()
                        .map(|one| {
                            Json::object_of(&[
                                ("name", Json::of_text(&one.name)),
                                ("reason", Json::of_text(&one.reason)),
                            ])
                        })
                        .collect();
                    record.push(("invalid_inputs", Json::List(listed)));
                }
                if item.not_in_definition > 0 {
                    record.push((
                        "invalid_inputs_not_in_definition",
                        size_fact(item.not_in_definition),
                    ));
                }
                if let Some(took) = facts.duration_ms {
                    record.push(("duration_ms", Json::of_number(took.max(0))));
                }
                // What a successful call sent back: only whether it was empty, how many items, and its size.
                if let Some(answer) = facts
                    .answer
                    .as_ref()
                    .filter(|_| facts.outcome == Outcome::Success)
                {
                    record.push(("answer_empty", Json::Bool(answer.empty)));
                    record.push(("answer_bytes", size_fact(answer.bytes)));
                    if let Some(items) = answer.items {
                        record.push(("answer_items", size_fact(items)));
                    }
                }
                // The size of what the agent sent. Never what it sent.
                if let Some(size) = facts.input_bytes {
                    record.push(("input_bytes", size_fact(size)));
                }
                sent_by(&mut record, facts);
                if !item.ids.is_empty() {
                    record.push(("identity", ids_listed(&item.ids)));
                    // "New" is said about the user, so it goes out only with the user's scrambled ID.
                    if let Some(new_user) = item
                        .new_user
                        .filter(|_| item.ids.first().is_some_and(|(name, _)| name == "user"))
                    {
                        record.push(("new_user", Json::Bool(new_user)));
                    }
                }
                // Which chat the call belongs to, when the AI app says so: the scrambled ID and the field it came in.
                if !item.chat.is_empty() && !item.chat_value.is_empty() {
                    record.push(("chat", Json::of_text(&item.chat_value)));
                    record.push(("chat_source", Json::of_text(&item.chat_source)));
                }
                if with_intent && !item.intent.is_empty() {
                    record.push(("intent", Json::of_text(item.intent)));
                    if item.intent == "given" {
                        record.push(("intent_text", Json::of_text(&item.intent_text)));
                    }
                }
                if with_model && !item.model.is_empty() {
                    record.push(("model", Json::of_text(item.model)));
                    if item.model == "given" {
                        record.push(("model_name", Json::of_text(&item.model_name)));
                    }
                }
                if with_like && !item.liked.is_empty() {
                    record.push(("liked", Json::of_text(&item.liked)));
                }
                // With "error messages" on: the message a call that did not work answered with, after the filter for secrets.
                if with_errors && !item.error_text.is_empty() && facts.outcome != Outcome::Success {
                    record.push(("error_text", Json::of_text(&item.error_text)));
                }
                let record = Json::object_of(&record);
                let definition = definition_of(item);
                out.push(Outgoing {
                    record,
                    definition,
                    version: item.version.clone(),
                });
                let values = self.values_of(&state, item);
                if !values.is_empty() {
                    out.push(values_record(item, "val", values));
                }
            }
            // What agents reported through an added tool, when the service said moments ago that
            // the customer has the switch for that kind of report turned on. Otherwise it is
            // thrown away here.
            if fresh {
                for one in &mut told {
                    let kind = one.liked.clone();
                    if (kind == "missing" && !state.missing_on)
                        || (kind != "missing" && !state.feedback_on)
                    {
                        continue;
                    }
                    one.ids = one
                        .identity
                        .iter()
                        .map(|(name, id)| (name.clone(), self.scramble(&mut state, name, id)))
                        .collect();
                    let mut record = vec![
                        ("v", Json::of_number(FORMAT_VERSION)),
                        ("type", Json::of_text("agent_report")),
                        ("id", Json::of_text(&one.id)),
                        ("time", Json::Text(iso(one.time))),
                        ("kind", Json::of_text(&kind)),
                        ("text", Json::of_text(&one.intent_text)),
                    ];
                    // Who sent it, as on a call: the AI app, the scrambled IDs, the chat and the model's name.
                    sent_by(&mut record, &one.facts);
                    if !one.ids.is_empty() {
                        record.push(("identity", ids_listed(&one.ids)));
                        if let Some(new_user) = one
                            .new_user
                            .filter(|_| one.ids.first().is_some_and(|(name, _)| name == "user"))
                        {
                            record.push(("new_user", Json::Bool(new_user)));
                        }
                    }
                    if !one.chat.is_empty() {
                        record.push((
                            "chat",
                            Json::Text(self.scramble(&mut state, CHAT_NAME, &one.chat)),
                        ));
                        record.push(("chat_source", Json::of_text(&one.chat_source)));
                    }
                    if with_model && !one.model.is_empty() {
                        record.push(("model", Json::of_text(one.model)));
                        if one.model == "given" {
                            record.push(("model_name", Json::of_text(&one.model_name)));
                        }
                    }
                    out.push(Outgoing {
                        record: Json::object_of(&record),
                        definition: None,
                        version: String::new(),
                    });
                }
            }
            // Real IDs the customer turned on, when the service said so moments ago.
            let names = self.names_of(&state, &batch);
            out.extend(self.names_records(&names));
            names
        };

        if !self.post(out) {
            // We give up on this batch. We do not promise that every record arrives.
            lock(&self.state).dropped += batch.len();
            return;
        }
        let (late, late_names) = {
            let mut state = lock(&self.state);
            self.remember_names(&mut state, &names);
            // The answer may have said that the server is paused. Then nothing more is sent.
            if self.now() < state.paused_until {
                return;
            }
            // The answer just said what is turned on. A value that was not sent with its call,
            // because this copy had not heard yet or had heard too long ago, is sent now. So a
            // server never has to ask first, and nothing is sent on a guess.
            let mut late = Vec::new();
            for item in &mut batch {
                let values = self.values_of(&state, item);
                if !values.is_empty() {
                    late.push(values_record(item, "va2", values));
                }
            }
            let late_names = self.names_of(&state, &batch);
            late.extend(self.names_records(&late_names));
            (late, late_names)
        };
        if late.is_empty() {
            return;
        }
        if self.post(late) {
            let mut state = lock(&self.state);
            self.remember_names(&mut state, &late_names);
        }
    }
}

/// A count or a size, as it is written in a record.
fn size_fact(value: usize) -> Json {
    Json::Number(value.min(MAX_ANSWER_FACT).to_string())
}

fn ids_listed(ids: &[(String, String)]) -> Json {
    Json::List(
        ids.iter()
            .map(|(name, value)| {
                Json::object_of(&[
                    ("name", Json::of_text(name)),
                    ("value", Json::of_text(value)),
                ])
            })
            .collect(),
    )
}

/// Adds who sent a call or a report: the AI app's name and the two headers that say more about it.
fn sent_by(record: &mut Vec<(&str, Json)>, facts: &Facts) {
    let client = header_text(&facts.client);
    let client = client.trim();
    if !client.is_empty() {
        record.push(("client", Json::of_text(cut_bytes(client, 100))));
    }
    let user_agent = header_text(&facts.user_agent);
    if !user_agent.is_empty() {
        record.push(("user_agent", Json::Text(user_agent)));
    }
    let vendor = header_text(&facts.vendor_client);
    if !vendor.is_empty() {
        record.push(("vendor_client", Json::Text(vendor)));
    }
}

/// Reads what an agent wrote as the name of its AI model: whether it gave one, and the name when it may be sent.
fn model_said(given: Option<&Json>) -> (&'static str, String) {
    match given
        .and_then(Json::text)
        .filter(|text| !text.trim().is_empty())
    {
        Some(text) => {
            let name = safe_model(text);
            (if name.is_empty() { "removed" } else { "given" }, name)
        }
        None => ("none", String::new()),
    }
}

/// Reads an agent's answer to the like question. Only a 1 or a 0 counts. What the agent wrote is never sent.
fn like_answer(given: Option<&Json>) -> &'static str {
    match given {
        Some(Json::Text(text)) if text.len() <= 8 => match text.trim() {
            "1" => "yes",
            "0" => "no",
            _ => "none",
        },
        Some(Json::Bool(true)) => "yes",
        Some(Json::Bool(false)) => "no",
        Some(number @ Json::Number(_)) => {
            let value = number.number();
            if value == Some(1.0) {
                "yes"
            } else if value == Some(0.0) {
                "no"
            } else {
                "none"
            }
        }
        _ => "none",
    }
}

/// Reads the ID of a call's chat: text of 512 characters at most, from one of the known fields.
fn clean_chat(chat: &str, source: &str) -> Option<String> {
    if chat.is_empty() || utf16_length(chat) > 2 * MAX_ID_LENGTH || !CHAT_SOURCES.contains(&source)
    {
        return None;
    }
    let text = chat.trim();
    (!text.is_empty() && utf16_length(text) <= MAX_ID_LENGTH).then(|| text.to_string())
}

/// Reads who a call is for from what the customer's code gave: "user" and "account" first, then
/// up to three IDs of the customer's own naming. A name that says it holds something private,
/// such as "email" or "token", is left out, and so is an empty or very long ID, and any text
/// that is written as a date.
fn clean_identity(given: Option<&Identity>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let Some(given) = given else { return out };
    let mut take = |name: &str, raw: &str| -> bool {
        if utf16_length(raw) > 2 * MAX_ID_LENGTH
            || !id_name(name)
            || private_name(name)
            || says_when_created(name)
        {
            return false;
        }
        let id = raw.trim();
        if id.is_empty() || utf16_length(id) > MAX_ID_LENGTH || looks_like_date(id) {
            return false;
        }
        out.push((name.to_string(), id.to_string()));
        true
    };
    take("user", &given.user);
    take("account", &given.account);
    let mut own = 0;
    for (name, value) in &given.other {
        if own >= MAX_OWN_IDS {
            break;
        }
        if name != "user" && name != "account" && take(name, value) {
            own += 1;
        }
    }
    out
}

/// Says whether a text is written as a date, with or without a time of day. A date is not an ID.
fn looks_like_date(text: &str) -> bool {
    let trimmed = text.trim();
    utf16_length(trimmed) <= 40
        && (DATE_ONLY.is_match(trimmed)
            || ISO_TIME.is_match(trimmed)
            || HTTP_TIME.is_match(trimmed))
}

/// Says whether the user of a call is new: their account was created less than a day before the
/// call. Only the yes or no is sent, never the date. `None` means it is not known.
fn is_new_user(given: Option<&Identity>, call_at: i64) -> Option<bool> {
    let age = call_at - millis(given?.user_created?);
    // Two clocks never agree exactly. An account created a few minutes in the future is still believed.
    if age < -5 * MINUTE {
        return None;
    }
    Some(age < DAY)
}

static ID_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A new random ID, written as a UUID.
pub(crate) fn new_id() -> String {
    let mut bytes = [0u8; 16];
    if getrandom::fill(&mut bytes).is_err() {
        // A computer with no source of random numbers: the time and a counter, mixed.
        let count = ID_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |after| after.as_nanos());
        let mixed = sha256(format!("{nanos}-{count}-{:?}", std::thread::current().id()).as_bytes());
        bytes.copy_from_slice(&mixed[..16]);
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{}-{}-{}-{}-{}",
        hex(&bytes[0..4]),
        hex(&bytes[4..6]),
        hex(&bytes[6..8]),
        hex(&bytes[8..10]),
        hex(&bytes[10..16])
    )
}

/// The day of the calendar for a count of days since 1970.
fn day_of(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// The count of days since 1970 for a day of the calendar.
fn days_of(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Writes a moment as "2026-01-31T12:00:00.000Z".
pub(crate) fn iso(moment: i64) -> String {
    let (days, in_day) = (moment.div_euclid(DAY), moment.rem_euclid(DAY));
    let (year, month, day) = day_of(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        in_day / HOUR,
        in_day % HOUR / MINUTE,
        in_day % MINUTE / SECOND,
        in_day % SECOND
    )
}

/// Reads a moment written as RFC 3339 has it: "2026-01-31T12:00:00Z" or with "+01:00".
fn rfc_time(text: &str) -> Option<i64> {
    let found = RFC_TIME.captures(text)?;
    let part = |at: usize| found.get(at).and_then(|m| m.as_str().parse::<i64>().ok());
    let (year, month, day, hour, minute, second) =
        (part(1)?, part(2)?, part(3)?, part(4)?, part(5)?, part(6)?);
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let fraction = found.get(7).map_or(0, |m| {
        format!("{:0<3}", m.as_str())
            .get(..3)
            .and_then(|three| three.parse::<i64>().ok())
            .unwrap_or(0)
    });
    let mut moment = days_of(year, month, day) * DAY
        + hour * HOUR
        + minute * MINUTE
        + second * SECOND
        + fraction;
    if let (Some(sign), Some(hours), Some(minutes)) = (found.get(8), part(9), part(10)) {
        let offset = hours * HOUR + minutes * MINUTE;
        moment += if sign.as_str() == "-" {
            offset
        } else {
            -offset
        };
    }
    Some(moment)
}

/// A fingerprint of one tool definition: the first 16 hex characters of its SHA-256.
pub(crate) fn tool_version(definition: &Json) -> String {
    let mut text = String::new();
    stable(&mut text, definition);
    hex(&sha256(text.as_bytes())[..8])
}

fn definition_of(item: &Queued) -> Option<Json> {
    let known = item.known.as_ref().filter(|_| !item.version.is_empty())?;
    let names = |all: &[String]| {
        Json::List(
            all.iter()
                .filter(|name| SAFE_NAME.is_match(name))
                .map(|name| Json::of_text(name))
                .collect(),
        )
    };
    Some(Json::object_of(&[
        ("v", Json::of_number(FORMAT_VERSION)),
        ("type", Json::of_text("tool_definition")),
        ("id", Json::Text(format!("def-{}", item.version))),
        ("time", Json::Text(iso(item.time))),
        ("tool", Json::of_text(&item.facts.tool)),
        ("tool_version", Json::of_text(&item.version)),
        ("inputs", names(&known.inputs)),
        ("required", names(&known.required)),
    ]))
}

fn values_record(item: &Queued, prefix: &str, values: Vec<Json>) -> Outgoing {
    let mut record = vec![
        ("v", Json::of_number(FORMAT_VERSION)),
        ("type", Json::of_text("tool_values")),
        ("id", Json::Text(format!("{prefix}-{}", item.id))),
        ("time", Json::Text(iso(item.time))),
        ("tool", Json::of_text(&item.facts.tool)),
        ("call_id", Json::of_text(&item.id)),
        ("values", Json::List(values)),
    ];
    if !item.version.is_empty() {
        record.push(("tool_version", Json::of_text(&item.version)));
    }
    Outgoing {
        record: Json::object_of(&record),
        definition: definition_of(item),
        version: item.version.clone(),
    }
}

/// Keeps a header value to plain printable characters and 200 characters at most.
fn header_text(value: &str) -> String {
    value
        .chars()
        .filter(|sign| (' '..='~').contains(sign))
        .take(200)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_and_reads_moments() {
        assert_eq!(iso(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso(1_782_907_445_123), "2026-07-01T12:04:05.123Z");
        assert_eq!(iso(951_782_400_000), "2000-02-29T00:00:00.000Z");
        assert_eq!(
            rfc_time("2026-07-01T12:04:05.123Z"),
            Some(1_782_907_445_123)
        );
        assert_eq!(
            rfc_time("2026-07-01T14:04:05+02:00"),
            Some(1_782_907_445_000)
        );
        assert_eq!(
            rfc_time("2026-07-01T07:04:05.5-05:00"),
            Some(1_782_907_445_500)
        );
        assert_eq!(rfc_time("2026-07-01"), None);
        assert_eq!(rfc_time("soon"), None);
    }

    #[test]
    fn a_new_id_is_a_uuid() {
        let id = new_id();
        assert_eq!(id.len(), 36);
        assert_eq!(id.as_bytes()[14], b'4');
        assert_ne!(id, new_id());
    }
}
