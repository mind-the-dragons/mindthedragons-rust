//! What the one line needs, however a server is reached: the settings, the Hatchling's own
//! thread, who a call is for, and the recording of one answered call.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::path::PathBuf;
use std::sync::mpsc::{sync_channel, SyncSender};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

use crate::json::{cut_bytes, Json};
use crate::memory::memory_folder;
use crate::observe::{model_said, record_call, sent_by, CallSeen, KnownTools, Taken};
use crate::recorder::{
    all_recorders, clean_endpoint, guarded, lock, Facts, Identity, Inner, Recorder, RecorderOptions,
};
use crate::switches::{own_tools, Report};

/// The customer's `identify` may take this long. After that the call is recorded without IDs.
const IDENTIFY_WITHIN: Duration = Duration::from_secs(2);
/// At most this many pieces of work wait for the Hatchling's thread, and at most this many bytes of
/// requests and answers with them. Past that, new ones are dropped.
const MAX_WAITING_WORK: usize = 2000;
pub(crate) const MAX_WAITING_BYTES: usize = 32 * 1024 * 1024;
/// How many connections' AI app names are remembered.
const MAX_REMEMBERED_APPS: usize = 2000;

/// What the `identify` setting is given: the request a call arrived in, when there is one.
pub struct Seen<'a> {
    #[cfg(feature = "tower")]
    pub(crate) request: Option<&'a http::request::Parts>,
    pub(crate) life: std::marker::PhantomData<&'a ()>,
}

impl Seen<'_> {
    /// The value of a header of the request. `None` when there is no such header, or no request:
    /// a server over standard input and output has none.
    pub fn header(&self, name: &str) -> Option<&str> {
        #[cfg(feature = "tower")]
        {
            self.request
                .and_then(|request| request.headers.get(name))
                .and_then(|value| value.to_str().ok())
        }
        #[cfg(not(feature = "tower"))]
        {
            let _ = name;
            None
        }
    }

    /// The request as the tracked service got it, without its body. `None` for a server over
    /// standard input and output.
    #[cfg(feature = "tower")]
    pub fn request(&self) -> Option<&http::request::Parts> {
        self.request
    }

    /// Something your sign-in put into the request's extensions. `None` when it is not there.
    #[cfg(feature = "tower")]
    pub fn extension<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.request
            .and_then(|request| request.extensions.get::<T>())
    }
}

type Identify = Arc<dyn Fn(&Seen<'_>) -> Option<Identity> + Send + Sync>;
type StillWorking = Arc<dyn Fn(&str, &str) -> bool + Send + Sync>;

/// The settings of the one line. They are the same for every kind of server.
#[derive(Clone, Default)]
pub struct Options {
    /// The key for this server. With no key the Hatchling does nothing.
    pub key: String,
    /// The address records are sent to. Leave it empty: the usual address is then used. With an
    /// address that cannot be used the Hatchling does nothing, and says so once on standard error.
    pub endpoint: String,
    /// The server's list of tools, as it gives it to AI apps: the JSON text of a list. Optional:
    /// without it the tools are read from the server's own answers to "tools/list".
    pub tools: Option<String>,
    /// Says which requests are looked at: only those to this path, as the tracked service sees
    /// it. Default: paths that end in "/mcp", and requests that carry MCP headers.
    pub path: Option<String>,
    /// Says who a call is for. Optional, and recommended. Set it with [`Options::identify`].
    pub identify: Option<Identify>,
    /// A secret of your own that IDs are scrambled with. Optional. Without it the server's key
    /// is used, and the scrambled IDs start over when that key is replaced.
    pub id_secret: Option<String>,
    /// For a server with long jobs that has its own way of answering "still working". Set it
    /// with [`Options::still_working`].
    pub still_working: Option<StillWorking>,
    /// Allows the switches in the Mind the Dragons app that add an input or a tool to this
    /// server: likes, reasons for calls, AI model name, what is missing and feedback. Each is
    /// turned on and off in the app. Without it nothing ever touches a request or an answer.
    ///
    /// While one of them but the AI model name is on, the introduction this server sends to an
    /// AI app that connects ("instructions") also has a few sentences that ask agents for them.
    /// They come after your own opening lines. Your own text is not changed.
    pub allow_app_switches: bool,
    /// Makes sure no value an agent sends and no error message ever leaves this server,
    /// whatever is turned on in the Mind the Dragons app. It also rules out the switches that
    /// add an input or a tool.
    pub never_send_values: bool,
    /// Makes sure no ID ever leaves this server unscrambled.
    pub never_send_real_ids: bool,
    /// Makes sure nothing about where this server is reached is sent.
    pub never_send_address: bool,
    /// How long one try at sending may take. Default 10 seconds. Sending happens after the
    /// answer has gone out.
    pub timeout: Option<Duration>,
}

impl Options {
    /// The settings with the server's key. Records go to the usual address.
    pub fn with_key(key: impl Into<String>) -> Self {
        Options::new(key, "")
    }

    /// The settings with the server's key and the address records are sent to. An empty address
    /// means the usual one, as with [`Options::with_key`].
    pub fn new(key: impl Into<String>, endpoint: impl Into<String>) -> Self {
        Options {
            key: key.into(),
            endpoint: endpoint.into(),
            ..Default::default()
        }
    }

    /// Says who a call is for. The function is given the request as the tracked service got it
    /// and runs after the answer has gone out, on a thread of the Hatchling's own, so it adds no
    /// waiting. Each ID is scrambled on this server before it is sent. If it panics, or takes
    /// longer than two seconds, the call is recorded without IDs.
    pub fn identify(
        mut self,
        identify: impl Fn(&Seen<'_>) -> Option<Identity> + Send + Sync + 'static,
    ) -> Self {
        self.identify = Some(Arc::new(identify));
        self
    }

    /// For a server with long jobs that has its own way of answering "still working". The
    /// function is given a tool's answer as MCP writes it, as JSON text, and the tool's name,
    /// and says whether the job is not finished yet. Not needed for servers that use MCP's own tasks.
    pub fn still_working(
        mut self,
        check: impl Fn(&str, &str) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.still_working = Some(Arc::new(check));
        self
    }

    /// Allows the switches in the Mind the Dragons app that add an input or a tool to this server.
    pub fn allow_app_switches(mut self) -> Self {
        self.allow_app_switches = true;
        self
    }

    /// Gives the server's list of tools, as the JSON text of a list.
    pub fn tools(mut self, tools: impl Into<String>) -> Self {
        self.tools = Some(tools.into());
        self
    }

    /// The settings with the address made safe, or `None` when nothing can be sent with them:
    /// there is no key, or the address is a wrong one. Then the Hatchling does nothing at all.
    pub(crate) fn ready(mut self) -> Option<Self> {
        if self.key.is_empty() {
            return None;
        }
        self.endpoint = clean_endpoint(&self.endpoint)?;
        Some(self)
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The key is a secret. It is never written out.
        out.debug_struct("Options")
            .field("endpoint", &self.endpoint)
            .field("path", &self.path)
            .field("allow_app_switches", &self.allow_app_switches)
            .finish_non_exhaustive()
    }
}

// ---- The Hatchling's own thread ----

type Job = Box<dyn FnOnce() + Send>;

static WORK: OnceLock<SyncSender<(Job, usize)>> = OnceLock::new();
/// How many pieces of work wait, and how many bytes they hold on to.
static WAITING: (Mutex<(usize, usize)>, Condvar) = (Mutex::new((0, 0)), Condvar::new());

fn one_done(size: usize) {
    let mut waiting = lock(&WAITING.0);
    waiting.0 = waiting.0.saturating_sub(1);
    waiting.1 = waiting.1.saturating_sub(size);
    if waiting.0 == 0 {
        WAITING.1.notify_all();
    }
}

/// Hands a piece of work to the Hatchling's thread. `size` is how many bytes it holds on to. Fast,
/// and never blocks: when too much waits, the work is dropped.
pub(crate) fn later(size: usize, job: impl FnOnce() + Send + 'static) {
    let work = WORK.get_or_init(|| {
        let (work, jobs) = sync_channel::<(Job, usize)>(MAX_WAITING_WORK);
        let _ = std::thread::Builder::new()
            .name("mindthedragons".to_string())
            .spawn(move || {
                for (job, size) in jobs {
                    // A problem in our code must never reach the customer's server.
                    guarded(job);
                    one_done(size);
                }
            });
        work
    });
    {
        let mut waiting = lock(&WAITING.0);
        if waiting.1 + size > MAX_WAITING_BYTES {
            return;
        }
        waiting.0 += 1;
        waiting.1 += size;
    }
    if work.try_send((Box::new(job), size)).is_err() {
        one_done(size);
    }
}

/// Waits until the work that waits is done.
fn drain_work() {
    let mut waiting = lock(&WAITING.0);
    while waiting.0 > 0 {
        waiting = WAITING
            .1
            .wait(waiting)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
    }
}

/// Sends what every recorder and every tracked server has noted, and waits until that is done
/// or the time is over. A server does not need it. Use it where the platform stops all work
/// once an answer is out, or before the program ends. It waits, so in async code call it from a
/// thread that may block.
pub fn flush(within: Duration) {
    let (done, finished) = sync_channel::<()>(1);
    let started = std::thread::Builder::new()
        .name("mindthedragons-flush".to_string())
        .spawn(move || {
            guarded(|| {
                drain_work();
                for recorder in all_recorders() {
                    recorder.flush();
                }
            });
            let _ = done.send(());
        });
    if started.is_ok() {
        let _ = finished.recv_timeout(within);
    }
}

// ---- The one line ----

pub(crate) static TRACKED: Mutex<Option<HashMap<String, Arc<Inner>>>> = Mutex::new(None);

fn recorder_for(options: &Options) -> Arc<Inner> {
    let mut tracked = lock(&TRACKED);
    let id = format!("{}\n{}", options.endpoint, options.key);
    let recorder = tracked
        .get_or_insert_with(HashMap::new)
        .entry(id)
        .or_insert_with(|| {
            Recorder::with_clock(
                RecorderOptions {
                    key: options.key.clone(),
                    endpoint: options.endpoint.clone(),
                    tools: None,
                    id_secret: options.id_secret.clone(),
                    never_send_values: options.never_send_values,
                    never_send_real_ids: options.never_send_real_ids,
                    never_send_address: options.never_send_address,
                    timeout: options.timeout,
                },
                Box::new(crate::recorder::clock),
            )
            .inner
        })
        .clone();
    recorder.restrict(
        options.never_send_values,
        options.never_send_real_ids,
        options.never_send_address,
    );
    recorder
}

/// Where the switches are remembered. Tests put it elsewhere.
pub(crate) static MEMORY_FOLDER: Mutex<Option<PathBuf>> = Mutex::new(None);

/// What the one line needs for one server, however that server is reached.
pub(crate) struct Core {
    pub(crate) options: Options,
    pub(crate) recorder: Arc<Inner>,
    pub(crate) tools: KnownTools,
    /// Says whether the customer's code allows the switches that change what agents see.
    pub(crate) switches: bool,
}

impl Core {
    pub(crate) fn new(options: Options) -> Arc<Core> {
        let recorder = recorder_for(&options);
        let switches = options.allow_app_switches && !options.never_send_values;
        let mut given = options
            .tools
            .as_deref()
            .and_then(|text| Json::read(text.as_bytes()))
            .and_then(|tools| tools.list().cloned());
        if switches {
            given = given.map(|tools| own_tools(&tools));
        }
        let tools = KnownTools::new(&recorder, given.as_deref());
        if switches {
            // What an earlier start of this server knew about the switches is read at once.
            let folder = lock(&MEMORY_FOLDER).clone().or_else(memory_folder);
            recorder.use_memory(folder, &options.endpoint);
        }
        let core = Arc::new(Core {
            options,
            recorder,
            tools,
            switches,
        });
        // A server that allows the switches asks at once what is turned on, on the Hatchling's
        // thread, so that it knows before an AI app asks for the list of tools.
        core.hear();
        core
    }

    /// Has the ingest service asked, on the Hatchling's thread, what is turned on in the app.
    /// The recorder asks only when it has not heard or asked for a while. Nothing waits for it.
    pub(crate) fn hear(&self) {
        guarded(|| {
            if self.switches && self.recorder.refresh_is_due() {
                let recorder = self.recorder.clone();
                later(0, move || recorder.refresh());
            }
        });
    }

    /// Records one call or one report, on the Hatchling's thread. Returns whether anything was noted.
    pub(crate) fn finish(
        &self,
        mut seen: CallSeen,
        taken: Option<Taken>,
        told: Option<Report>,
    ) -> bool {
        if let Some(told) = told {
            // The agent got the answer of an added tool. What it reported says who sent it, the way a call does.
            let (client, chat, chat_source) = sent_by(&seen.params, &seen.client);
            let facts = Facts {
                time: Some(seen.called_at),
                user_agent: seen.user_agent,
                identity: seen.identity,
                vendor_client: seen.vendor_client,
                client,
                chat,
                chat_source,
                switches: true,
                model_text: model_said(&seen.params, taken.and_then(|taken| taken.model)),
                ..Default::default()
            };
            self.recorder.report(&told.text, &told.kind, facts);
            return true;
        }
        seen.switches = self.switches;
        seen.taken = taken;
        record_call(&self.recorder, &self.tools, &self.options, seen)
    }
}

// ---- Who a call is for ----

/// What a server's own code noted with `identify` for the request that is under way.
#[derive(Clone, Default)]
pub(crate) struct Note(pub(crate) Arc<Mutex<Option<Identity>>>);

impl Note {
    pub(crate) fn add(&self, identity: &Identity) {
        let mut noted = lock(&self.0);
        *noted = crate::recorder::merged(noted.take(), Some(identity));
    }

    pub(crate) fn read(&self) -> Option<Identity> {
        lock(&self.0).clone()
    }
}

static IDENTIFIER: Mutex<Option<SyncSender<Job>>> = Mutex::new(None);

/// Asks the customer's `identify` who a call is for. It runs after the answer has gone out, on
/// a thread kept for it. A setting that panics, or takes too long, says nothing.
pub(crate) fn who_is(
    options: &Options,
    ask: impl FnOnce(&(dyn Fn(&Seen<'_>) -> Option<Identity> + Send + Sync)) -> Option<Identity>
        + Send
        + 'static,
) -> Option<Identity> {
    let identify = options.identify.clone()?;
    let (said, heard) = sync_channel::<Option<Identity>>(1);
    let job: Job = Box::new(move || {
        let who = guarded(|| ask(identify.as_ref())).flatten();
        let _ = said.send(who);
    });
    let mut identifier = lock(&IDENTIFIER);
    let sender = match identifier.as_ref() {
        Some(sender) => sender.clone(),
        None => {
            let (sender, jobs) = sync_channel::<Job>(1);
            std::thread::Builder::new()
                .name("mindthedragons-identify".to_string())
                .spawn(move || {
                    for job in jobs {
                        job();
                    }
                })
                .ok()?;
            *identifier = Some(sender.clone());
            sender
        }
    };
    if sender.try_send(job).is_err() {
        // The thread is still busy with a setting that took too long. A new one is used from the next call on.
        *identifier = None;
        return None;
    }
    drop(identifier);
    match heard.recv_timeout(IDENTIFY_WITHIN) {
        Ok(who) => who,
        Err(_) => {
            *lock(&IDENTIFIER) = None;
            None
        }
    }
}

// ---- The AI app's name ----
//
// An AI app that speaks MCP 2025-11-25 says its name once, when it connects. It is kept under
// the ID the server gave the connection, so that it is known for the calls on that connection.

#[derive(Default)]
struct Apps {
    names: HashMap<String, String>,
    order: VecDeque<String>,
}

static APPS: Mutex<Option<Apps>> = Mutex::new(None);

pub(crate) fn remember_app(asked: &[Json], session: &str) {
    if session.is_empty() {
        return;
    }
    for message in asked
        .iter()
        .filter(|message| message.text_at("method") == Some("initialize"))
    {
        let Some(name) = message
            .object_at("params")
            .and_then(|params| params.object_at("clientInfo"))
            .and_then(|info| info.text_at("name"))
        else {
            continue;
        };
        let mut apps = lock(&APPS);
        let apps = apps.get_or_insert_with(Apps::default);
        if apps
            .names
            .insert(session.to_string(), cut_bytes(name, 200).to_string())
            .is_none()
        {
            apps.order.push_back(session.to_string());
        }
        while apps.order.len() > MAX_REMEMBERED_APPS {
            if let Some(oldest) = apps.order.pop_front() {
                apps.names.remove(&oldest);
            }
        }
    }
}

pub(crate) fn remembered_app(session: &str) -> String {
    if session.is_empty() {
        return String::new();
    }
    lock(&APPS)
        .as_ref()
        .and_then(|apps| apps.names.get(cut_bytes(session, 200)).cloned())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::{drain_work, later, MAX_WAITING_BYTES};
    use crate::recorder::lock;
    use std::sync::mpsc::channel;
    use std::sync::{Arc, Mutex};

    #[test]
    fn work_that_holds_too_many_bytes_is_dropped() {
        // Other tests use the same thread, so what is asked here is little less than the limit.
        let part = MAX_WAITING_BYTES - 1024 * 1024;
        drain_work();
        let ran = Arc::new(Mutex::new(Vec::new()));
        let note = |number: i32| {
            let ran = ran.clone();
            move || lock(&ran).push(number)
        };
        let (go, wait) = channel::<()>();
        later(part, move || {
            let _ = wait.recv();
        });
        later(part, note(1));
        go.send(()).expect("the thread waits");
        drain_work();
        later(part, note(2));
        drain_work();
        assert_eq!(*lock(&ran), [2]);
    }
}
