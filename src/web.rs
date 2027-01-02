//! The one line for a server on the web.
//!
//! [`track`] wraps the service that answers MCP requests, and [`layer`] does the same as a
//! `tower` layer. They work with any service that takes an `http::Request` and gives an
//! `http::Response`: the official `rmcp` package's `StreamableHttpService`, an `axum` router, a
//! `hyper` service, or a server written by hand.
//!
//! While a call is under way the Hatchling only keeps a copy of what goes by. Everything else
//! happens afterwards, on a thread of its own.

use std::collections::VecDeque;
use std::future::{poll_fn, Future};
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::{Buf, Bytes};
use http::header::{ACCEPT, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, HOST, USER_AGENT};
use http::{HeaderMap, Method, Request, Response, StatusCode};
use http_body::{Body, Frame, SizeHint};

use crate::json::{cut_bytes, Json};
use crate::observe::{has_answer, id_key, read_events, read_messages, CallSeen};
use crate::recorder::{clock, guarded, lock, merged, Identity, SwitchesOn};
use crate::switches::Asked;
use crate::track::{later, remember_app, remembered_app, who_is, Core, Note, Options, Seen};

/// A request larger than this is not recorded. An answer is read up to this size.
const MAX_REQUEST_BYTES: usize = 256 * 1024;
const MAX_WATCHED_ANSWER: usize = 2 * 1024 * 1024;
/// With the switches allowed, a request up to this size is read before the server runs. A larger one is passed on as it arrived.
const MAX_SWITCH_REQUEST: usize = 1024 * 1024;

/// Wraps the service that answers MCP requests, and hands back a service that behaves exactly
/// like it. Wrap the MCP service itself, inside your own sign-in layer, so that `identify` is
/// given the request your sign-in already looked at.
///
/// With no key the service it hands back only passes everything on.
pub fn track<S>(service: S, options: Options) -> Tracked<S> {
    Tracked {
        inner: service,
        core: core_for(options),
    }
}

/// The same as [`track`], as a layer: `router.layer(mindthedragons::layer(options))`.
pub fn layer(options: Options) -> TrackLayer {
    TrackLayer {
        core: core_for(options),
    }
}

fn core_for(options: Options) -> Option<Arc<Core>> {
    guarded(|| options.ready().map(Core::new)).flatten()
}

/// Says who the call under way is for, from inside a tool: give it the extensions of the
/// request the call arrived in. With the official `rmcp` package a tool gets them with
/// `Extension(parts): Extension<http::request::Parts>`, as `&parts.extensions`. It only notes
/// the IDs in memory. It adds no waiting and never panics. It adds to what the `identify`
/// setting says, and wins where both name the same ID. Where the request did not pass through
/// the Hatchling, it does nothing.
pub fn identify(extensions: &http::Extensions, identity: Identity) {
    guarded(|| {
        if let Some(note) = extensions.get::<Note>() {
            note.add(&identity);
        }
    });
}

/// The layer [`layer`] hands back.
#[derive(Clone)]
pub struct TrackLayer {
    core: Option<Arc<Core>>,
}

impl<S> tower_layer::Layer<S> for TrackLayer {
    type Service = Tracked<S>;

    fn layer(&self, inner: S) -> Tracked<S> {
        Tracked {
            inner,
            core: self.core.clone(),
        }
    }
}

/// The service [`track`] hands back.
#[derive(Clone)]
pub struct Tracked<S> {
    inner: S,
    core: Option<Arc<Core>>,
}

impl<S> Tracked<S> {
    /// The service that was wrapped.
    pub fn get_ref(&self) -> &S {
        &self.inner
    }
}

fn header(headers: &HeaderMap, name: impl http::header::AsHeaderName) -> &str {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
}

fn watched(core: &Core, method: &Method, path: &str, headers: &HeaderMap) -> bool {
    if method != Method::POST
        || !header(headers, CONTENT_TYPE)
            .to_ascii_lowercase()
            .contains("application/json")
    {
        return false;
    }
    if let Some(only) = &core.options.path {
        return path == only;
    }
    path.trim_end_matches('/').ends_with("/mcp")
        || headers.contains_key("mcp-method")
        || headers.contains_key("mcp-protocol-version")
        || headers.contains_key("mcp-session-id")
        || header(headers, ACCEPT)
            .to_ascii_lowercase()
            .contains("text/event-stream")
}

impl<S, B, RB> tower_service::Service<Request<B>> for Tracked<S>
where
    S: tower_service::Service<Request<RequestBody<B>>, Response = Response<RB>>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Send,
    RB: Body + Send + 'static,
    RB::Data: Send,
    RB::Error: Send,
{
    type Response = Response<ResponseBody<RB>>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        // The service that was asked whether it is ready is the one that is called.
        let ready = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, ready);
        let (mut parts, body) = request.into_parts();
        let seen = self.core.as_ref().and_then(|core| {
            // Whatever goes wrong here, the server gets the request as it arrived.
            guarded(|| {
                watched(core, &parts.method, parts.uri.path(), &parts.headers)
                    .then(|| Exchange::new(core.clone(), &mut parts))
            })
            .flatten()
        });
        let Some(seen) = seen else {
            return Box::pin(async move {
                let response = inner
                    .call(Request::from_parts(parts, RequestBody::passing(body, None)))
                    .await?;
                Ok(response.map(|body| ResponseBody::passing(body, None)))
            });
        };
        Box::pin(async move {
            let body = if seen.core.switches {
                seen.core.hear();
                prepare(&seen, &mut parts, body).await
            } else {
                RequestBody::passing(body, Some(seen.clone()))
            };
            // The server runs exactly as it would without us. If it fails, its failure passes through untouched.
            let response = inner.call(Request::from_parts(parts, body)).await?;
            let (mut head, body) = response.into_parts();
            let stream = header(&head.headers, CONTENT_TYPE)
                .to_ascii_lowercase()
                .contains("text/event-stream");
            let encoding = header(&head.headers, CONTENT_ENCODING)
                .trim()
                .to_ascii_lowercase();
            let packed = !encoding.is_empty() && encoding != "identity";
            seen.answered(
                head.status.as_u16(),
                stream,
                packed,
                header(&head.headers, "mcp-session-id"),
            );
            // An answer is only ever changed when the server sent it as plain JSON or as a stream,
            // not packed, and with a status that says the request itself was taken: 200, or the
            // 400 or 404 some servers give a call to a tool they do not have. Anything else goes
            // out as it is.
            let taken = head.status == StatusCode::OK
                || (!stream
                    && matches!(head.status, StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND));
            let noted = seen
                .switched()
                .filter(|noted| !packed && taken && noted.waits(seen.core.recorder.listed()));
            let body = match noted {
                Some(noted) if stream => {
                    // An event can go out longer or shorter than the server wrote it.
                    head.headers.remove(CONTENT_LENGTH);
                    ResponseBody::events(body, seen, noted)
                }
                Some(noted) => held_whole(&seen, &noted, &mut head, body).await,
                None => ResponseBody::passing(body, Some(seen)),
            };
            Ok(Response::from_parts(head, body))
        })
    }
}

/// Reads the request before the server runs, with the switches allowed, so that what a switch
/// added to a call can be taken out of it. The server reads the request too, so this adds no
/// waiting. A request that is too large to read is handed on as it arrived.
async fn prepare<B>(
    seen: &Arc<Exchange>,
    parts: &mut http::request::Parts,
    body: B,
) -> RequestBody<B>
where
    B: Body,
{
    let mut rest = Box::pin(body);
    let mut read = Vec::new();
    let (mut ended, mut other, mut failed) = (false, None, None);
    while read.len() <= MAX_SWITCH_REQUEST {
        match poll_fn(|context| rest.as_mut().poll_frame(context)).await {
            None => {
                ended = true;
                break;
            }
            Some(Ok(frame)) => match frame.into_data() {
                Ok(mut data) => {
                    while data.has_remaining() {
                        let piece = data.chunk();
                        let count = piece.len();
                        read.extend_from_slice(piece);
                        data.advance(count);
                    }
                }
                Err(frame) => {
                    // What follows the body, such as trailers, is handed on after it.
                    other = Some(frame.map_data(|mut data| data.copy_to_bytes(data.remaining())));
                    break;
                }
            },
            Some(Err(problem)) => {
                failed = Some(problem);
                break;
            }
        }
    }
    let mut first = Bytes::from(read);
    if first.len() > MAX_SWITCH_REQUEST || failed.is_some() {
        lock(&seen.state).too_large = true;
    } else {
        let prepared = guarded(|| crate::switches::prepare(&first, &seen.core.tools));
        let mut state = lock(&seen.state);
        if let Some(prepared) = prepared {
            state.switched = prepared.noted;
            if let Some(next) = prepared.changed {
                if next.len() != first.len() && parts.headers.contains_key(CONTENT_LENGTH) {
                    parts
                        .headers
                        .insert(CONTENT_LENGTH, http::HeaderValue::from(next.len()));
                }
                first = Bytes::from(next);
            }
        }
        if first.len() > MAX_REQUEST_BYTES {
            state.too_large = true;
        } else {
            state.asked = first.to_vec();
        }
    }
    RequestBody {
        first: Some(first),
        other,
        failed,
        rest: (!ended).then_some(rest),
        seen: None,
    }
}

/// Holds back an answer that is not a stream until it is whole, and sends it as the server
/// wrote it, unless it holds the answer to a request for the list of tools or the server's
/// introduction, or to a call to an added tool.
async fn held_whole<RB>(
    seen: &Arc<Exchange>,
    noted: &Arc<Asked>,
    head: &mut http::response::Parts,
    body: RB,
) -> ResponseBody<RB>
where
    RB: Body,
{
    let mut rest = Box::pin(body);
    let mut held = Vec::new();
    let (mut ended, mut other, mut failed) = (false, None, None);
    while held.len() <= MAX_WATCHED_ANSWER {
        match poll_fn(|context| rest.as_mut().poll_frame(context)).await {
            None => {
                ended = true;
                break;
            }
            Some(Ok(frame)) => match frame.into_data() {
                Ok(mut data) => {
                    while data.has_remaining() {
                        let piece = data.chunk();
                        let count = piece.len();
                        held.extend_from_slice(piece);
                        data.advance(count);
                    }
                }
                Err(frame) => {
                    other = Some(frame.map_data(|mut data| data.copy_to_bytes(data.remaining())));
                    ended = true;
                    break;
                }
            },
            Some(Err(problem)) => {
                failed = Some(problem);
                break;
            }
        }
    }
    seen.gave(&held);
    let mut out = None;
    if ended && failed.is_none() {
        out = guarded(|| {
            let text = held.trim_ascii();
            if text.is_empty()
                || !header(&head.headers, CONTENT_TYPE)
                    .to_ascii_lowercase()
                    .contains("json")
            {
                return None;
            }
            // A server that refused the request lists nothing. Only the refusal of a call to an added tool is looked at.
            let on = if head.status == StatusCode::OK {
                seen.core.recorder.listed()
            } else {
                SwitchesOn::default()
            };
            let recorder = &seen.core.recorder;
            noted.adjust(text, on, &seen.core.tools, &|kind| recorder.known_off(kind))
        })
        .flatten();
    }
    if let Some(next) = out {
        if head.headers.contains_key(CONTENT_LENGTH) {
            head.headers
                .insert(CONTENT_LENGTH, http::HeaderValue::from(next.len()));
        }
        // The agent gets the answer of the added tool, so the request counts as taken.
        head.status = StatusCode::OK;
        held = next;
    }
    let mut ready = VecDeque::new();
    if !held.is_empty() {
        ready.push_back(Bytes::from(held));
    }
    ResponseBody {
        ready,
        other,
        failed,
        rest: (!ended).then_some(rest),
        seen: Some(seen.clone()),
        copied: true,
        events: None,
        finished: false,
    }
}

/// The body of a request, as the tracked service is given it. It gives what the request's own
/// body gives.
pub struct RequestBody<B: Body> {
    /// What was read before the server ran, to be handed over first.
    first: Option<Bytes>,
    other: Option<Frame<Bytes>>,
    failed: Option<B::Error>,
    rest: Option<Pin<Box<B>>>,
    /// Where a copy of what goes by is kept.
    seen: Option<Arc<Exchange>>,
}

// Nothing in it is pinned in place: the request's own body sits in a box.
impl<B: Body> Unpin for RequestBody<B> {}

impl<B: Body> RequestBody<B> {
    fn passing(body: B, seen: Option<Arc<Exchange>>) -> Self {
        RequestBody {
            first: None,
            other: None,
            failed: None,
            rest: Some(Box::pin(body)),
            seen,
        }
    }
}

impl<B: Body> Body for RequestBody<B> {
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
        let this = self.get_mut();
        if let Some(first) = this.first.take().filter(|first| !first.is_empty()) {
            return Poll::Ready(Some(Ok(Frame::data(first))));
        }
        if let Some(other) = this.other.take() {
            return Poll::Ready(Some(Ok(other)));
        }
        if let Some(problem) = this.failed.take() {
            this.rest = None;
            return Poll::Ready(Some(Err(problem)));
        }
        let Some(rest) = this.rest.as_mut() else {
            return Poll::Ready(None);
        };
        match rest.as_mut().poll_frame(context) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.rest = None;
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(problem))) => Poll::Ready(Some(Err(problem))),
            Poll::Ready(Some(Ok(frame))) => {
                let frame = frame.map_data(|mut data| data.copy_to_bytes(data.remaining()));
                if let (Some(seen), Some(data)) = (&this.seen, frame.data_ref()) {
                    seen.took(data);
                }
                Poll::Ready(Some(Ok(frame)))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.first.as_ref().is_none_or(Bytes::is_empty)
            && self.other.is_none()
            && self.failed.is_none()
            && self.rest.as_ref().is_none_or(|rest| rest.is_end_stream())
    }

    fn size_hint(&self) -> SizeHint {
        let first = self.first.as_ref().map_or(0, Bytes::len) as u64;
        let rest = self
            .rest
            .as_ref()
            .map(|rest| rest.size_hint())
            .unwrap_or_else(|| SizeHint::with_exact(0));
        let mut hint = SizeHint::new();
        hint.set_lower(rest.lower().saturating_add(first));
        if let Some(upper) = rest.upper() {
            hint.set_upper(upper.saturating_add(first));
        }
        hint
    }
}

/// An answer that goes out event by event, each one looked at as soon as it is complete.
struct Events {
    held: Vec<u8>,
    /// How much of what is held was already searched for the end of an event.
    searched: usize,
    noted: Arc<Asked>,
}

/// The body of an answer, as the tracked service hands it back. It gives what the server's own
/// body gives.
pub struct ResponseBody<RB: Body> {
    /// What is to go out next.
    ready: VecDeque<Bytes>,
    other: Option<Frame<Bytes>>,
    failed: Option<RB::Error>,
    rest: Option<Pin<Box<RB>>>,
    seen: Option<Arc<Exchange>>,
    /// The copy of what goes by was already made.
    copied: bool,
    events: Option<Events>,
    finished: bool,
}

// Nothing in it is pinned in place: the server's own body sits in a box.
impl<RB: Body> Unpin for ResponseBody<RB> {}

impl<RB: Body> ResponseBody<RB> {
    fn passing(body: RB, seen: Option<Arc<Exchange>>) -> Self {
        ResponseBody {
            ready: VecDeque::new(),
            other: None,
            failed: None,
            rest: Some(Box::pin(body)),
            seen,
            copied: false,
            events: None,
            finished: false,
        }
    }

    fn events(body: RB, seen: Arc<Exchange>, noted: Arc<Asked>) -> Self {
        let mut body = ResponseBody::passing(body, Some(seen));
        body.events = Some(Events {
            held: Vec::new(),
            searched: 0,
            noted,
        });
        body
    }

    /// Keeps a piece of a stream that is looked at before it goes out. Each event goes out as
    /// soon as it is complete: byte for byte as the server wrote it, unless it is the answer to
    /// a request for the list of tools or the server's introduction, or to a call to an added tool.
    fn hold(&mut self, piece: &[u8]) {
        let (Some(events), Some(seen)) = (self.events.as_mut(), self.seen.as_ref()) else {
            self.ready.push_back(Bytes::copy_from_slice(piece));
            return;
        };
        events.held.extend_from_slice(piece);
        let mut release = events.held.len() > MAX_WATCHED_ANSWER;
        while !release {
            let Some(end) = event_end_in(&events.held, events.searched) else {
                // What was searched is not searched again. The end of an event has four signs at most.
                events.searched = events.held.len().saturating_sub(3);
                break;
            };
            events.searched = 0;
            let event: Vec<u8> = events.held.drain(..end).collect();
            let adjusted = guarded(|| adjust_event(&event, &events.noted, seen)).flatten();
            self.ready.push_back(Bytes::from(adjusted.unwrap_or(event)));
            release = events.noted.done();
        }
        if release {
            self.release();
        }
    }

    /// Sends what is held as the server wrote it, and stops holding.
    fn release(&mut self) {
        if let Some(events) = self.events.take() {
            if !events.held.is_empty() {
                self.ready.push_back(Bytes::from(events.held));
            }
        }
    }

    fn finish(&mut self) {
        if !std::mem::replace(&mut self.finished, true) {
            if let Some(seen) = self.seen.take() {
                seen.done();
            }
        }
    }
}

impl<RB: Body> Body for ResponseBody<RB> {
    type Data = Bytes;
    type Error = RB::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, RB::Error>>> {
        let this = self.get_mut();
        loop {
            if let Some(piece) = this.ready.pop_front() {
                return Poll::Ready(Some(Ok(Frame::data(piece))));
            }
            if let Some(other) = this.other.take() {
                return Poll::Ready(Some(Ok(other)));
            }
            if let Some(problem) = this.failed.take() {
                this.rest = None;
                this.finish();
                return Poll::Ready(Some(Err(problem)));
            }
            let Some(rest) = this.rest.as_mut() else {
                this.finish();
                return Poll::Ready(None);
            };
            match rest.as_mut().poll_frame(context) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.rest = None;
                    // What is left of a stream is an event that never ended. It goes out as it is.
                    this.release();
                }
                Poll::Ready(Some(Err(problem))) => {
                    this.release();
                    this.failed = Some(problem);
                }
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(mut data) => {
                        let piece = data.copy_to_bytes(data.remaining());
                        if let Some(seen) = this.seen.as_ref().filter(|_| !this.copied) {
                            seen.gave(&piece);
                        }
                        if this.events.is_some() {
                            this.hold(&piece);
                        } else if !piece.is_empty() {
                            this.ready.push_back(piece);
                        }
                    }
                    Err(frame) => {
                        this.release();
                        this.other =
                            Some(frame.map_data(|mut data| data.copy_to_bytes(data.remaining())));
                    }
                },
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.ready.is_empty()
            && self.other.is_none()
            && self.failed.is_none()
            && self.rest.as_ref().is_none_or(|rest| {
                rest.is_end_stream()
                    && self
                        .events
                        .as_ref()
                        .is_none_or(|events| events.held.is_empty())
            })
    }

    fn size_hint(&self) -> SizeHint {
        // An answer that is looked at before it goes out may change its size.
        if self.events.is_some() {
            return SizeHint::new();
        }
        let ready: u64 = self.ready.iter().map(|piece| piece.len() as u64).sum();
        let rest = self
            .rest
            .as_ref()
            .map(|rest| rest.size_hint())
            .unwrap_or_else(|| SizeHint::with_exact(0));
        let mut hint = SizeHint::new();
        hint.set_lower(rest.lower().saturating_add(ready));
        if let Some(upper) = rest.upper() {
            hint.set_upper(upper.saturating_add(ready));
        }
        hint
    }
}

impl<RB: Body> Drop for ResponseBody<RB> {
    fn drop(&mut self) {
        // An answer that was not read to its end, for example because the AI app went away, is still looked at.
        self.finish();
    }
}

/// Gives one event of a stream as it goes out when it differs from what the server wrote.
fn adjust_event(event: &[u8], noted: &Asked, seen: &Exchange) -> Option<Vec<u8>> {
    let text = std::str::from_utf8(event).ok()?;
    let ending = if text.contains("\r\n") {
        "\r\n"
    } else if text.contains('\r') {
        "\r"
    } else {
        "\n"
    };
    let plain = text.replace("\r\n", "\n").replace('\r', "\n");
    let lines: Vec<&str> = plain.split('\n').collect();
    let data: Vec<&str> = lines
        .iter()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(|rest| rest.strip_prefix(' ').unwrap_or(rest))
        .collect();
    if data.is_empty() {
        return None;
    }
    let recorder = &seen.core.recorder;
    let next = noted.adjust(
        data.join("\n").as_bytes(),
        recorder.listed(),
        &seen.core.tools,
        &|kind| recorder.known_off(kind),
    )?;
    let next = String::from_utf8(next).ok()?;
    let mut written: Vec<String> = Vec::new();
    let mut placed = false;
    for line in lines {
        if !line.starts_with("data:") {
            written.push(line.to_string());
        } else if !std::mem::replace(&mut placed, true) {
            written.push(format!("data: {next}"));
        }
    }
    Some(written.join(ending).into_bytes())
}

/// Says where the first event of an event stream ends: just after its empty line. `None` when it
/// has not all arrived. It looks from `at` on.
fn event_end_in(text: &[u8], mut at: usize) -> Option<usize> {
    while at < text.len() {
        let sign = text[at];
        if sign != b'\n' && sign != b'\r' {
            at += 1;
            continue;
        }
        // The end of a line: a line feed, a carriage return, or the two together.
        let mut next = at + 1;
        if sign == b'\r' && *text.get(next)? == b'\n' {
            next += 1;
        }
        match *text.get(next)? {
            b'\n' => return Some(next + 1),
            b'\r' => {
                return Some(if *text.get(next + 1)? == b'\n' {
                    next + 2
                } else {
                    next + 1
                })
            }
            _ => at = next,
        }
    }
    None
}

#[derive(Default)]
struct Seeing {
    asked: Vec<u8>,
    too_large: bool,
    status: u16,
    stream: bool,
    /// The server packed the answer (gzip, for example). Its bytes are passed on and not looked at.
    packed: bool,
    session: String,
    answered: Vec<u8>,
    answered_full: bool,
    recorded: bool,
    /// What the switches noted about the request.
    switched: Option<Arc<Asked>>,
}

/// One HTTP request and its answer, as they went by.
struct Exchange {
    core: Arc<Core>,
    started: Instant,
    called_at: i64,
    user_agent: String,
    vendor_client: String,
    session: String,
    address: String,
    /// The request without its body, for the `identify` setting.
    request: Mutex<Option<http::request::Parts>>,
    note: Note,
    state: Mutex<Seeing>,
}

impl Exchange {
    fn new(core: Arc<Core>, parts: &mut http::request::Parts) -> Arc<Exchange> {
        let note = Note::default();
        parts.extensions.insert(note.clone());
        let headers = &parts.headers;
        let scheme = parts
            .uri
            .scheme_str()
            .or_else(|| {
                header(headers, "x-forwarded-proto")
                    .split(',')
                    .next()
                    .map(str::trim)
                    .filter(|scheme| !scheme.is_empty())
            })
            .unwrap_or("http")
            .to_ascii_lowercase();
        let host = Some(header(headers, HOST))
            .filter(|host| !host.is_empty())
            .or_else(|| parts.uri.authority().map(http::uri::Authority::as_str))
            .unwrap_or("");
        let address = if host.is_empty() {
            String::new()
        } else {
            format!("{scheme}://{host}{}", parts.uri.path())
        };
        Arc::new(Exchange {
            started: Instant::now(),
            called_at: clock(),
            user_agent: header(headers, USER_AGENT).to_string(),
            vendor_client: header(headers, "x-anthropic-client").to_string(),
            session: header(headers, "mcp-session-id").to_string(),
            address,
            request: Mutex::new(core.options.identify.is_some().then(|| parts.clone())),
            note,
            state: Mutex::new(Seeing::default()),
            core,
        })
    }

    fn switched(&self) -> Option<Arc<Asked>> {
        lock(&self.state).switched.clone()
    }

    /// Keeps a copy of a piece of the request as the server reads it.
    fn took(&self, piece: &[u8]) {
        let mut state = lock(&self.state);
        if state.too_large {
            return;
        }
        if state.asked.len() + piece.len() > MAX_REQUEST_BYTES {
            state.too_large = true;
            state.asked = Vec::new();
            return;
        }
        state.asked.extend_from_slice(piece);
    }

    fn answered(&self, status: u16, stream: bool, packed: bool, session: &str) {
        let mut state = lock(&self.state);
        state.status = status;
        state.stream = stream;
        state.packed = packed;
        state.session = cut_bytes(session, 200).to_string();
    }

    /// Keeps a copy of a piece of the answer as the server wrote it.
    fn gave(self: &Arc<Self>, piece: &[u8]) {
        let look = {
            let mut state = lock(&self.state);
            if state.recorded || state.too_large || state.packed {
                return;
            }
            if !state.answered_full {
                if state.answered.len() + piece.len() > MAX_WATCHED_ANSWER {
                    state.answered_full = true;
                } else {
                    state.answered.extend_from_slice(piece);
                }
            }
            // A server may keep a streamed answer open after the result has been sent. The call
            // is over when the result arrives, so a piece of the stream that can hold a result
            // is looked at then.
            state.stream && (contains(piece, b"\"result\"") || contains(piece, b"\"error\""))
        };
        if look {
            let (seen, finished) = (self.clone(), Instant::now());
            later(self.size(), move || seen.look(finished, false));
        }
    }

    /// How many bytes are kept of the request and the answer.
    fn size(&self) -> usize {
        let state = lock(&self.state);
        state.asked.len() + state.answered.len()
    }

    fn done(self: Arc<Self>) {
        let finished = Instant::now();
        later(self.size(), move || self.look(finished, true));
    }

    /// Runs on the Hatchling's thread.
    fn look(&self, finished: Instant, last: bool) {
        // Only a copy of what went by is taken while the server may still be writing.
        let (asked_bytes, answered_bytes, status, stream, session, switched) = {
            let state = lock(&self.state);
            if state.recorded || state.too_large {
                return;
            }
            (
                state.asked.clone(),
                state.answered.clone(),
                if state.status == 0 { 200 } else { state.status },
                state.stream,
                state.session.clone(),
                state.switched.clone(),
            )
        };
        // Marks the exchange as dealt with. False when another look got there first.
        let settle = || !std::mem::replace(&mut lock(&self.state).recorded, true);

        let asked = read_messages(&asked_bytes);
        remember_app(&asked, &session);
        let sent: Vec<&Json> = asked
            .iter()
            .filter(|message| {
                matches!(message.text_at("method"), Some("tools/call" | "tools/list"))
                    && message.get("id").is_some_and(|id| !id.is_null())
            })
            .collect();
        // Not a request we record, or the server refused it before any tool ran (for example, no sign-in).
        if sent.is_empty() || status == 401 || status == 403 {
            settle();
            return;
        }
        let answers = if stream {
            let mut text = String::from_utf8_lossy(&answered_bytes).into_owned();
            if last {
                text.push_str("\n\n");
            }
            read_events(&text)
        } else if last {
            read_messages(&answered_bytes)
        } else {
            Vec::new()
        };
        let answer_to = |message: &Json| {
            let key = id_key(message.get("id"));
            answers.iter().find(|answer| {
                has_answer(answer) && !key.is_empty() && id_key(answer.get("id")) == key
            })
        };
        if (!last && sent.iter().any(|message| answer_to(message).is_none())) || !settle() {
            return;
        }
        // The server refused the request itself, with an HTTP status from 400 to 499. Then no
        // tool ran. Only a message that still got an answer with its own id counts.
        let calls: Vec<&Json> = sent
            .into_iter()
            .filter(|message| !(400..500).contains(&status) || answer_to(message).is_some())
            .collect();
        if calls.is_empty() {
            return;
        }
        let client = remembered_app(&self.session);
        let mut identity = None;
        if calls
            .iter()
            .any(|message| message.text_at("method") == Some("tools/call"))
        {
            // What the setting says, then what the tool's own code noted. The note wins.
            let request = lock(&self.request).take();
            let said = who_is(&self.core.options, move |identify| {
                identify(&Seen {
                    request: request.as_ref(),
                    life: PhantomData,
                })
            });
            identity = merged(said, self.note.read().as_ref());
        }
        let took = finished.saturating_duration_since(self.started);
        let mut recorded = false;
        for message in calls {
            let answer = answer_to(message);
            let params = message
                .object_at("params")
                .cloned()
                .unwrap_or(Json::Object(Vec::new()));
            let result = answer
                .and_then(|answer| answer.object_at("result"))
                .cloned();
            if message.text_at("method") == Some("tools/list") {
                if let Some(result) = &result {
                    self.core.tools.learn(&self.core.recorder, &params, result);
                }
                continue;
            }
            let (taken, told) = switched.as_ref().map_or((None, None), |noted| {
                noted.about(&id_key(message.get("id")))
            });
            let seen = CallSeen {
                params,
                result,
                rpc_error: answer.and_then(|answer| answer.object_at("error")).cloned(),
                duration_ms: i64::try_from((took.as_micros() + 500) / 1000).unwrap_or(i64::MAX),
                called_at: self.called_at,
                user_agent: self.user_agent.clone(),
                vendor_client: self.vendor_client.clone(),
                server_address: self.address.clone(),
                client: client.clone(),
                identity: identity.clone(),
                ..Default::default()
            };
            if self.core.finish(seen, taken, told) {
                recorded = true;
            }
        }
        if recorded {
            self.core.recorder.send_soon();
        }
    }
}

fn contains(text: &[u8], part: &[u8]) -> bool {
    text.windows(part.len()).any(|window| window == part)
}
