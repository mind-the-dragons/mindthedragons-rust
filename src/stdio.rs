//! The one line for a server that is not reached over HTTP: one that talks over standard input
//! and output, or over any other pair of a reader and a writer.
//!
//! MCP writes one message on each line there. The reader and the writer that [`track_stdio`]
//! hands back pass every line on as it is, and keep a copy of what went by. With the switches
//! allowed, a line that holds something of ours is written out again without it.

use std::collections::HashMap;
use std::io;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::json::Json;
use crate::observe::{has_answer, id_key, read_messages, CallSeen};
use crate::recorder::{clock, guarded, lock};
use crate::switches::Asked;
use crate::track::{later, who_is, Core, Options, Seen};

/// A line longer than this is passed on and not looked at.
const MAX_STDIO_LINE: usize = 1024 * 1024;
/// How much is read from the real reader at a time.
const READ_AT_A_TIME: usize = 8 * 1024;
/// Past that many calls without an answer, the calls that wait are forgotten.
const MAX_WAITING_CALLS: usize = 1000;

/// Wraps the reader a server gets its messages from and the writer it answers on, and hands
/// back a pair that behaves exactly like them. Give the pair to your MCP package in the place of
/// standard input and output.
///
/// The pair works with `std::io::Read` and `std::io::Write`, and, with the feature "tokio",
/// with `tokio::io::AsyncRead` and `tokio::io::AsyncWrite`.
///
/// A server over standard input and output has no HTTP request: the `identify` setting is given
/// a [`Seen`] without one. With no key or no endpoint the pair only passes everything on.
pub fn track_stdio<R, W>(
    reader: R,
    writer: W,
    options: Options,
) -> (TrackedReader<R>, TrackedWriter<W>) {
    let session = guarded(|| {
        options.usable().then(|| {
            Arc::new(Session {
                core: Core::new(options),
                held: Mutex::new(Vec::new()),
                seen: Mutex::new(Calls::default()),
            })
        })
    })
    .flatten();
    (
        TrackedReader {
            from: reader,
            session: session.clone(),
            pending: Vec::new(),
            ready: Vec::new(),
            given: 0,
            overlong: false,
            ended: false,
            scratch: Vec::new(),
        },
        TrackedWriter {
            to: writer,
            session,
            partial: Vec::new(),
            out: Vec::new(),
            sent: 0,
        },
    )
}

/// One request that waits for its answer.
struct Waiting {
    method: String,
    params: Json,
    started: Instant,
    called_at: i64,
    noted: Option<Arc<Asked>>,
}

/// The name the AI app gave when it connected, and the requests that wait for their answer, by
/// id. Both are only touched on the Hatchling's thread.
#[derive(Default)]
struct Calls {
    client: String,
    waiting: HashMap<String, Waiting>,
}

struct Session {
    core: Arc<Core>,
    /// What the switches noted about requests whose answer has to be looked at before it goes out.
    held: Mutex<Vec<Arc<Asked>>>,
    seen: Mutex<Calls>,
}

/// Where a line's text ends: before its line feed and carriage return.
fn text_end(line: &[u8]) -> usize {
    line.iter()
        .rposition(|byte| !matches!(byte, b'\r' | b'\n'))
        .map_or(0, |last| last + 1)
}

impl Session {
    /// Looks at one line the server is about to read. Gives the line to hand to the server when
    /// it differs from the one that arrived.
    fn took(self: &Arc<Self>, line: &[u8]) -> Option<Vec<u8>> {
        // Whatever goes wrong here, the server gets the line as it arrived.
        guarded(|| {
            if line.len() > MAX_STDIO_LINE {
                return None;
            }
            let (started, called_at) = (Instant::now(), clock());
            let end = text_end(line);
            let mut text = line[..end].to_vec();
            let mut out = None;
            let mut noted = None;
            if self.core.switches {
                self.core.hear();
                let prepared = crate::switches::prepare(&text, &self.core.tools);
                noted = prepared.noted;
                if let Some(next) = prepared.changed {
                    let mut changed = next.clone();
                    changed.extend_from_slice(&line[end..]);
                    out = Some(changed);
                    text = next;
                }
                if let Some(noted) = noted
                    .as_ref()
                    .filter(|noted| noted.waits(self.core.recorder.listed()))
                {
                    lock(&self.held).push(noted.clone());
                }
            }
            let session = self.clone();
            later(text.len(), move || {
                session.saw_request(&text, noted, started, called_at)
            });
            out
        })
        .flatten()
    }

    /// Runs on the Hatchling's thread.
    fn saw_request(
        &self,
        text: &[u8],
        noted: Option<Arc<Asked>>,
        started: Instant,
        called_at: i64,
    ) {
        let mut seen = lock(&self.seen);
        for message in read_messages(text) {
            let params = message
                .object_at("params")
                .cloned()
                .unwrap_or(Json::Object(Vec::new()));
            let method = message.text_at("method").unwrap_or("");
            if method == "initialize" {
                // The AI app says its name once, when it connects.
                if let Some(name) = params
                    .object_at("clientInfo")
                    .and_then(|info| info.text_at("name"))
                {
                    seen.client = name.to_string();
                }
                continue;
            }
            let key = id_key(message.get("id"));
            if key.is_empty() || !matches!(method, "tools/call" | "tools/list") {
                continue;
            }
            if seen.waiting.len() >= MAX_WAITING_CALLS {
                seen.waiting.clear();
            }
            seen.waiting.insert(
                key,
                Waiting {
                    method: method.to_string(),
                    params,
                    started,
                    called_at,
                    noted: noted.clone(),
                },
            );
        }
    }

    /// Looks at one line the server wrote. Gives the line to send when it differs from the one the server wrote.
    fn gave(self: &Arc<Self>, line: &[u8]) -> Option<Vec<u8>> {
        // Whatever goes wrong here, the AI app gets the line as the server wrote it.
        guarded(|| {
            let finished = Instant::now();
            let end = text_end(line);
            if end == 0 || line.len() > MAX_STDIO_LINE {
                return None;
            }
            // The line as the server wrote it is what is looked at afterwards.
            let kept = line[..end].to_vec();
            let mut out = None;
            let held = lock(&self.held).clone();
            if !held.is_empty() {
                let mut text = kept.clone();
                let recorder = &self.core.recorder;
                for noted in &held {
                    if let Some(next) =
                        noted.adjust(&text, recorder.listed(), &self.core.tools, &|kind| {
                            recorder.known_off(kind)
                        })
                    {
                        let mut changed = next.clone();
                        changed.extend_from_slice(&line[end..]);
                        out = Some(changed);
                        text = next;
                    }
                }
                // Requests that arrived in the meantime are kept.
                lock(&self.held).retain(|noted| !noted.done());
            }
            let session = self.clone();
            later(kept.len(), move || session.saw_answer(&kept, finished));
            out
        })
        .flatten()
    }

    /// Runs on the Hatchling's thread.
    fn saw_answer(&self, text: &[u8], finished: Instant) {
        let mut recorded = false;
        for answer in read_messages(text) {
            let key = id_key(answer.get("id"));
            if key.is_empty() || !has_answer(&answer) {
                continue;
            }
            let (request, client) = {
                let mut seen = lock(&self.seen);
                let Some(request) = seen.waiting.remove(&key) else {
                    continue;
                };
                (request, seen.client.clone())
            };
            let result = answer.object_at("result").cloned();
            if request.method == "tools/list" {
                if let Some(result) = &result {
                    self.core
                        .tools
                        .learn(&self.core.recorder, &request.params, result);
                }
                continue;
            }
            let (taken, told) = request
                .noted
                .as_ref()
                .map_or((None, None), |noted| noted.about(&key));
            let took = finished.saturating_duration_since(request.started);
            let seen = CallSeen {
                params: request.params,
                result,
                rpc_error: answer.object_at("error").cloned(),
                duration_ms: i64::try_from((took.as_micros() + 500) / 1000).unwrap_or(i64::MAX),
                called_at: request.called_at,
                client,
                identity: who_is(&self.core.options, |identify| identify(&no_request())),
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

fn no_request() -> Seen<'static> {
    Seen {
        #[cfg(feature = "tower")]
        request: None,
        life: PhantomData,
    }
}

/// The reader [`track_stdio`] hands back. It reads what the real reader gives, line by line.
pub struct TrackedReader<R> {
    from: R,
    session: Option<Arc<Session>>,
    /// What arrived and is not a whole line yet.
    pending: Vec<u8>,
    /// What the server may read, and how much of it was handed over.
    ready: Vec<u8>,
    given: usize,
    /// The line that is arriving is too long to look at.
    overlong: bool,
    ended: bool,
    scratch: Vec<u8>,
}

impl<R> TrackedReader<R> {
    /// Takes what the real reader gave. Nothing means it has ended.
    fn feed(&mut self, data: &[u8]) {
        let Some(session) = &self.session else { return };
        if data.is_empty() {
            self.ended = true;
            self.ready.append(&mut self.pending);
            return;
        }
        // What was kept before has no line ending in it.
        let mut searched = self.pending.len();
        self.pending.extend_from_slice(data);
        let mut from = 0;
        while let Some(found) = self.pending[searched..]
            .iter()
            .position(|byte| *byte == b'\n')
        {
            let end = searched + found + 1;
            let line = &self.pending[from..end];
            if std::mem::take(&mut self.overlong) {
                self.ready.extend_from_slice(line);
            } else {
                match session.took(line) {
                    Some(changed) => self.ready.extend_from_slice(&changed),
                    None => self.ready.extend_from_slice(line),
                }
            }
            (from, searched) = (end, end);
        }
        self.pending.drain(..from);
        if self.pending.len() > MAX_STDIO_LINE {
            // A line this long is not looked at. What has arrived of it is handed on, and so is the rest.
            self.ready.append(&mut self.pending);
            self.overlong = true;
        }
    }

    /// Hands over what is ready. Zero when nothing is.
    fn hand(&mut self, into: &mut [u8]) -> usize {
        let count = into.len().min(self.ready.len() - self.given);
        into[..count].copy_from_slice(&self.ready[self.given..self.given + count]);
        self.given += count;
        if self.given == self.ready.len() {
            self.ready.clear();
            self.given = 0;
        }
        count
    }

    /// The real reader.
    pub fn get_ref(&self) -> &R {
        &self.from
    }
}

impl<R: io::Read> io::Read for TrackedReader<R> {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        if self.session.is_none() {
            return self.from.read(into);
        }
        if into.is_empty() {
            return Ok(0);
        }
        loop {
            let count = self.hand(into);
            if count > 0 || self.ended {
                return Ok(count);
            }
            let mut scratch = std::mem::take(&mut self.scratch);
            scratch.resize(READ_AT_A_TIME, 0);
            let read = self.from.read(&mut scratch);
            if let Ok(count) = read {
                self.feed(&scratch[..count.min(scratch.len())]);
            }
            self.scratch = scratch;
            read?;
        }
    }
}

/// The writer [`track_stdio`] hands back. It writes what the server writes, line by line.
pub struct TrackedWriter<W> {
    to: W,
    session: Option<Arc<Session>>,
    /// What the server wrote and is not a whole line yet.
    partial: Vec<u8>,
    /// What is to be written to the real writer, and how much of it was.
    out: Vec<u8>,
    sent: usize,
}

impl<W> TrackedWriter<W> {
    /// Takes what the server wrote. Whole lines are looked at and go to what is to be written.
    fn take(&mut self, data: &[u8]) {
        let Some(session) = &self.session else { return };
        // What was kept before has no line ending in it.
        let mut searched = self.partial.len();
        self.partial.extend_from_slice(data);
        let mut from = 0;
        while let Some(found) = self.partial[searched..]
            .iter()
            .position(|byte| *byte == b'\n')
        {
            let end = searched + found + 1;
            let line = &self.partial[from..end];
            match session.gave(line) {
                Some(changed) => self.out.extend_from_slice(&changed),
                None => self.out.extend_from_slice(line),
            }
            (from, searched) = (end, end);
        }
        self.partial.drain(..from);
        if self.partial.len() > MAX_STDIO_LINE {
            // A line this long is not looked at. What has arrived of it goes out, and so does the rest.
            self.out.append(&mut self.partial);
        }
    }

    fn wrote(&mut self, count: usize) {
        self.sent += count;
        if self.sent >= self.out.len() {
            self.out.clear();
            self.sent = 0;
        }
    }

    /// The real writer.
    pub fn get_ref(&self) -> &W {
        &self.to
    }
}

impl<W: io::Write> TrackedWriter<W> {
    fn write_out(&mut self) -> io::Result<()> {
        while self.sent < self.out.len() {
            match self.to.write(&self.out[self.sent..]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(count) => self.wrote(count),
                Err(problem) if problem.kind() == io::ErrorKind::Interrupted => {}
                Err(problem) => return Err(problem),
            }
        }
        Ok(())
    }
}

impl<W: io::Write> io::Write for TrackedWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.session.is_none() {
            return self.to.write(data);
        }
        self.write_out()?;
        self.take(data);
        self.write_out()?;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.session.is_some() {
            self.write_out()?;
        }
        self.to.flush()
    }
}

#[cfg(feature = "tokio")]
mod with_tokio {
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

    use super::{TrackedReader, TrackedWriter, READ_AT_A_TIME};

    impl<R: AsyncRead + Unpin> AsyncRead for TrackedReader<R> {
        fn poll_read(
            self: Pin<&mut Self>,
            context: &mut Context<'_>,
            into: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if this.session.is_none() {
                return Pin::new(&mut this.from).poll_read(context, into);
            }
            if into.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }
            loop {
                if this.given < this.ready.len() {
                    let count = into.remaining().min(this.ready.len() - this.given);
                    into.put_slice(&this.ready[this.given..this.given + count]);
                    this.given += count;
                    if this.given == this.ready.len() {
                        this.ready.clear();
                        this.given = 0;
                    }
                    return Poll::Ready(Ok(()));
                }
                if this.ended {
                    return Poll::Ready(Ok(()));
                }
                let mut scratch = std::mem::take(&mut this.scratch);
                scratch.resize(READ_AT_A_TIME, 0);
                let mut read = ReadBuf::new(&mut scratch);
                let polled = Pin::new(&mut this.from).poll_read(context, &mut read);
                let count = read.filled().len();
                if matches!(polled, Poll::Ready(Ok(()))) {
                    this.feed(&scratch[..count]);
                }
                this.scratch = scratch;
                match polled {
                    Poll::Ready(Ok(())) => {}
                    other => return other,
                }
            }
        }
    }

    impl<W: AsyncWrite + Unpin> TrackedWriter<W> {
        /// Writes what is to be written to the real writer, as far as it takes it now.
        fn poll_out(&mut self, context: &mut Context<'_>) -> Poll<io::Result<()>> {
            while self.sent < self.out.len() {
                match Pin::new(&mut self.to).poll_write(context, &self.out[self.sent..]) {
                    Poll::Ready(Ok(0)) => return Poll::Ready(Err(io::ErrorKind::WriteZero.into())),
                    Poll::Ready(Ok(count)) => self.wrote(count),
                    Poll::Ready(Err(problem)) => return Poll::Ready(Err(problem)),
                    Poll::Pending => return Poll::Pending,
                }
            }
            Poll::Ready(Ok(()))
        }
    }

    impl<W: AsyncWrite + Unpin> AsyncWrite for TrackedWriter<W> {
        fn poll_write(
            self: Pin<&mut Self>,
            context: &mut Context<'_>,
            data: &[u8],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            if this.session.is_none() {
                return Pin::new(&mut this.to).poll_write(context, data);
            }
            // What was taken before goes out first, so that no more than one write waits here.
            match this.poll_out(context) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(problem)) => return Poll::Ready(Err(problem)),
                Poll::Pending => return Poll::Pending,
            }
            this.take(data);
            if let Poll::Ready(Err(problem)) = this.poll_out(context) {
                return Poll::Ready(Err(problem));
            }
            Poll::Ready(Ok(data.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if this.session.is_some() {
                match this.poll_out(context) {
                    Poll::Ready(Ok(())) => {}
                    other => return other,
                }
            }
            Pin::new(&mut this.to).poll_flush(context)
        }

        fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if this.session.is_some() {
                // What is left of a line that never ended goes out as it is.
                let mut rest = std::mem::take(&mut this.partial);
                this.out.append(&mut rest);
                match this.poll_out(context) {
                    Poll::Ready(Ok(())) => {}
                    other => return other,
                }
            }
            Pin::new(&mut this.to).poll_shutdown(context)
        }
    }
}
