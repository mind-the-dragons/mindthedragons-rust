//! The Mind the Dragons Hatchling for Rust. It shows the owner of an MCP server how AI apps use
//! its tools.
//!
//! A server on the web, with the official `rmcp` package or any other `tower` service:
//!
//! ```no_run
//! # #[cfg(feature = "tower")] {
//! # fn mcp_service() -> impl Clone { }
//! let service = mindthedragons::track(
//!     mcp_service(),
//!     mindthedragons::Options::new(std::env::var("MINDTHEDRAGONS_KEY").unwrap_or_default(), "https://..."),
//! );
//! # }
//! ```
//!
//! A server over standard input and output:
//!
//! ```no_run
//! let (stdin, stdout) = mindthedragons::track_stdio(
//!     std::io::stdin(),
//!     std::io::stdout(),
//!     mindthedragons::Options::new(std::env::var("MINDTHEDRAGONS_KEY").unwrap_or_default(), "https://..."),
//! );
//! ```
//!
//! [`track`] and [`layer`] are the one line for a server on the web, and [`track_stdio`] for a
//! server over standard input and output. [`Recorder`] is the plain function for servers the
//! one line does not cover. [`flush`] waits until everything is sent.
//!
//! Rules this package keeps:
//!   - It adds no waiting to the server's answer. While a call is under way it only keeps a copy
//!     of what goes by. Everything else happens afterwards, on a thread of its own: reading the
//!     request and the answer, working out the facts, and sending them.
//!   - It never changes the request, the answer, or a failure of the server. The one exception
//!     is what the switches in the Mind the Dragons app add, which the customer's own code has
//!     to allow first with `allow_app_switches`. Without it, nothing in this package touches a
//!     request or an answer.
//!   - It reads inputs and outputs only in memory, on the customer's server, to work out facts:
//!     which tool, whether the call was rejected, and which input was not valid. Only those
//!     facts are sent. By default no value is sent. What a tool sends back is never sent.
//!   - Who a call is for is optional. The customer's code says it, with the `identify` setting.
//!     Each ID is scrambled on the customer's server before it is sent.
//!   - A problem in this package must never reach the customer's server. Every step is guarded.

#![forbid(unsafe_code)]
#![warn(missing_docs)]
// Without the web part, what only it uses is not used.
#![cfg_attr(not(feature = "tower"), allow(dead_code))]

mod filters;
mod json;
mod memory;
mod observe;
mod recorder;
mod sha;
mod stdio;
mod switches;
mod track;
#[cfg(feature = "tower")]
mod web;

#[cfg(test)]
mod tests;

pub use recorder::{Call, Identity, InvalidInput, Outcome, Recorder, RecorderOptions, VERSION};
pub use stdio::{track_stdio, TrackedReader, TrackedWriter};
pub use track::{flush, Options, Seen};
#[cfg(feature = "tower")]
pub use web::{identify, layer, track, RequestBody, ResponseBody, TrackLayer, Tracked};
