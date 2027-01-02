# Mind the Dragons Hatchling for Rust

[Mind the Dragons](https://mindthedragons.com) shows the owner of an MCP server how AI apps use its tools: which tools are called, how often a call is rejected or fails, which input was not valid, and which AI apps the calls come from.

The Hatchling is the part that runs on your server. It is one line in your code.

- **It never slows or breaks a tool call.** It looks at each call after the answer has gone out, on a thread of its own.
- **It sends no input values and nothing a tool sent back**, unless you turn that on yourself.
- **With no key it does nothing.**

## Install

```sh
cargo add mindthedragons
```

Your server's key comes from Mind the Dragons when you add your server. That is all the Hatchling needs: it knows the address to send to. Keep the key in a secret named `MINDTHEDRAGONS_KEY`. Never write it into your code.

## The one line

**A server on the web.** `track` wraps the service that answers MCP requests and hands back a service that behaves exactly like it. It works with any `tower` service that takes an `http::Request` and gives an `http::Response`: the official `rmcp` package, an `axum` router, a `hyper` service, or a server you wrote yourself. Your server's own code does not change.

The official MCP package (`rmcp`):

```rust
use mindthedragons::Options;
use rmcp::transport::streamable_http_server::{session::local::LocalSessionManager, StreamableHttpService};

let service: StreamableHttpService<MyServer, LocalSessionManager> =
    StreamableHttpService::new(|| Ok(MyServer::new()), Default::default(), Default::default());

// The one line.
let service = mindthedragons::track(
    service,
    Options::with_key(std::env::var("MINDTHEDRAGONS_KEY").unwrap_or_default()),
);

let router = axum::Router::new().nest_service("/mcp", service);
```

As a layer, for an `axum` router or any other `tower` stack:

```rust
let router = axum::Router::new()
    .nest_service("/mcp", service)
    .layer(mindthedragons::layer(Options::with_key(key)));
```

Wrap the MCP service itself, inside your own sign-in layer. In `axum` that means: add the Hatchling's layer before the layer of your sign-in. Wrap a service once, never twice: otherwise every call is recorded twice.

**A server that is not reached over HTTP**, such as one that runs over standard input and output. `track_stdio` wraps the reader and the writer and hands back a pair that behaves exactly like them. The pair works with `tokio` and with `std::io`:

```rust
use rmcp::ServiceExt;

let (stdin, stdout) = mindthedragons::track_stdio(
    tokio::io::stdin(),
    tokio::io::stdout(),
    Options::with_key(std::env::var("MINDTHEDRAGONS_KEY").unwrap_or_default()),
);

MyServer::new().serve((stdin, stdout)).await?.waiting().await?;

// Before the program ends, send what still waits in memory.
tokio::task::spawn_blocking(|| mindthedragons::flush(std::time::Duration::from_secs(5))).await?;
```

**Anything else:** see [The plain function](#the-plain-function).

## What it works out by itself

From each request and answer as they pass through:

1. Which tool was called, how long it took and how it ended.
2. The tool definitions, from your server's own answer to `tools/list`. You can also pass them in with `tools`.
3. For a rejected call, which input was not valid and why. Only the name of the input is sent, never its value or the server's message.
4. Whether a call started a long job and answered "still working". See [Long jobs](#long-jobs).
5. Which AI app made the call, when the app says so.

## How it adds no waiting

1. While your server reads the request and writes its answer, the Hatchling only keeps a copy of what goes by. The answer is passed on first.
2. Everything else happens afterwards, on a thread of the Hatchling's own: reading the request and the answer, working out the facts, and sending them. It needs no async runtime and uses none of yours.
3. Sending is tried twice, with 10 seconds for each try, and then given up. A batch that cannot be sent is dropped. A problem in the Hatchling never reaches your server, and a failure of your server passes through untouched.
4. On a platform that stops all work once an answer is out, call `mindthedragons::flush(time)` before your function returns. It waits until everything is sent or the time is over. It waits on the network, so in async code call it with `spawn_blocking`.

## What it sends

1. **Tool call:** the time, the tool's name, a fingerprint of the tool's definition, how long the call took and how it ended. For a rejected call, the names of the inputs that were not valid with a reason for each. The reason comes from a fixed list: missing, wrong type, not an allowed value, wrong format, out of range, other.
2. **Sizes, not contents:** the size in bytes of what the agent sent and of what the tool sent back, whether the answer was empty, and how many items it held when that can be told.
3. **Which AI app:** the app's name when it says one, and two request headers, `User-Agent` and `X-Anthropic-Client`. No other header is ever sent.
4. **The chat a call belongs to**, when the AI app sends an ID for it. The ID is scrambled on your server first.
5. **Tool definition:** the tool's name, the fingerprint, and the names of its inputs and which are required. No descriptions.
6. **Your server's public name**, such as `https://mcp.acme.com/`, so that the server is known in the app. Never the path. It is only known when the request says it reached your server over https: its address says so, or the proxy in front of your server says so with `X-Forwarded-Proto`. `never_send_address` rules it out.
7. **Who a call is for**, only when your code says it, scrambled. See below.

The name of an input is sent only when your tool's own definition contains that name.

## Who a call is for

Optional, and recommended. With it you can see the numbers for one user, one account, or an ID of your own naming, such as a project. MCP has no user ID and every server keeps it somewhere else, so one setting says where yours is:

```rust
use mindthedragons::{Identity, Options};

let options = Options::with_key(key).identify(|seen| {
    // Where your sign-in keeps the user: here, in the request's extensions.
    let user = seen.extension::<SignedIn>()?;
    Some(Identity::user(user.id.clone()).account(user.org_id.clone()))
});
```

1. `identify` runs after the answer has gone out, on a thread of the Hatchling's own, so it adds no waiting. It is given the request as the wrapped service got it, without its body: `seen.header("...")`, `seen.extension::<T>()` and `seen.request()`. For a server over standard input and output there is no request, and these give `None`. If it panics, or takes longer than two seconds, the call is recorded without IDs.
2. `user` and `account` are the two names every screen knows. `Identity::with` adds up to three more of your own naming, for example `"project"`. Use your own ID for a user, not an email address. Never give a key, a token or a session ID as an ID.
3. **Every ID is scrambled on your server before it is sent** (HMAC-SHA-256, cut to 32 hex characters). The secret is your server's key, or `id_secret` if you set one. Mind the Dragons cannot turn a scrambled ID back.
4. Real IDs are off by default. You can turn them on in the app for one name, such as "user". Only a plain ID is then sent as it is, never an email address. `never_send_real_ids` rules it out, whatever is turned on in the app.
5. To tell new users from existing ones, add when the user's account was created: `Identity::user(id).created(time)`. The date never leaves your server. Only "new: yes or no" does.
6. A tool's own code can also say it at the moment it knows, with the extensions of the request the call arrived in. With `rmcp` a tool gets them like this:

```rust
use rmcp::handler::server::common::Extension;

#[tool(description = "List the sightings of a project.")]
fn list_sightings(&self, Extension(parts): Extension<http::request::Parts>) -> String {
    mindthedragons::identify(&parts.extensions, Identity::default().with("project", "p-1"));
    // ...
}
```

It adds to what the `identify` setting says, and wins where both name the same ID. It works for a server on the web. For a server over standard input and output, use the `identify` setting.

## Long jobs

Some tools start a job that takes minutes and answer "still working". That answer is not a success and not a failure.

1. A server that uses MCP's own tasks needs no setting.
2. A server with its own "still working" answer adds one setting:

```rust
let options = Options::with_key(key).still_working(|answer, _tool| {
    serde_json::from_str::<serde_json::Value>(answer)
        .is_ok_and(|answer| answer["structuredContent"]["status"] == "running")
});
```

It is given the tool's answer as MCP writes it, as JSON text, and the tool's name. It runs after the answer has gone out. Only the yes or no is used. Nothing from the answer is sent.

## Switches in the app

Some things are turned on in the Mind the Dragons app, with no change to your code. Each is off until you turn it on.

**Values agents send.** On the page of a tool you choose, input by input: don't collect values (the default), collect values of rejected calls, or collect values of every call. A value goes through a filter for secrets on your server before it leaves: an input whose name says it is private is never sent, a value that looks like a key, a token or a sign-in is not sent, email addresses and long numbers inside a text are replaced by a marker, and the text is cut to 200 characters. A filter cannot recognise every secret. `never_send_values` rules all of this out.

**Error messages.** The message a failed call answered with, after the same filter. `never_send_values` rules it out too.

**Real IDs.** See [Who a call is for](#who-a-call-is-for).

**What agents see.** "Likes", "Reasons for calls", "What is missing", "Feedback" and "AI model name" add an optional input or a tool to your server, so your code has to allow them first, once:

```rust
let options = Options::with_key(key).allow_app_switches();
```

Without it nothing in the Hatchling ever touches a request or an answer. With it:

1. While a switch is on in the app, your server's list of tools goes out with what the switch adds. While "Likes", "Reasons for calls", "What is missing" or "Feedback" is on, your server's introduction (`instructions`) also has a short text that asks agents for it, after your own opening lines. Your own text is not changed.
2. What a switch adds to a call is taken out before your server sees the call. A request with nothing of ours in it reaches your server byte for byte.
3. A call to an added tool goes to your server first, so your own sign-in still decides who gets an answer. Your server has no such tool and says so, and only then does the agent get the added tool's answer. An answer in which your server refuses the request for another reason goes out as it is.
4. It never waits on the network. Everything it adds has a name that starts with `mindthedragons_`. A tool that has an input of the same name itself is left alone.
5. So that a server that has just started knows which switches are on, the Hatchling keeps that in a small file in the cache folder of the computer it runs on (`mindthedragons/switches-….json`). The file holds six yes-or-no values and a time, and nothing else.

## The plain function

For a server the one line does not cover, your code tells a recorder about each tool call:

```rust
use mindthedragons::{Call, InvalidInput, Outcome, Recorder, RecorderOptions};

let recorder = Recorder::new(RecorderOptions {
    key: std::env::var("MINDTHEDRAGONS_KEY").unwrap_or_default(),
    tools: Some(tools_as_json),
    ..Default::default()
});

// after a tool call has answered:
recorder.record(Call {
    tool: "list_sightings".into(),
    outcome: Outcome::InvalidArguments,
    invalid_inputs: vec![InvalidInput { name: "start_date".into(), reason: "wrong_format".into() }],
    duration: Some(took),
    ..Default::default()
});
```

`record` only adds to a list in memory and never panics. Sending happens in the background. `tools` is your server's list of tools as it gives it to AI apps, as the JSON text of a list. Who the call is for goes in `identity`. A `Recorder` can be cloned and shared between threads.

## Settings

`Options::with_key(key)`, or `Options::new(key, endpoint)` to name an address, and then, for each setting, a field of the same name. `identify`, `still_working`, `allow_app_switches` and `tools` can also be set by calling them, as in the examples above.

| Setting | What it does |
|---|---|
| `key` | The key for this server. With no key the Hatchling does nothing. |
| `endpoint` | Optional. The address records are sent to. Without it that is `https://ingest.mindthedragons.com`. Records always go out over `https://`, also when the address is given without it or with `http://`. Only a stand-in on the same computer (`localhost`) is reached over `http://`. An address that cannot be used is mentioned once in the server's log, and nothing is sent. |
| `tools` | Your server's tool definitions, as it lists them, as JSON text. Optional: without it they are read from the server's own answers to `tools/list`. |
| `path` | Only requests to this path are looked at, as the wrapped service sees the path. Default: paths that end in `/mcp`, and requests that carry MCP headers. |
| `identify` | Says who a call is for. |
| `id_secret` | A secret of your own that IDs are scrambled with. Without it the server's key is used, and scrambled IDs start over when the key is replaced. |
| `still_working` | For a server with long jobs that has its own way of answering "still working". |
| `allow_app_switches` | Allows the switches in the app that add an input or a tool. |
| `never_send_values` | Makes sure no value an agent sends and no error message ever leaves your server. It also rules out the switches that add an input or a tool. |
| `never_send_real_ids` | Makes sure no ID ever leaves your server unscrambled. |
| `never_send_address` | Makes sure nothing about where your server is reached is sent. |
| `timeout` | How long one try at sending may take. Default 10 seconds. |

## What it brings along

The Hatchling reads and writes JSON itself and works out its fingerprints itself, so it does not touch the JSON package your server uses. It depends on `regex`, on `ureq` to send records, and on `getrandom`. The rest is optional and on by default:

| Feature | What it is for | What it brings |
|---|---|---|
| `tower` | A server on the web: `track`, `layer`, `identify`. | `tower-service`, `tower-layer`, `http`, `http-body`, `bytes` |
| `tokio` | A reader and a writer that work with `tokio`. | `tokio`, with none of its features |
| `rustls` | Sends records over HTTPS with `rustls`. | `rustls` |
| `native-tls` | Sends records over HTTPS with what the computer has, in the place of `rustls`. | `native-tls` |

For a server over standard input and output that needs nothing of the web:

```toml
mindthedragons = { version = "0.2", default-features = false, features = ["tokio", "rustls"] }
```

## What it runs on

Rust 1.85 or later. It is tested with `rmcp` 3.17.0, over HTTP with `axum` 0.8 and over standard input and output, with AI apps that speak MCP 2025-11-25 and MCP 2026-07-28.

## Known limits

1. A call to a tool name your server does not have is not recorded.
2. A failed call is recorded only once your server's tools are known, from its answer to `tools/list` or from `tools`.
3. A request of more than 256 KB is not recorded. An answer is read up to 2 MB.
4. With the switches allowed, an answer is only changed when your server sends it as plain JSON or as an event stream, not packed, and a request of more than 1 MB is handed on as it arrived.
5. A request, a list of tools or an introduction that is changed is written out again as JSON, without spaces. Its numbers stay as they were written, and its names keep their order.
6. It does not promise that every record arrives. Call `mindthedragons::flush(time)` before your program ends to send what still waits in memory.

## Working on the Hatchling

```sh
cargo test
```

Security reports: security@mindthedragons.com.

## Licence

Apache-2.0. See `LICENSE`.
