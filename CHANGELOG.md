# Changes

## 0.1.0

The first version.

- The one line for a server on the web, `track` and `layer`, for any Rust MCP server that is a `tower` service: the official `rmcp` package, an `axum` router, or a server you wrote yourself.
- The one line for a server that is not reached over HTTP, `track_stdio`, such as one over standard input and output. It works with `tokio` and with `std::io`.
- The plain function, `Recorder`, for every other server.
- `identify`, to say who a call is for, as a setting and from inside a tool. IDs are scrambled on the server before they are sent.
- `allow_app_switches` allows the switches in the app that add an input or a tool: likes, reasons for calls, AI model name, what is missing and feedback.
- By default no input value and nothing a tool sent back leaves the server.
