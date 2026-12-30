# Changes

## 0.1.1

- With the switches allowed, a streamed answer for which your server gave a length goes out whole.
- An answer that your server packs itself (gzip, for example) always goes out exactly as your server wrote it. How such a call ended is recorded as unknown.
- A large streamed answer or a long line that your server writes in many small pieces no longer takes extra time.
- What waits to be looked at now also has a limit in size (32 MB), so a rush of large answers cannot fill your server's memory. Calls past that are not recorded.
- An email address, a phone number or a card number is now also recognised when it is written with full-width letters, Arabic digits, other kinds of dashes or characters nobody sees. Bank account numbers are left out too.
- Two servers in one program that use the same key follow the strictest settings of the two: what one of them never sends (`never_send_values`, `never_send_real_ids`, `never_send_address`) is not sent for the other either.

## 0.1.0

The first version.

- The one line for a server on the web, `track` and `layer`, for any Rust MCP server that is a `tower` service: the official `rmcp` package, an `axum` router, or a server you wrote yourself.
- The one line for a server that is not reached over HTTP, `track_stdio`, such as one over standard input and output. It works with `tokio` and with `std::io`.
- The plain function, `Recorder`, for every other server.
- `identify`, to say who a call is for, as a setting and from inside a tool. IDs are scrambled on the server before they are sent.
- `allow_app_switches` allows the switches in the app that add an input or a tool: likes, reasons for calls, AI model name, what is missing and feedback.
- By default no input value and nothing a tool sent back leaves the server.
