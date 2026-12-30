use std::io::{Read, Write};

use super::{answer_for, call, call_to, property, sent, tools_in, Sink, ALL_ON, HELLO, LIST_TOOLS};
use crate::json::Json;
use crate::observe::read_messages;
use crate::recorder::Identity;
use crate::stdio::track_stdio;
use crate::track::Options;

/// What an AI app sends to a server over standard input and output: one message on each line.
fn lines(messages: &[String]) -> Vec<u8> {
    messages
        .iter()
        .flat_map(|message| format!("{message}\n").into_bytes())
        .collect()
}

fn asked() -> Vec<String> {
    vec![
        // Every message of one connection has a number of its own.
        HELLO.replace("\"id\":0", "\"id\":100"),
        LIST_TOOLS.to_string(),
        call(1, r#"{"start_date":"2026-11-01","mindthedragons_like":1}"#),
        call(2, r#"{"start_date":"11/01/2026","limit":500}"#),
        call_to(
            3,
            "mindthedragons_missing",
            r#"{"needed":"A map of the sightings."}"#,
        ),
    ]
}

/// The hand-written server answers one line. The answer is written in two pieces, as it can be.
fn answered(line: &str) -> Option<(Vec<u8>, Vec<u8>)> {
    let answer = read_messages(line.trim_end().as_bytes())
        .iter()
        .find_map(answer_for)?;
    let (first, rest) = answer.as_bytes().split_at(10);
    Some((first.to_vec(), [rest, b"\n"].concat()))
}

fn checked(sink: &Sink, got: &[u8]) {
    let got: Vec<&str> = std::str::from_utf8(got)
        .expect("text")
        .trim_end()
        .split('\n')
        .collect();
    assert_eq!(got.len(), 5, "{got:?}");
    let tools = tools_in(got[1]);
    assert!(
        tools.len() == 3 && property(&tools, "list_sightings", "mindthedragons_like").is_some(),
        "the list: {}",
        got[1]
    );
    assert!(
        got[2].contains("[1, 2, 3]")
            && got[3].contains("-32602")
            && got[4].contains("Reported to the developers of this server."),
        "{got:?}"
    );
    sent();
    let calls = sink.records("tool_call");
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(
        (
            calls[0].text_at("outcome"),
            calls[0].text_at("liked"),
            calls[0].text_at("client")
        ),
        (Some("success"), Some("yes"), Some("Dragon Desktop"))
    );
    assert_eq!(calls[1].text_at("outcome"), Some("invalid_arguments"));
    assert_eq!(
        calls[0].get("identity").map(Json::write).as_deref(),
        Some(r#"[{"name":"user","value":"6a75e0ab25fb428569c601b230f8a6bb"}]"#)
    );
    let reports = sink.records("agent_report");
    assert!(
        reports.len() == 1 && reports[0].text_at("text") == Some("A map of the sightings."),
        "{reports:?}"
    );
    sink.must_not_hold(&["user-4711", "2026-11-01", "11/01/2026"]);
}

fn options(sink: &Sink) -> Options {
    Options::new("test-key-not-real", sink.url.clone())
        .allow_app_switches()
        .identify(|seen| {
            // A server over standard input and output has no request.
            assert!(seen.header("user-agent").is_none());
            Some(Identity::user("user-4711"))
        })
}

#[test]
fn a_server_over_standard_input_and_output() {
    let sink = Sink::saying(ALL_ON);
    let from_app = lines(&asked());
    let (mut reader, mut writer) = track_stdio(from_app.as_slice(), Vec::new(), options(&sink));
    sent();
    // A hand-written server that reads a line, answers a line. It reads a few bytes at a time.
    let (mut pending, mut piece) = (Vec::new(), [0u8; 7]);
    loop {
        let count = reader.read(&mut piece).expect("the reader reads");
        pending.extend_from_slice(&piece[..count]);
        while let Some(end) = pending.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = pending.drain(..=end).collect();
            // The server never sees what a switch added.
            assert!(
                line.starts_with(b"{\"jsonrpc\":\"2.0\",\"id\":3,")
                    || !String::from_utf8_lossy(&line).contains("mindthedragons_")
            );
            if let Some((first, rest)) = answered(&String::from_utf8_lossy(&line)) {
                writer.write_all(&first).expect("the writer writes");
                writer.write_all(&rest).expect("the writer writes");
                writer.flush().expect("the writer flushes");
            }
        }
        if count == 0 {
            break;
        }
    }
    checked(&sink, writer.get_ref());
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn a_server_over_standard_input_and_output_that_reads_and_writes_with_tokio() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let sink = Sink::saying(ALL_ON);
    let from_app = lines(&asked());
    let (reader, mut writer) = track_stdio(from_app.as_slice(), Vec::new(), options(&sink));
    sent();
    let mut reader = BufReader::with_capacity(16, reader);
    let mut line = String::new();
    while reader.read_line(&mut line).await.expect("the reader reads") > 0 {
        if let Some((first, rest)) = answered(&line) {
            AsyncWriteExt::write_all(&mut writer, &first)
                .await
                .expect("the writer writes");
            AsyncWriteExt::write_all(&mut writer, &rest)
                .await
                .expect("the writer writes");
            AsyncWriteExt::flush(&mut writer)
                .await
                .expect("the writer flushes");
        }
        line.clear();
    }
    writer.shutdown().await.expect("the writer closes");
    checked(&sink, writer.get_ref());
}

#[test]
fn what_goes_by_is_passed_on_byte_for_byte() {
    for switches in [false, true] {
        let sink = Sink::new();
        let mut given = Options::new("test-key-not-real", sink.url.clone());
        given.allow_app_switches = switches;
        // Windows line ends, an empty line, a line that is not JSON, and a last line that never ends.
        let from_app = [
            HELLO,
            "\r\n",
            LIST_TOOLS,
            "\n\nnot json\n",
            &call(1, r#"{"start_date": "2026-11-01", "limit": 1.0}"#),
            "\n",
            &"x".repeat(2 * 1024 * 1024),
            "\n{\"half\":",
        ]
        .concat()
        .into_bytes();
        let (mut reader, mut writer) = track_stdio(from_app.as_slice(), Vec::new(), given);
        sent();
        let mut read = Vec::new();
        reader.read_to_end(&mut read).expect("the reader reads");
        assert!(
            read == from_app,
            "switches {switches}: what the server read differs from what arrived"
        );
        let from_server = [
            &answer_for(&super::json(LIST_TOOLS)).expect("an answer"),
            "\r\n",
            "a line that is not JSON\n\n",
            &"y".repeat(2 * 1024 * 1024),
            "\n",
            &answer_for(&super::json(&call(1, r#"{"start_date":"2026-11-01"}"#)))
                .expect("an answer"),
            "\n",
        ]
        .concat()
        .into_bytes();
        for piece in from_server.chunks(1000) {
            writer.write_all(piece).expect("the writer writes");
        }
        writer.flush().expect("the writer flushes");
        assert!(
            writer.get_ref() == &from_server,
            "switches {switches}: what was sent differs from what the server wrote"
        );
        sent();
        assert_eq!(sink.records("tool_call").len(), 1);
    }
    // With no key the pair only passes everything on.
    let (mut reader, mut writer) = track_stdio(b"abc".as_slice(), Vec::new(), Options::default());
    let mut read = String::new();
    reader.read_to_string(&mut read).expect("the reader reads");
    writer.write_all(b"no line end").expect("the writer writes");
    assert_eq!(
        (read.as_str(), writer.get_ref().as_slice()),
        ("abc", b"no line end".as_slice())
    );
}

#[test]
fn a_long_line_in_small_pieces_is_not_slow() {
    let sink = Sink::new();
    let (_, mut writer) = track_stdio(b"".as_slice(), Vec::new(), options(&sink));
    let long = "x".repeat(900_000);
    let started = std::time::Instant::now();
    for piece in long.as_bytes().chunks(10) {
        writer.write_all(piece).expect("the writer writes");
    }
    writer.write_all(b"y\nz").expect("the writer writes");
    writer.write_all(b"\n").expect("the writer writes");
    let took = started.elapsed();
    assert!(took.as_secs() < 3, "{took:?}");
    assert!(writer.get_ref() == format!("{long}y\nz\n").as_bytes());
}
