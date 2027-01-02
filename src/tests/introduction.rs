//! The server's introduction ("instructions"). While reasons, likes, what is missing or feedback
//! is on, our sentences that ask for them follow the server's own opening, and its own text stays
//! as it is.

use std::io::{Read, Write};

use super::{case_file, json, sent, Sink};
use crate::json::Json;
use crate::recorder::SwitchesOn;
use crate::stdio::track_stdio;
use crate::switches::{introduction_text, opening_end, LIKE_DESCRIPTION};
use crate::track::Options;

const OWN: &str = "Dragons lists sightings. Call list_sightings first.";
const METHODS: [&str; 2] = ["initialize", "server/discover"];
const ALL: [&str; 4] = ["intent", "like", "missing", "feedback"];

fn switches(on: &[&str]) -> SwitchesOn {
    let is = |name: &str| on.contains(&name);
    SwitchesOn {
        intent: is("intent"),
        model: is("model"),
        like: is("like"),
        missing: is("missing"),
        feedback: is("feedback"),
    }
}

/// What the service says when these switches are on.
fn saying(on: &[&str]) -> Sink {
    let on: Vec<String> = on.iter().map(|name| format!(",\"{name}\":true")).collect();
    Sink::saying(&format!(
        "{{\"values\":{{}},\"real_ids\":[]{}}}",
        on.concat()
    ))
}

fn asking(method: &str) -> String {
    format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{{}}}}"#)
}

/// The answer of a server with no tracking code in it, as it writes it: with spaces, and with a
/// number no reader keeps by itself.
fn written_with(capabilities: &str, instructions: &str) -> String {
    format!(
        r#"{{"jsonrpc":"2.0", "id":1, "result":{{"protocolVersion":"2025-11-25","capabilities":{capabilities},{instructions}"ttl":1.0000000000000000001}}}}"#
    )
}

fn written() -> String {
    written_with(r#"{"tools":{}}"#, &format!("\"instructions\": \"{OWN}\", "))
}

fn instructions(answer: &str) -> String {
    let text = match answer.find("data: ") {
        Some(at) => answer[at + 6..].split('\n').next().unwrap_or(""),
        None => answer,
    };
    json(text)
        .object_at("result")
        .and_then(|result| result.text_at("instructions"))
        .unwrap_or("")
        .to_string()
}

fn ours_and(on: &[&str], theirs: &str) -> String {
    let ours = introduction_text(switches(on)).expect("our text");
    if theirs.is_empty() {
        ours
    } else {
        format!("{theirs}\n\n{ours}")
    }
}

#[test]
fn the_words_in_the_shared_list() {
    let words = case_file("introduction-cases.json");
    assert_eq!(words.text_at("likeDescription"), Some(LIKE_DESCRIPTION));
    let cases = words
        .get("introductions")
        .and_then(Json::list)
        .expect("a list");
    assert_eq!(cases.len(), 16);
    for case in cases {
        let on: Vec<&str> = case
            .get("on")
            .and_then(Json::list)
            .expect("names")
            .iter()
            .filter_map(Json::text)
            .collect();
        assert_eq!(
            introduction_text(switches(&on)).as_deref(),
            case.text_at("text"),
            "{on:?}"
        );
    }
}

#[test]
fn in_a_longer_text_ours_go_after_the_opening() {
    let words = case_file("introduction-cases.json");
    let places = words.get("places").and_then(Json::list).expect("a list");
    assert_eq!(places.len(), 19);
    for place in places {
        let of = |name: &str| place.text_at(name).expect("text").to_string();
        let (opening, rest) = (of("opening"), of("rest"));
        let text = format!("{opening}{rest}");
        assert_eq!(opening_end(&text), opening.len(), "{}", of("what"));
    }
    // And once from one end to the other: not a letter of the server's own text is changed.
    let place = &places[2];
    let of = |name: &str| place.text_at(name).expect("text").to_string();
    let sink = saying(&ALL);
    let asked = format!("{}\n", asking(METHODS[0]));
    let options = Options::new("test-key-not-real", sink.url.clone()).allow_app_switches();
    let (mut reader, mut writer) = track_stdio(asked.as_bytes(), Vec::new(), options);
    sent();
    reader
        .read_to_string(&mut String::new())
        .expect("the reader reads");
    let own = format!("\"instructions\": \"{}{}\", ", of("opening"), of("rest"));
    writer
        .write_all(format!("{}\n", written_with(r#"{"tools":{}}"#, &own)).as_bytes())
        .expect("the writer writes");
    let got = String::from_utf8(writer.get_ref().clone()).expect("text");
    let ours = ours_and(&ALL, "");
    assert_eq!(
        instructions(&got),
        format!("{}\n\n{ours}\n\n{}", of("opening"), of("rest"))
    );
}

#[test]
fn over_standard_input_and_output() {
    for on in [&ALL[..], &["model"], &[]] {
        let sink = saying(on);
        let asked = format!(
            "{}\n{{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}}\n{}\n",
            asking(METHODS[0]),
            asking(METHODS[1]).replace("\"id\":1", "\"id\":2")
        );
        let options = Options::new("test-key-not-real", sink.url.clone()).allow_app_switches();
        let (mut reader, mut writer) = track_stdio(asked.as_bytes(), Vec::new(), options);
        sent();
        let mut read = String::new();
        reader.read_to_string(&mut read).expect("the reader reads");
        assert_eq!(read, asked);
        let from_server = format!(
            "{}\n{}\n",
            written(),
            written().replace("\"id\":1", "\"id\":2")
        );
        writer
            .write_all(from_server.as_bytes())
            .expect("the writer writes");
        let got = String::from_utf8(writer.get_ref().clone()).expect("text");
        if on.contains(&"intent") {
            assert_eq!(got.lines().count(), 2);
            for line in got.lines() {
                assert_eq!(instructions(line), ours_and(on, OWN));
                assert!(line.contains("\"ttl\":1.0000000000000000001"), "{line}");
            }
        } else {
            assert_eq!(got, from_server);
        }
        // A connection is not a call.
        sent();
        assert!(!sink.methods().contains(&"POST".to_string()));
    }
}

#[cfg(feature = "tower")]
mod over_the_web {
    use std::convert::Infallible;
    use std::future::{ready, Future, Ready};
    use std::task::{Context, Poll};

    use bytes::Bytes;
    use http::{Request, Response};
    use http_body_util::{BodyExt, Full};
    use tower_service::Service;

    use super::super::call;
    use super::*;
    use crate::recorder::lock;
    use crate::web::track;

    /// A server that gives one fixed answer, as plain JSON or as an event stream.
    #[derive(Clone)]
    struct Fixed {
        answer: String,
        stream: bool,
        status: u16,
    }

    impl<B> Service<Request<B>> for Fixed {
        type Response = Response<Full<Bytes>>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Infallible>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: Request<B>) -> Self::Future {
            let (kind, text) = if self.stream {
                (
                    "text/event-stream",
                    format!("event: message\ndata: {}\n\n", self.answer),
                )
            } else {
                ("application/json", self.answer.clone())
            };
            ready(Ok(Response::builder()
                .status(self.status)
                .header("Content-Type", kind)
                .header("Content-Length", text.len())
                .body(Full::new(Bytes::from(text)))
                .expect("an answer")))
        }
    }

    fn server(answer: &str, stream: bool) -> Fixed {
        Fixed {
            answer: answer.to_string(),
            stream,
            status: 200,
        }
    }

    /// What an AI app gets for one request: the whole body, as it goes out.
    fn body_of<S, B>(mut service: S, asked: &str) -> impl Future<Output = String>
    where
        S: Service<Request<Full<Bytes>>, Response = Response<B>, Error = Infallible>,
        B: http_body::Body,
        B::Error: std::fmt::Debug,
    {
        let request = Request::post("/mcp")
            .header("Content-Type", "application/json")
            .body(Full::new(Bytes::from(asked.to_string())))
            .expect("a request");
        let answer = service.call(request);
        async move {
            let response = answer.await.expect("the service answers");
            let length = response.headers().get("content-length").cloned();
            let body = response
                .into_body()
                .collect()
                .await
                .expect("the answer arrives")
                .to_bytes();
            if let Some(length) = length {
                assert_eq!(length, body.len().to_string().as_str());
            }
            String::from_utf8(body.to_vec()).expect("text")
        }
    }

    fn allowed(sink: &Sink) -> Options {
        Options::new("test-key-not-real", sink.url.clone()).allow_app_switches()
    }

    #[tokio::test]
    async fn each_switch_adds_its_own_sentences_at_the_start_however_the_server_answers() {
        for on in [
            &ALL[..],
            &["intent"],
            &["like"],
            &["missing"],
            &["feedback"],
        ] {
            let sink = saying(on);
            for stream in [false, true] {
                let tracked = track(server(&written(), stream), allowed(&sink));
                sent();
                for method in METHODS {
                    let body = body_of(tracked.clone(), &asking(method)).await;
                    assert_eq!(instructions(&body), ours_and(on, OWN), "{method} {stream}");
                    // Everything else stays: the names, their order, and the numbers as they were written.
                    let places = [
                        "protocolVersion",
                        "capabilities",
                        "instructions",
                        "\"ttl\":1.0000000000000000001",
                    ]
                    .map(|part| body.find(part).expect("it is there"));
                    assert!(places.is_sorted(), "{body}");
                }
            }
            // A connection is not a call.
            sent();
            assert!(!sink.methods().contains(&"POST".to_string()));
        }
    }

    #[tokio::test]
    async fn a_server_with_no_introduction_gets_ours_alone() {
        let sink = saying(&ALL);
        for given in ["", "\"instructions\":null,", "\"instructions\":\"\","] {
            let answer = written_with(r#"{"tools":{"listChanged":true}}"#, given);
            let tracked = track(server(&answer, false), allowed(&sink));
            sent();
            let body = body_of(tracked, &asking("initialize")).await;
            assert_eq!(instructions(&body), ours_and(&ALL, ""), "{given}");
        }
    }

    #[tokio::test]
    async fn the_answer_is_left_alone_byte_for_byte() {
        let own = format!("\"instructions\":\"{OWN}\",");
        let own_tool =
            r#"[{"name":"mindthedragons_missing","description":"The server's own tool."}]"#;
        let as_is = |options: Options| options;
        let cases: Vec<(String, &[&str], Box<dyn Fn(Options) -> Options>)> = vec![
            (written(), &[], Box::new(as_is)),
            (written(), &["model"], Box::new(as_is)),
            (
                written(),
                &ALL,
                Box::new(|mut options| {
                    options.allow_app_switches = false;
                    options
                }),
            ),
            (
                written(),
                &ALL,
                Box::new(|mut options| {
                    options.never_send_values = true;
                    options
                }),
            ),
            (
                written(),
                &["missing"],
                Box::new(move |options| options.tools(own_tool)),
            ),
            (
                written_with(r#"{"prompts":{}}"#, &own),
                &ALL,
                Box::new(as_is),
            ),
            (
                written_with(r#"{"tools":true}"#, &own),
                &ALL,
                Box::new(as_is),
            ),
            (written_with("null", &own), &ALL, Box::new(as_is)),
            (
                written_with(r#"{"tools":{}}"#, "\"instructions\":7,"),
                &ALL,
                Box::new(as_is),
            ),
            (
                r#"{"jsonrpc":"2.0", "id":1, "error":{"code":-32602,"message":"no"}}"#.to_string(),
                &ALL,
                Box::new(as_is),
            ),
        ];
        for (answer, on, set) in cases {
            let sink = saying(on);
            for stream in [false, true] {
                let plain = server(&answer, stream);
                let tracked = track(plain.clone(), set(allowed(&sink)));
                sent();
                for method in METHODS {
                    let asked = asking(method);
                    assert_eq!(
                        body_of(tracked.clone(), &asked).await,
                        body_of(plain.clone(), &asked).await
                    );
                }
            }
        }
        // A server that refused the request introduces itself to nobody, and a call is never touched.
        let sink = saying(&ALL);
        let mut refusing = server(&written(), false);
        refusing.status = 400;
        let tracked = track(refusing, allowed(&sink));
        sent();
        assert_eq!(body_of(tracked, &asking("initialize")).await, written());
        let tracked = track(server(&written(), false), allowed(&sink));
        let asked = call(1, r#"{"a":"initialize","b":"server/discover"}"#);
        assert_eq!(body_of(tracked, &asked).await, written());
        sent();
    }

    #[tokio::test]
    async fn a_server_that_has_just_started_introduces_itself_with_what_an_earlier_start_knew() {
        let sink = saying(&ALL);
        let _ = track(server(&written(), false), allowed(&sink));
        sent();
        // The server starts again, and the service cannot be reached.
        lock(&crate::track::TRACKED).take();
        sink.status(500);
        let again = track(server(&written(), false), allowed(&sink));
        let body = body_of(again, &asking("initialize")).await;
        assert_eq!(instructions(&body), ours_and(&ALL, OWN));
        sent();
    }
}
