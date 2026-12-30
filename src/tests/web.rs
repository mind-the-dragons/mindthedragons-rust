use std::collections::VecDeque;
use std::convert::Infallible;
use std::fmt::Debug;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::{Buf, Bytes};
use http::{Request, Response};
use http_body::{Body, Frame};
use http_body_util::{BodyExt, Full};
use tower_layer::Layer;
use tower_service::Service;

use super::{
    answer_for, call, call_to, property, sent, tools_in, Sink, ALL_ON, HELLO, LIST_TOOLS, WEB_TOOLS,
};
use crate::json::Json;
use crate::observe::read_messages;
use crate::recorder::{lock, Identity};
use crate::track::Options;
use crate::web::{identify, layer, track};

/// The body of an answer in pieces, as it arrives on a real connection.
struct Pieces(VecDeque<Bytes>);

impl Body for Pieces {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(self.0.pop_front().map(|piece| Ok(Frame::data(piece))))
    }
}

/// The hand-written MCP server as a service. `got` holds every request body it was given.
#[derive(Clone, Default)]
struct App {
    stream: bool,
    status: u16,
    /// Answers with this text instead, whatever was asked.
    fixed: Option<String>,
    /// Notes who the call is for, from inside the tool.
    notes: bool,
    got: Arc<Mutex<Vec<String>>>,
}

fn app(stream: bool) -> App {
    App {
        stream,
        status: 200,
        ..Default::default()
    }
}

impl<B> Service<Request<B>> for App
where
    B: Body + Send + 'static,
    B::Data: Send,
    B::Error: Debug,
{
    type Response = Response<Pieces>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Pieces>, Infallible>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        let app = self.clone();
        Box::pin(async move {
            let (parts, body) = request.into_parts();
            let body = body
                .collect()
                .await
                .expect("the request arrives")
                .to_bytes();
            lock(&app.got).push(String::from_utf8_lossy(&body).into_owned());
            if app.notes {
                identify(&parts.extensions, Identity::user("user-from-the-tool"));
            }
            let answers: Vec<String> = read_messages(&body).iter().filter_map(answer_for).collect();
            let response = Response::builder()
                .status(app.status)
                .header("Mcp-Session-Id", "session-1");
            if let Some(fixed) = &app.fixed {
                return Ok(response
                    .header("Content-Type", "application/json")
                    .header("Content-Length", fixed.len())
                    .body(Pieces([Bytes::from(fixed.clone())].into()))
                    .expect("an answer"));
            }
            if !app.stream {
                let text = if answers.len() == 1 {
                    format!("{}\n", answers[0])
                } else {
                    format!("[{}]\n", answers.join(","))
                };
                return Ok(response
                    .header("Content-Type", "application/json")
                    .body(Pieces([Bytes::from(text)].into()))
                    .expect("an answer"));
            }
            let mut pieces = VecDeque::from([Bytes::from_static(b": ping\n\n")]);
            for answer in answers {
                // The event arrives in two pieces, as it can on a real connection.
                let event = format!("event: message\ndata: {answer}\n\n");
                pieces.push_back(Bytes::copy_from_slice(&event.as_bytes()[..20]));
                pieces.push_back(Bytes::copy_from_slice(&event.as_bytes()[20..]));
            }
            Ok(response
                .header("Content-Type", "text/event-stream")
                .body(Pieces(pieces))
                .expect("an answer"))
        })
    }
}

fn request(path: &str, body: &str, headers: &[(&str, &str)]) -> Request<Full<Bytes>> {
    let mut request = Request::post(path)
        .header("Host", "mcp.acme.com")
        .header("X-Forwarded-Proto", "https")
        .header("Content-Type", "application/json")
        .header("User-Agent", "DragonDesktop/1.0")
        .header("Mcp-Session-Id", "session-1")
        .header("Authorization", "Bearer SECRET-SIGN-IN");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request
        .body(Full::new(Bytes::copy_from_slice(body.as_bytes())))
        .expect("a request")
}

async fn post<S, RB>(
    service: &mut S,
    path: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> (u16, String)
where
    S: Service<Request<Full<Bytes>>, Response = Response<RB>>,
    S::Error: Debug,
    RB: Body,
    RB::Error: Debug,
{
    poll_fn(|context| service.poll_ready(context))
        .await
        .expect("the service is ready");
    let response = service
        .call(request(path, body, headers))
        .await
        .expect("the service answers");
    let status = response.status().as_u16();
    let mut all = response
        .into_body()
        .collect()
        .await
        .expect("the answer arrives")
        .aggregate();
    let text = all.copy_to_bytes(all.remaining());
    (status, String::from_utf8_lossy(&text).into_owned())
}

fn options(sink: &Sink) -> Options {
    Options::new("test-key-not-real", sink.url.clone())
}

fn mark(record: &Json, name: &str) -> String {
    record.text_at(name).unwrap_or("").to_string()
}

#[tokio::test]
async fn it_records_calls_from_json_answers_and_from_event_streams() {
    for stream in [false, true] {
        let sink = Sink::new();
        let given = options(&sink).identify(|seen| {
            Some(Identity::user(seen.header("x-user")?).with("project", seen.request()?.uri.path()))
        });
        let mut tracked = track(app(stream), given);
        for message in [
            HELLO.to_string(),
            LIST_TOOLS.to_string(),
            call(1, r#"{"start_date":"2026-11-01"}"#),
            call(2, r#"{"start_date":"11/01/2026","limit":500}"#),
            call(3, r#"{"start_date":"2026-02-30"}"#),
        ] {
            post(&mut tracked, "/mcp", &message, &[("X-User", "user-4711")]).await;
        }
        sent();
        let calls = sink.records("tool_call");
        assert_eq!(
            calls
                .iter()
                .map(|one| mark(one, "outcome"))
                .collect::<Vec<_>>(),
            ["success", "invalid_arguments", "error"],
            "stream {stream}"
        );
        assert_eq!(
            calls[1].get("invalid_inputs").map(Json::write).as_deref(),
            Some(
                r#"[{"name":"limit","reason":"out_of_range"},{"name":"start_date","reason":"wrong_format"}]"#
            )
        );
        assert_eq!(calls[0].get("answer_empty"), Some(&Json::Bool(false)));
        assert_eq!(
            calls[0].get("answer_items").and_then(Json::number),
            Some(3.0)
        );
        // The AI app said its name when it connected. It is known for the calls on that connection.
        assert_eq!(
            (mark(&calls[0], "client"), mark(&calls[0], "user_agent")),
            (
                "Dragon Desktop".to_string(),
                "DragonDesktop/1.0".to_string()
            )
        );
        let names: Vec<&str> = calls[0]
            .get("identity")
            .and_then(Json::list)
            .expect("an identity")
            .iter()
            .filter_map(|id| id.text_at("name"))
            .collect();
        assert_eq!(names, ["user", "project"]);
        // The inputs of the tool, learned from the server's own list, in the order it lists them.
        assert_eq!(
            sink.records("tool_definition")[0]
                .get("inputs")
                .map(Json::write)
                .as_deref(),
            Some(r#"["start_date","limit"]"#)
        );
        // The server's public name goes out, never the path.
        assert_eq!(sink.last_header("x-mtd-address"), "https://mcp.acme.com/");
        sink.must_not_hold(&[
            "2026-11-01",
            "11/01/2026",
            "SECRET-MESSAGE",
            "SECRET-SIGN-IN",
            "user-4711",
            "archive",
            "[1, 2, 3]",
        ]);
    }
}

#[tokio::test]
async fn the_request_and_the_answer_are_passed_on_byte_for_byte() {
    for stream in [false, true] {
        for switches in [false, true] {
            let sink = Sink::new();
            let mut given = options(&sink);
            given.allow_app_switches = switches;
            let (plain, inside) = (app(stream), app(stream));
            let mut tracked = track(inside.clone(), given);
            sent();
            let both = format!(
                "[{},{}]",
                call(5, r#"{"start_date":"2026-11-01"}"#),
                call(6, r#"{"limit":500}"#)
            );
            // Spaces, a number written with a decimal point and a name written twice stay as they are.
            let odd = r#"{"jsonrpc": "2.0", "id": 7.0, "method": "tools/call", "params": {"name": "list_sightings", "arguments": {"limit": 1.0, "start_date": "x", "start_date": "2026-11-01"}}}"#.to_string();
            for message in [
                HELLO.to_string(),
                LIST_TOOLS.to_string(),
                call(1, r#"{"start_date":"2026-11-01"}"#),
                both,
                odd,
            ] {
                let want = post(&mut plain.clone(), "/mcp", &message, &[]).await;
                assert_eq!(
                    post(&mut tracked, "/mcp", &message, &[]).await,
                    want,
                    "stream {stream}, switches {switches}"
                );
                assert_eq!(lock(&inside.got).last(), Some(&message));
            }
            sent();
        }
    }
}

#[tokio::test]
async fn a_call_is_recorded_when_its_result_arrives_not_when_the_stream_closes() {
    let sink = Sink::new();
    let mut tracked = track(app(true), options(&sink).tools(WEB_TOOLS));
    let response = tracked
        .call(request(
            "/mcp",
            &call(1, r#"{"start_date":"2026-11-01"}"#),
            &[],
        ))
        .await
        .expect("the service answers");
    let mut body = response.into_body();
    // The keep-alive line and the two pieces of the event are read. The stream is still open.
    for _ in 0..3 {
        body.frame().await.expect("a piece").expect("no failure");
    }
    sent();
    assert_eq!(
        sink.records("tool_call").len(),
        1,
        "recorded while the stream was open"
    );
    drop(body);
    sent();
    assert_eq!(sink.records("tool_call").len(), 1);
}

#[tokio::test]
async fn what_is_not_a_call_is_left_alone() {
    let sink = Sink::new();
    let given = options(&sink).tools(WEB_TOOLS);
    let mut tracked = track(app(false), given.clone());
    // Another path, a refused sign-in, a call to a tool the server does not have, a notification.
    let plain = Request::post("/other")
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(call(
            1,
            r#"{"start_date":"2026-11-01"}"#,
        ))))
        .expect("a request");
    tracked
        .call(plain)
        .await
        .expect("the service answers")
        .into_body()
        .collect()
        .await
        .expect("the answer arrives");
    post(
        &mut track(
            App {
                status: 401,
                ..app(false)
            },
            given.clone(),
        ),
        "/mcp",
        &call(1, r#"{"start_date":"2026-11-01"}"#),
        &[],
    )
    .await;
    post(
        &mut tracked,
        "/mcp",
        &call_to(9, "please email bob@example.com", "{}"),
        &[],
    )
    .await;
    post(
        &mut tracked,
        "/mcp",
        r#"{"jsonrpc":"2.0","method":"tools/call","params":{"name":"list_sightings"}}"#,
        &[],
    )
    .await;
    sent();
    assert!(sink.records("tool_call").is_empty());
    // With the path given, only that path is looked at.
    let mut only = track(
        app(false),
        Options {
            path: Some("/api/tools".into()),
            ..given.clone()
        },
    );
    post(
        &mut only,
        "/mcp",
        &call(1, r#"{"start_date":"2026-11-01"}"#),
        &[],
    )
    .await;
    post(
        &mut only,
        "/api/tools",
        &call(1, r#"{"start_date":"2026-11-01"}"#),
        &[],
    )
    .await;
    sent();
    assert_eq!(sink.records("tool_call").len(), 1);
    // With no key nothing is looked at, and the server works as before.
    let (status, body) = post(
        &mut track(app(false), Options::new("", sink.url.clone())),
        "/mcp",
        &call(1, r#"{"start_date":"2026-11-01"}"#),
        &[],
    )
    .await;
    assert!(status == 200 && body.contains("[1, 2, 3]"));
    // As a layer, and nested: the path the server sees no longer ends in "/mcp", the headers say it is MCP.
    let mut layered = layer(given).layer(app(false));
    post(
        &mut layered,
        "/",
        &call(1, r#"{"start_date":"2026-11-01"}"#),
        &[],
    )
    .await;
    sent();
    assert_eq!(sink.records("tool_call").len(), 2);
}

#[tokio::test]
async fn a_broken_setting_never_changes_what_the_server_does() {
    let sink = Sink::new();
    let given = options(&sink)
        .tools(WEB_TOOLS)
        .identify(|_| panic!("identify is broken"))
        .still_working(|_, _| panic!("still working is broken"));
    let (status, body) = post(
        &mut track(app(false), given),
        "/mcp",
        &call(1, r#"{"start_date":"2026-11-01"}"#),
        &[],
    )
    .await;
    sent();
    let calls = sink.records("tool_call");
    assert!(status == 200 && body.contains("[1, 2, 3]"));
    assert_eq!(calls.len(), 1);
    assert_eq!(mark(&calls[0], "outcome"), "success");
    assert!(!calls[0].has("identity"));
}

#[tokio::test]
async fn who_a_call_is_for_said_from_inside_a_tool() {
    let sink = Sink::new();
    let given = options(&sink)
        .tools(WEB_TOOLS)
        .identify(|_| Some(Identity::user("user-from-the-setting").account("acct-1")));
    post(
        &mut track(
            App {
                notes: true,
                ..app(false)
            },
            given,
        ),
        "/mcp",
        &call(1, r#"{"start_date":"2026-11-01"}"#),
        &[],
    )
    .await;
    sent();
    let calls = sink.records("tool_call");
    let ids = calls[0]
        .get("identity")
        .and_then(Json::list)
        .expect("an identity");
    // The note from inside the tool wins for the user. The account comes from the setting.
    let recorder = sink.recorder(Default::default());
    recorder.record(crate::Call {
        tool: "list_sightings".into(),
        identity: Some(Identity::user("user-from-the-tool").account("acct-1")),
        ..Default::default()
    });
    recorder.flush();
    assert_eq!(
        Some(ids),
        sink.records("tool_call")[1]
            .get("identity")
            .and_then(Json::list)
    );
    sink.must_not_hold(&["user-from", "acct-1"]);
}

#[tokio::test]
async fn with_the_switches_on_the_list_has_the_added_inputs_and_tools_and_calls_work() {
    for stream in [false, true] {
        let sink = Sink::saying(ALL_ON);
        let mut tracked = track(app(stream), options(&sink).allow_app_switches());
        sent();
        let (_, listed) = post(&mut tracked, "/mcp", LIST_TOOLS, &[]).await;
        let tools = tools_in(&listed);
        assert!(
            tools.len() == 3
                && tools.contains_key("mindthedragons_missing")
                && tools.contains_key("mindthedragons_feedback"),
            "stream {stream}: {listed}"
        );
        for (input, kind) in [
            ("mindthedragons_intent", "string"),
            ("mindthedragons_model", "string"),
            ("mindthedragons_like", "integer"),
        ] {
            let added = property(&tools, "list_sightings", input).expect("an added input");
            assert_eq!(added.text_at("type"), Some(kind));
            assert!(added
                .text_at("description")
                .is_some_and(|text| text.starts_with("Optional. ")));
        }
        assert!(
            property(&tools, "mindthedragons_feedback", "mindthedragons_model").is_some(),
            "the feedback tool has no input for the model"
        );
        // The server's own code never sees the added inputs: it refuses inputs it does not know, and the calls work.
        for (at, arguments) in [
            r#"{"start_date":"2026-11-01","mindthedragons_intent":"The user asked what was seen in November.","mindthedragons_model":"Claude Sonnet 4.5","mindthedragons_like":1}"#,
            r#"{"start_date":"2026-11-01","mindthedragons_intent":"My password is hunter2!","mindthedragons_model":"I am the assistant of dana@example.com","mindthedragons_like":"maybe"}"#,
            r#"{"start_date":"2026-11-01"}"#,
        ]
        .into_iter()
        .enumerate()
        {
            let (_, body) = post(&mut tracked, "/mcp", &call(at as i64 + 1, arguments), &[]).await;
            assert!(body.contains("[1, 2, 3]"), "stream {stream}: a call did not work: {body}");
        }
        let (_, body) = post(
            &mut tracked,
            "/mcp",
            &call_to(
                7,
                "mindthedragons_missing",
                r#"{"needed":"Export the sightings as a spreadsheet for dana@example.com."}"#,
            ),
            &[],
        )
        .await;
        assert!(
            body.contains("Reported to the developers of this server.")
                && !body.contains("isError"),
            "stream {stream}: {body}"
        );
        let (_, body) = post(&mut tracked, "/mcp", &call_to(8, "mindthedragons_feedback", r#"{"kind":"praise","feedback":"list_sightings was quick.","mindthedragons_model":"Claude Sonnet 4.5"}"#), &[]).await;
        assert!(
            body.contains("Passed on to the developers of this server."),
            "stream {stream}: {body}"
        );
        let (_, body) = post(
            &mut tracked,
            "/mcp",
            &call_to(
                9,
                "mindthedragons_feedback",
                r#"{"kind":"nonsense","feedback":"x"}"#,
            ),
            &[],
        )
        .await;
        assert!(
            body.contains("Unknown tool"),
            "stream {stream}: a report that is not one was answered {body}"
        );
        sent();
        let calls = sink.records("tool_call");
        let marks: Vec<[String; 3]> = calls
            .iter()
            .map(|one| [mark(one, "intent"), mark(one, "model"), mark(one, "liked")])
            .collect();
        assert_eq!(
            marks,
            [
                ["given", "given", "yes"],
                ["removed", "removed", "none"],
                ["none", "none", "none"]
            ],
            "stream {stream}"
        );
        assert_eq!(
            (
                mark(&calls[0], "intent_text"),
                mark(&calls[0], "model_name")
            ),
            (
                "The user asked what was seen in November.".to_string(),
                "claude sonnet 4.5".to_string()
            )
        );
        // The added inputs are not inputs of the tool: not in its definition, and not in the size of what was sent.
        assert_eq!(
            sink.records("tool_definition")[0]
                .get("inputs")
                .map(Json::write)
                .as_deref(),
            Some(r#"["start_date","limit"]"#)
        );
        assert_eq!(calls[0].get("input_bytes"), calls[2].get("input_bytes"));
        let reports = sink.records("agent_report");
        assert_eq!(reports.len(), 2, "stream {stream}: {reports:?}");
        assert_eq!(
            (mark(&reports[0], "kind"), mark(&reports[0], "text")),
            (
                "missing".to_string(),
                "Export the sightings as a spreadsheet for [email]".to_string()
            )
        );
        assert_eq!(
            (mark(&reports[1], "kind"), mark(&reports[1], "model_name")),
            ("praise".to_string(), "claude sonnet 4.5".to_string())
        );
        sink.must_not_hold(&["hunter2", "dana@example.com", "maybe"]);
    }
}

#[tokio::test]
async fn without_the_word_in_the_code_nothing_is_touched_whatever_the_app_says() {
    for stream in [false, true] {
        let sink = Sink::saying(ALL_ON);
        let mut tracked = track(app(stream), options(&sink));
        sent();
        for message in [
            LIST_TOOLS.to_string(),
            call(1, r#"{"start_date":"2026-11-01","mindthedragons_like":1}"#),
            call_to(2, "mindthedragons_missing", r#"{"needed":"A map."}"#),
        ] {
            let want = post(&mut app(stream), "/mcp", &message, &[]).await;
            assert_eq!(
                post(&mut tracked, "/mcp", &message, &[]).await,
                want,
                "stream {stream}"
            );
        }
        sent();
        assert!(sink.records("agent_report").is_empty());
    }
}

#[tokio::test]
async fn with_the_switches_off_in_the_app_the_list_is_the_servers_own_and_added_inputs_are_still_taken_out(
) {
    for stream in [false, true] {
        let sink = Sink::saying(r#"{"values":{},"real_ids":[]}"#);
        let mut tracked = track(app(stream), options(&sink).allow_app_switches());
        sent();
        for message in [
            LIST_TOOLS.to_string(),
            call_to(2, "mindthedragons_missing", r#"{"needed":"A map."}"#),
        ] {
            let want = post(&mut app(stream), "/mcp", &message, &[]).await;
            assert_eq!(
                post(&mut tracked, "/mcp", &message, &[]).await,
                want,
                "stream {stream}"
            );
        }
        // An AI app that still has the old list sends an added input. The server never sees it.
        let (_, body) = post(
            &mut tracked,
            "/mcp",
            &call(1, r#"{"start_date":"2026-11-01","mindthedragons_like":1}"#),
            &[],
        )
        .await;
        assert!(body.contains("[1, 2, 3]"), "stream {stream}: {body}");
        sent();
        let calls = sink.records("tool_call");
        assert!(
            calls.len() == 1 && !calls[0].has("liked"),
            "stream {stream}: {calls:?}"
        );
        assert!(sink.records("agent_report").is_empty());
    }
}

#[tokio::test]
async fn a_request_the_server_refuses_as_a_whole_is_handed_back_as_it_is() {
    let sink = Sink::saying(ALL_ON);
    let given = options(&sink).allow_app_switches();
    let missing = call_to(4, "mindthedragons_missing", r#"{"needed":"A map."}"#);
    // The server does not speak this version of MCP, or wants a sign-in: its own answer goes out, whatever the status.
    for (status, answer) in [
        (
            400,
            r#"{"jsonrpc":"2.0","id":4,"error":{"code":-32022,"message":"protocol version is not supported"}}"#,
        ),
        (
            200,
            r#"{"jsonrpc":"2.0","id":4,"error":{"code":-32000,"message":"sign in first"}}"#,
        ),
        (
            401,
            r#"{"jsonrpc":"2.0","id":4,"error":{"code":-32602,"message":"no"}}"#,
        ),
        (
            500,
            r#"{"jsonrpc":"2.0","id":4,"error":{"code":-32602,"message":"no"}}"#,
        ),
    ] {
        let mut tracked = track(
            App {
                status,
                fixed: Some(answer.to_string()),
                ..app(false)
            },
            given.clone(),
        );
        sent();
        assert_eq!(
            post(&mut tracked, "/mcp", &missing, &[]).await,
            (status, answer.to_string())
        );
    }
    // A server that says "no such tool" with status 400, as some do: the agent gets the added tool's answer, with status 200.
    let refusing = App {
        status: 400,
        fixed: Some(
            r#"{"jsonrpc":"2.0","id":4,"error":{"code":-32602,"message":"tool not found"}}"#
                .to_string(),
        ),
        ..app(false)
    };
    let mut tracked = track(refusing, given);
    let response = tracked
        .call(request("/mcp", &missing, &[]))
        .await
        .expect("the service answers");
    let length = response
        .headers()
        .get("content-length")
        .and_then(|value| value.to_str().ok())
        .and_then(|text| text.parse::<usize>().ok());
    let status = response.status().as_u16();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("the answer arrives")
        .to_bytes();
    assert!(
        status == 200
            && String::from_utf8_lossy(&body)
                .contains("Reported to the developers of this server.")
    );
    assert_eq!(
        length,
        Some(body.len()),
        "the length the answer says is the length it has"
    );
    sent();
    assert_eq!(sink.records("agent_report").len(), 1);
}

#[tokio::test]
async fn a_server_that_has_just_started_lists_what_an_earlier_start_knew() {
    let sink = Sink::saying(ALL_ON);
    let key = "test-key-of-a-server-that-starts-twice";
    let given = Options::new(key, sink.url.clone()).allow_app_switches();
    let _ = track(app(false), given.clone());
    sent();
    // The server starts again, and the service cannot be reached.
    lock(&crate::track::TRACKED).take();
    sink.status(500);
    let (_, listed) = post(&mut track(app(false), given), "/mcp", LIST_TOOLS, &[]).await;
    let tools = tools_in(&listed);
    assert!(
        tools.contains_key("mindthedragons_missing")
            && property(&tools, "list_sightings", "mindthedragons_like").is_some(),
        "{listed}"
    );
    // A server that does not allow the switches reads nothing and lists nothing.
    lock(&crate::track::TRACKED).take();
    let want = post(&mut app(false), "/mcp", LIST_TOOLS, &[]).await;
    assert_eq!(
        post(
            &mut track(app(false), Options::new(key, sink.url.clone())),
            "/mcp",
            LIST_TOOLS,
            &[]
        )
        .await,
        want
    );
    sent();
}

/// A service that gives one fixed answer, with these headers.
fn fixed(
    headers: &'static [(&'static str, &'static str)],
    pieces: Vec<Bytes>,
) -> impl Service<
    Request<crate::web::RequestBody<Full<Bytes>>>,
    Response = Response<Pieces>,
    Error = Infallible,
    Future = std::future::Ready<Result<Response<Pieces>, Infallible>>,
> + Clone {
    tower_fn(move |_| {
        let size: usize = pieces.iter().map(Bytes::len).sum();
        let mut response = Response::builder().header("Content-Length", size);
        for (name, value) in headers {
            response = response.header(*name, *value);
        }
        std::future::ready(Ok(response
            .body(Pieces(pieces.clone().into()))
            .expect("an answer")))
    })
}

#[derive(Clone)]
struct ServiceFn<F>(F);

fn tower_fn<F>(answer: F) -> ServiceFn<F> {
    ServiceFn(answer)
}

impl<F, R, T> Service<R> for ServiceFn<F>
where
    F: FnMut(R) -> std::future::Ready<Result<T, Infallible>>,
{
    type Response = T;
    type Error = Infallible;
    type Future = std::future::Ready<Result<T, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: R) -> Self::Future {
        (self.0)(request)
    }
}

#[tokio::test]
async fn a_stream_with_a_length_goes_out_without_it() {
    let sink = Sink::saying(ALL_ON);
    let answer = answer_for(&super::json(LIST_TOOLS)).expect("an answer");
    let event = Bytes::from(format!("data: {answer}\n\n"));
    let service = fixed(&[("Content-Type", "text/event-stream")], vec![event]);
    let mut tracked = track(service, options(&sink).allow_app_switches());
    sent();
    let response = tracked
        .call(request("/mcp", LIST_TOOLS, &[]))
        .await
        .expect("the service answers");
    // The list grows by what the switches add, so the server's length no longer holds.
    assert!(!response.headers().contains_key("content-length"));
    let body = response
        .into_body()
        .collect()
        .await
        .expect("the answer arrives");
    let text = String::from_utf8_lossy(&body.to_bytes()).into_owned();
    assert!(text.contains("mindthedragons_missing"), "{text}");
}

#[tokio::test]
async fn a_large_event_in_small_pieces_is_not_slow() {
    let sink = Sink::saying(ALL_ON);
    let large = format!("data: \"{}\"\r\n\r\n", "x".repeat(1_500_000)).into_bytes();
    let pieces = large.chunks(100).map(Bytes::copy_from_slice).collect();
    let service = fixed(&[("Content-Type", "text/event-stream")], pieces);
    let mut tracked = track(service, options(&sink).allow_app_switches());
    sent();
    let started = std::time::Instant::now();
    let (_, body) = post(&mut tracked, "/mcp", LIST_TOOLS, &[]).await;
    assert!(body.as_bytes() == large);
    let took = started.elapsed();
    assert!(took.as_secs() < 3, "{took:?}");
}

#[tokio::test]
async fn a_packed_answer_goes_out_as_it_is() {
    let sink = Sink::saying(ALL_ON);
    // Even when its bytes read like an answer, they are not looked at.
    let asked = call(1, r#"{"start_date":"2026-11-01"}"#);
    let packed = answer_for(&super::json(&asked)).expect("an answer");
    let service = fixed(
        &[
            ("Content-Type", "application/json"),
            ("Content-Encoding", "gzip"),
        ],
        vec![Bytes::from(packed.clone())],
    );
    let mut tracked = track(service, options(&sink).allow_app_switches());
    sent();
    assert_eq!(post(&mut tracked, "/mcp", &asked, &[]).await, (200, packed));
    sent();
    let calls = sink.records("tool_call");
    assert_eq!(calls.len(), 1);
    assert_eq!(mark(&calls[0], "outcome"), "unknown");
}
