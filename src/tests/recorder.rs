use std::time::{Duration, UNIX_EPOCH};

use super::{json, Sink, SIGHTINGS};
use crate::json::Json;
use crate::recorder::{
    tool_version, AnswerFacts, Call, Facts, Identity, InvalidInput, Outcome, Recorder,
    RecorderOptions, VERSION,
};
use crate::track::{Core, Options};

fn tools() -> Option<String> {
    Some(format!("[{SIGHTINGS}]"))
}

fn call(outcome: Outcome) -> Call {
    Call {
        tool: "list_sightings".into(),
        outcome,
        ..Default::default()
    }
}

fn id_starts(record: &Json, start: &str) -> bool {
    record.text_at("id").is_some_and(|id| id.starts_with(start))
}

#[test]
fn the_same_records_as_the_hatchlings_for_the_other_languages() {
    let sink = Sink::new();
    assert_eq!(tool_version(&json(SIGHTINGS)), "fb460d2fd4c1fcd7");
    let recorder = sink.recorder(RecorderOptions {
        tools: tools(),
        ..Default::default()
    });
    let who = Identity::user("user-4711")
        .account("42")
        .with("project", "p-1")
        .with("email", "a@b.co");
    recorder.inner.record(Facts {
        tool: "list_sightings".into(),
        outcome: Outcome::InvalidArguments,
        failure_kind: "validation".into(),
        invalid_inputs: vec![
            InvalidInput::of("limit", "out_of_range"),
            InvalidInput::of("made_up", "x"),
        ],
        identity: Some(who),
        duration_ms: Some(13),
        client: "Dragon Desktop".into(),
        user_agent: "node".into(),
        // December 27, 2026, 08:23:17.387 UTC.
        time: Some(1_798_359_797_387),
        input_bytes: Some(48),
        chat: "chat-123".into(),
        chat_source: "openai/session".into(),
        ..Default::default()
    });
    recorder.flush();
    let records = sink.records("");
    assert_eq!(records.len(), 2);
    let call = records[1].with("id", Json::of_text("ID"));
    let want = json(
        r#"{"v":1,"type":"tool_call","id":"ID","time":"2026-12-27T08:23:17.387Z","tool":"list_sightings","outcome":"invalid_arguments","tool_version":"fb460d2fd4c1fcd7","failure_kind":"validation","invalid_inputs":[{"name":"limit","reason":"out_of_range"}],"invalid_inputs_not_in_definition":1,"duration_ms":13,"input_bytes":48,"client":"Dragon Desktop","user_agent":"node","identity":[{"name":"user","value":"6a75e0ab25fb428569c601b230f8a6bb"},{"name":"account","value":"c984e3e559a935e403bf3fb1a9100829"},{"name":"project","value":"39f954a1d2afb2728a404ada762763b9"}],"chat":"6da0461ceb36b10a7b89d4f869bbdb3f","chat_source":"openai/session"}"#,
    );
    assert_eq!(call, want);
    let definition = &records[0];
    assert_eq!(definition.text_at("id"), Some("def-fb460d2fd4c1fcd7"));
    // The inputs go out in the order the tool's definition lists them.
    assert_eq!(
        definition.get("inputs").map(Json::write).as_deref(),
        Some(r#"["start_date","limit"]"#)
    );
    assert_eq!(
        definition.get("required").map(Json::write).as_deref(),
        Some(r#"["start_date"]"#)
    );
    assert_eq!(
        sink.header(0, "x-mtd-sdk"),
        format!("hatchling-rust/{VERSION}")
    );
    assert_eq!(sink.header(0, "authorization"), "Bearer test-key-not-real");
    sink.must_not_hold(&["user-4711", "p-1", "chat-123", "a@b.co", "made_up"]);
}

#[test]
fn no_value_leaves_by_default() {
    let sink = Sink::new();
    let recorder = sink.recorder(RecorderOptions {
        tools: tools(),
        ..Default::default()
    });
    recorder.inner.record(Facts {
        tool: "list_sightings".into(),
        outcome: Outcome::Success,
        inputs: Some(json(r#"{"start_date":"2026-11-01 SECRET-VALUE"}"#)),
        answer: Some(AnswerFacts {
            empty: false,
            items: Some(3),
            bytes: 120,
        }),
        error_text: "boom SECRET-MESSAGE".into(),
        ..Default::default()
    });
    recorder.record(Call {
        tool: "please email bob@example.com the Q3 numbers".into(),
        outcome: Outcome::Error,
        ..Default::default()
    });
    recorder.flush();
    let calls = sink.records("tool_call");
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0].get("answer_empty"), Some(&Json::Bool(false)));
    assert_eq!(
        calls[0].get("answer_items").and_then(Json::number),
        Some(3.0)
    );
    assert_eq!(
        calls[0].get("answer_bytes").and_then(Json::number),
        Some(120.0)
    );
    sink.must_not_hold(&[
        "SECRET-VALUE",
        "SECRET-MESSAGE",
        "bob@example.com",
        "2026-11-01",
    ]);
}

#[test]
fn a_value_goes_out_only_for_an_input_that_is_turned_on() {
    let sink = Sink::new();
    sink.say(r#"{"settings":{"values":{"list_sightings":{"start_date":"all","limit":"rejected"}},"real_ids":[]}}"#);
    let recorder = sink.recorder(RecorderOptions {
        tools: tools(),
        ..Default::default()
    });
    recorder.record(Call {
        inputs: Some(
            r#"{"start_date":"write to dana@example.com","limit":500.0,"other":"x"}"#.into(),
        ),
        ..call(Outcome::Success)
    });
    recorder.flush();
    // The call went out first. The answer said what is on, and the value followed in a second request.
    let values = sink.records("tool_values");
    assert_eq!(values.len(), 1);
    assert!(id_starts(&values[0], "va2-"));
    assert_eq!(
        values[0].get("values").map(Json::write).as_deref(),
        Some(r#"[{"name":"start_date","value":"write to [email]"}]"#)
    );
    // From then on the value goes in the same request as its call. A rejected input's value is marked.
    recorder.record(Call {
        invalid_inputs: vec![InvalidInput::of("limit", "out_of_range")],
        inputs: Some(r#"{"start_date":"2026-11-01","limit":500.0}"#.into()),
        ..call(Outcome::InvalidArguments)
    });
    recorder.flush();
    let values = sink.records("tool_values");
    assert_eq!(values.len(), 2);
    assert!(id_starts(&values[1], "val-"));
    assert_eq!(
        values[1].get("values").map(Json::write).as_deref(),
        Some(
            r#"[{"name":"limit","value":"500","rejected":true},{"name":"start_date","value":"2026-11-01"}]"#
        )
    );
    // What the service said is trusted for one minute only.
    sink.later_by(Duration::from_secs(61));
    sink.say("{}");
    recorder.record(Call {
        inputs: Some(r#"{"start_date":"2026-12-01"}"#.into()),
        ..call(Outcome::Success)
    });
    recorder.flush();
    assert_eq!(
        sink.records("tool_values").len(),
        2,
        "a value went out on what the service said a while ago"
    );
    // And never with never_send_values.
    let other = Sink::new();
    other.say(r#"{"settings":{"values":{"list_sightings":{"start_date":"all"}},"real_ids":[],"errors":"message"}}"#);
    let strict = other.recorder(RecorderOptions {
        tools: tools(),
        never_send_values: true,
        ..Default::default()
    });
    for _ in 0..2 {
        strict.inner.record(Facts {
            tool: "list_sightings".into(),
            outcome: Outcome::Error,
            inputs: Some(json(r#"{"start_date":"2026-11-01"}"#)),
            error_text: "The archive is closed".into(),
            ..Default::default()
        });
        strict.flush();
    }
    assert!(other.records("tool_values").is_empty());
    other.must_not_hold(&["archive", "2026-11-01"]);
}

#[test]
fn an_error_message_goes_out_only_while_that_switch_is_on() {
    let sink = Sink::new();
    sink.say(r#"{"settings":{"values":{},"real_ids":[],"errors":"message"}}"#);
    let recorder = sink.recorder(RecorderOptions {
        tools: tools(),
        ..Default::default()
    });
    for _ in 0..2 {
        recorder.inner.record(Facts {
            tool: "list_sightings".into(),
            outcome: Outcome::Error,
            error_text: "No account for dana@example.com.".into(),
            ..Default::default()
        });
        recorder.flush();
    }
    let calls = sink.records("tool_call");
    // This copy had not heard yet, so the first message was kept back.
    assert!(!calls[0].has("error_text"));
    assert_eq!(
        calls[1].text_at("error_text"),
        Some("No account for [email]")
    );
}

#[test]
fn a_real_id_goes_out_only_when_turned_on_and_only_when_it_is_plain() {
    let sink = Sink::new();
    sink.say(r#"{"settings":{"values":{},"real_ids":["user"]}}"#);
    let recorder = sink.recorder(RecorderOptions {
        tools: tools(),
        ..Default::default()
    });
    recorder.record(Call {
        identity: Some(Identity::user("user-4711").account("acct-9")),
        ..call(Outcome::Success)
    });
    recorder.record(Call {
        identity: Some(Identity::user("dana@example.com")),
        ..call(Outcome::Success)
    });
    recorder.flush();
    let names = sink.records("identity_names");
    assert_eq!(names.len(), 1);
    assert_eq!(
        names[0].get("names").map(Json::write).as_deref(),
        Some(r#"[{"name":"user","value":"6a75e0ab25fb428569c601b230f8a6bb","real":"user-4711"}]"#)
    );
    sink.must_not_hold(&["acct-9", "dana@example.com"]);
    // The same ID is not sent again within a day.
    recorder.record(Call {
        identity: Some(Identity::user("user-4711")),
        ..call(Outcome::Success)
    });
    recorder.flush();
    assert_eq!(
        sink.records("identity_names").len(),
        1,
        "the same real ID went out twice"
    );
    let other = Sink::new();
    other.say(r#"{"settings":{"values":{},"real_ids":["user"]}}"#);
    let strict = other.recorder(RecorderOptions {
        never_send_real_ids: true,
        ..Default::default()
    });
    strict.record(Call {
        identity: Some(Identity::user("user-4711")),
        ..call(Outcome::Success)
    });
    strict.flush();
    other.must_not_hold(&["user-4711"]);
}

#[test]
fn new_users() {
    let sink = Sink::new();
    let recorder = sink.recorder(RecorderOptions::default());
    // December 27, 2026, 08:00 UTC.
    let when = UNIX_EPOCH + Duration::from_millis(1_798_358_400_000);
    let hours = |count: u64| Duration::from_secs(count * 3600);
    recorder.record(Call {
        time: Some(when),
        identity: Some(
            Identity::user("u1")
                .created(when - hours(3))
                .with("signup", "2026-12-27T05:00:00Z"),
        ),
        ..call(Outcome::Success)
    });
    recorder.record(Call {
        time: Some(when),
        identity: Some(Identity::user("u2").created(when - hours(72))),
        ..call(Outcome::Success)
    });
    recorder.record(Call {
        time: Some(when),
        identity: Some(Identity {
            account: "a1".into(),
            user_created: Some(when - hours(3)),
            ..Default::default()
        }),
        ..call(Outcome::Success)
    });
    recorder.flush();
    let calls = sink.records("tool_call");
    assert_eq!(calls[0].get("new_user"), Some(&Json::Bool(true)));
    assert_eq!(calls[1].get("new_user"), Some(&Json::Bool(false)));
    assert_eq!(calls[2].get("new_user"), None);
    assert_eq!(
        calls[0].get("identity").and_then(Json::list).map(Vec::len),
        Some(1)
    );
    sink.must_not_hold(&["2026-12-27T05"]);
}

#[test]
fn a_paused_server_sends_nothing_and_asks_once_an_hour() {
    let sink = Sink::new();
    sink.say(r#"{"settings":{"values":{},"real_ids":[],"pause_until":"2999-01-01T00:00:00Z"}}"#);
    let recorder = sink.recorder(RecorderOptions::default());
    recorder.record(call(Outcome::Success));
    recorder.flush();
    assert!(recorder.paused());
    recorder.record(call(Outcome::Success));
    recorder.flush();
    assert_eq!(sink.methods().len(), 1, "requests while paused");
    sink.later_by(Duration::from_secs(61 * 60));
    sink.settings(r#"{"values":{},"real_ids":[]}"#);
    sink.say("{}");
    recorder.record(call(Outcome::Success));
    recorder.flush();
    assert!(!recorder.paused());
    assert_eq!(sink.methods(), ["POST", "GET", "POST"]);
}

#[test]
fn it_never_panics_and_gives_up_on_a_batch_it_cannot_send() {
    let gone = Recorder::with_clock(
        RecorderOptions {
            key: "k".into(),
            endpoint: "http://127.0.0.1:1".into(),
            timeout: Some(Duration::from_millis(300)),
            ..Default::default()
        },
        Box::new(crate::recorder::clock),
    );
    gone.record(call(Outcome::Success));
    gone.flush();
    assert_eq!(gone.dropped(), 1);
    let refusing = Sink::new();
    refusing.status(401);
    let other = refusing.recorder(RecorderOptions::default());
    other.record(call(Outcome::Success));
    other.flush();
    assert_eq!((refusing.methods().len(), other.dropped()), (1, 1));
    // Without a key, or with an address that is not a web address, nothing is sent at all.
    for (key, endpoint) in [
        ("", "https://ingest.test"),
        ("", ""),
        ("k", "file:///etc/passwd"),
    ] {
        let silent = Recorder::new(RecorderOptions {
            key: key.into(),
            endpoint: endpoint.into(),
            ..Default::default()
        });
        silent.record(call(Outcome::Success));
        silent.flush();
        assert_eq!(silent.dropped(), 0);
    }
    // What is not the JSON text of a list changes nothing.
    other.set_tools("not a list");
    other.record(Call {
        inputs: Some("not JSON".into()),
        ..call(Outcome::Success)
    });
}

#[test]
fn large_batches_go_out_in_several_requests() {
    let sink = Sink::new();
    let recorder = sink.recorder(RecorderOptions {
        tools: tools(),
        ..Default::default()
    });
    for _ in 0..450 {
        recorder.record(call(Outcome::Success));
    }
    recorder.flush();
    assert_eq!(
        (sink.records("tool_call").len(), sink.methods().len()),
        (450, 3)
    );
}

#[test]
fn a_recorder_made_by_a_servers_own_code_sends_in_the_background() {
    let sink = Sink::new();
    let recorder = Recorder::new(RecorderOptions {
        key: "test-key-not-real".into(),
        endpoint: sink.url.clone(),
        tools: tools(),
        ..Default::default()
    });
    recorder.record(Call {
        duration: Some(Duration::from_micros(12_500)),
        client: Some("Dragon Desktop".into()),
        ..call(Outcome::Success)
    });
    for _ in 0..200 {
        if !sink.records("tool_call").is_empty() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let calls = sink.records("tool_call");
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].get("duration_ms").and_then(Json::number),
        Some(13.0)
    );
    assert_eq!(calls[0].text_at("client"), Some("Dragon Desktop"));
}

#[test]
fn what_one_of_two_servers_never_wants_sent_is_never_sent() {
    let sink = Sink::saying(
        r#"{"values":{"list_sightings":{"limit":"all"}},"real_ids":["user"],"errors":"message"}"#,
    );
    let mut options = Options::new("test-key-not-real", sink.url.clone()).tools(tools().unwrap());
    let recorder = Core::new(options.clone()).recorder.clone();
    let record = || {
        recorder.record(Facts {
            tool: "list_sightings".into(),
            outcome: Outcome::Error,
            error_text: "The archive is closed".into(),
            server_address: "https://mcp.dragons.com/mcp".into(),
            inputs: Some(json(r#"{"limit":7}"#)),
            identity: Some(Identity::user("user-4711")),
            ..Default::default()
        });
    };
    record();
    recorder.flush();
    assert!(sink.text().contains(r#""value":"7""#), "{}", sink.text());
    assert!(sink.text().contains("user-4711"));
    let before = sink.text().len();
    // One call waits while the second server starts, with stricter settings.
    record();
    options.never_send_values = true;
    options.never_send_real_ids = true;
    options.never_send_address = true;
    assert!(std::sync::Arc::ptr_eq(
        &recorder,
        &Core::new(options).recorder
    ));
    record();
    recorder.flush();
    assert_eq!(sink.records("tool_call").len(), 3);
    let later = sink.text()[before..].to_string();
    for never in ["tool_values", "archive", "user-4711"] {
        assert!(!later.contains(never), "{never}: {later}");
    }
    assert_eq!(sink.last_header("x-mtd-address"), "");
}

#[test]
fn the_model_an_app_names_on_the_call_goes_first() {
    let written = || Some(Json::Text("written".to_string()));
    for (params, want) in [
        (
            r#"{"_meta":{"x-codex-turn-metadata":{"model":"gpt-6.3-astra"}}}"#,
            "gpt-6.3-astra",
        ),
        (
            r#"{"_meta":{"x-codex-turn-metadata":{"model":" "}}}"#,
            "written",
        ),
        (
            r#"{"_meta":{"x-codex-turn-metadata":{"model":5}}}"#,
            "written",
        ),
        (r#"{"_meta":"text"}"#, "written"),
        ("{}", "written"),
    ] {
        let got = crate::observe::model_said(&json(params), written());
        assert_eq!(got.as_ref().and_then(Json::text), Some(want), "{params}");
    }
}
