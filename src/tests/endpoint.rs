//! The address to send to: what is made safe, what is refused, and what the log says.

use std::io::{Read, Write};

use super::{call, case_file, sent, STRAYED};
use crate::recorder::{
    clean_endpoint, lock, Call, Outcome, Recorder, RecorderOptions, DEFAULT_ENDPOINT,
};
use crate::stdio::track_stdio;
use crate::track::Options;

fn a_call() -> Call {
    Call {
        tool: "list_sightings".into(),
        outcome: Outcome::Success,
        ..Default::default()
    }
}

#[test]
fn every_address_in_the_shared_list_of_cases() {
    let file = case_file("endpoint-cases.json");
    let cases = file.list().expect("a list");
    assert!(cases.len() > 30);
    for case in cases {
        // Here an address that is not given is an empty text.
        let given = case.text_at("given").unwrap_or("");
        assert_eq!(
            clean_endpoint(given).as_deref(),
            case.text_at("sendsTo"),
            "{given:?}"
        );
    }
    // Letters that only look plain, and a very long address.
    let long = format!("https://{}.test", "a".repeat(500));
    for given in [
        "http\u{17f}://ingest.test",
        "https://ingest.te\u{17f}t",
        &long,
    ] {
        assert_eq!(clean_endpoint(given), None, "{given:?}");
    }
}

#[test]
fn with_only_a_key_everything_goes_to_the_usual_address() {
    // Nothing leaves this computer: every request of a check passes "stays_here" first.
    let asked = format!("{}\n", call(1, r#"{"start_date":"2026-11-01"}"#));
    let (mut reader, mut writer) = track_stdio(
        asked.as_bytes(),
        Vec::new(),
        Options::with_key("only-a-key").allow_app_switches(),
    );
    reader
        .read_to_end(&mut Vec::new())
        .expect("the reader reads");
    writer
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[]}}\n")
        .expect("the writer writes");
    let recorder = Recorder::new(RecorderOptions {
        key: "only-a-key".into(),
        ..Default::default()
    });
    recorder.record(a_call());
    sent();
    let asked_for = lock(&STRAYED).clone();
    for address in ["/v1/records", "/v1/settings"] {
        assert!(asked_for.contains(&format!("{DEFAULT_ENDPOINT}{address}")));
    }
}

#[test]
fn two_ways_to_write_one_address_are_one_address() {
    for given in ["HTTP://ingest.test:80/", " ingest.test "] {
        let ready = Options::new("k", given).ready().expect("usable");
        assert_eq!(ready.endpoint, "https://ingest.test");
    }
    assert!(Options::new("", "").ready().is_none());
    assert!(Options::new("k", "mtd_secret_key").ready().is_none());
}

#[test]
fn a_wrong_address_sends_nothing_never_breaks_the_server_and_standard_error_says_so_once() {
    const NAME: &str = "tests::endpoint::a_wrong_address_sends_nothing_never_breaks_the_server_and_standard_error_says_so_once";
    if std::env::var_os("MINDTHEDRAGONS_TEST_WRONG_ADDRESS").is_none() {
        // What a program says on standard error is seen from outside only, so this check starts itself once more.
        let program = std::env::current_exe().expect("this program");
        let ran = std::process::Command::new(program)
            .args(["--exact", NAME, "--nocapture"])
            .env("MINDTHEDRAGONS_TEST_WRONG_ADDRESS", "1")
            .output()
            .expect("it runs");
        let (out, said) = (
            String::from_utf8_lossy(&ran.stdout),
            String::from_utf8_lossy(&ran.stderr),
        );
        assert!(ran.status.success(), "{out}\n{said}");
        assert!(out.contains("1 passed"), "{out}");
        assert_eq!(said, "Mind the Dragons: the \"endpoint\" setting is not a web address, so nothing is sent. Leave it out, or use https://ingest.mindthedragons.com\n");
        assert!(!out.contains("Mind the Dragons") && !out.contains("mtd_secret_key"));
        return;
    }
    let asked = format!("{}\n", call(1, r#"{"mindthedragons_like":1}"#));
    for _ in 0..3 {
        let (mut reader, mut writer) = track_stdio(
            asked.as_bytes(),
            Vec::new(),
            Options::new("k", "mtd_secret_key").allow_app_switches(),
        );
        let mut read = String::new();
        reader.read_to_string(&mut read).expect("the reader reads");
        writer.write_all(b"an answer\n").expect("the writer writes");
        assert_eq!(
            (read.as_str(), writer.get_ref().as_slice()),
            (asked.as_str(), b"an answer\n".as_slice())
        );
    }
    #[cfg(feature = "tower")]
    for _ in 0..3 {
        let _ = crate::web::track((), Options::new("k", "mtd_secret_key"));
        let _ = crate::web::layer(Options::new("k", "mtd_secret_key"));
    }
    let recorder = Recorder::new(RecorderOptions {
        key: "k".into(),
        endpoint: "ftp://ingest.test".into(),
        ..Default::default()
    });
    recorder.record(a_call());
    recorder.flush();
    recorder.inner.refresh();
    sent();
    assert_eq!(*lock(&STRAYED), Vec::<String>::new());
}
