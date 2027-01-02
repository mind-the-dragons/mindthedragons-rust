//! Works out the facts of one tool call from the request and the answer, as MCP writes them.
//!
//! Everything here runs after the answer has gone out, on the Hatchling's own thread. It reads
//! inputs and outputs only in memory, on the customer's server, to work out facts: which tool,
//! whether the call was rejected, and which input was not valid. Only those facts are handed on.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use regex::Regex;

use crate::json::{cut_chars, number_text, utf16_length, Json};
use crate::recorder::{
    guarded, lock, AnswerFacts, Facts, Identity, Inner, InvalidInput, Outcome, CHAT_SOURCES,
};
use crate::track::Options;

/// An answer's text up to this size is read as JSON to count its items. A larger one is not.
const MAX_COUNTED_TEXT: usize = 100 * 1024;
/// At most this many parts of an answer are looked at to work out its size. Past that, no facts are sent.
const MAX_PARTS_MEASURED: usize = 10_000;
/// The size of what an agent sent goes out rounded up to a whole number of these.
const INPUT_SIZE_STEP: usize = 16;
/// The most characters of a failed call's message that are handed to the recorder, which cuts and filters it.
const MAX_FAILURE: usize = 1000;
const MAX_MESSAGE: usize = 4000;
/// How many patterns of tool definitions are kept ready to run.
const MAX_PATTERNS: usize = 500;

/// Gives the size of a value written as JSON, worked out without writing it, so that a very
/// large answer is never copied. `None` past 10,000 parts. A list that is longer than the parts
/// still allowed is not walked at all, so the work stays small however large the value is.
fn size_of(value: &Json) -> Option<usize> {
    fn measure(item: &Json, parts: &mut usize) -> Option<usize> {
        *parts += 1;
        if *parts > MAX_PARTS_MEASURED {
            return None;
        }
        Some(match item {
            Json::Text(text) => utf16_length(text) + 2,
            Json::Bool(true) | Json::Null => 4,
            Json::Bool(false) => 5,
            Json::Number(_) => item.number().map_or(4, |number| number_text(number).len()),
            Json::List(items) => {
                if items.len() > MAX_PARTS_MEASURED - *parts {
                    return None;
                }
                let mut total = 2 + items.len().saturating_sub(1);
                for one in items {
                    total += measure(one, parts)?;
                }
                total
            }
            Json::Object(pairs) => {
                let mut total = 2 + pairs.len().saturating_sub(1);
                for (key, one) in pairs {
                    total += measure(one, parts)? + utf16_length(key) + 3;
                }
                total
            }
        })
    }
    measure(value, &mut 0)
}

/// Says how many items a value holds: the length of a list, or of the only list in an object.
fn items_in(value: &Json) -> Option<usize> {
    match value {
        Json::List(items) => Some(items.len()),
        Json::Object(pairs) => {
            let mut lists = pairs.iter().filter_map(|(_, one)| one.list());
            let first = lists.next()?;
            lists.next().is_none().then_some(first.len())
        }
        _ => None,
    }
}

/// Gives facts about what a successful call sent back: whether the answer was empty, how many
/// items it held when that can be told, and its size. Only what MCP defines is looked at
/// ("content" and "structuredContent"), never words a server uses.
fn answer_facts_of(result: &Json) -> Option<AnswerFacts> {
    let bytes = size_of(result)?;
    let no_parts = Vec::new();
    let content = result
        .get("content")
        .and_then(Json::list)
        .unwrap_or(&no_parts);
    let structured = result.object_at("structuredContent");
    let mut items = structured.and_then(items_in);
    let texts: Vec<&str> = content
        .iter()
        .filter(|block| block.text_at("type") == Some("text"))
        .filter_map(|block| block.text_at("text"))
        .collect();
    if items.is_none()
        && content.len() == 1
        && texts.len() == 1
        && texts[0].len() <= MAX_COUNTED_TEXT
    {
        items = Json::read(texts[0].as_bytes()).as_ref().and_then(items_in);
    }
    let nothing_in_content = texts.len() == content.len()
        && texts
            .iter()
            .all(|text| text.len() <= 64 && matches!(text.trim(), "" | "[]" | "{}" | "null"));
    let nothing_structured = structured.and_then(Json::object).is_none_or(Vec::is_empty);
    Some(AnswerFacts {
        empty: items == Some(0) || (nothing_in_content && nothing_structured),
        items,
        bytes,
    })
}

/// Gives the size of what the agent sent as the tool's inputs. Only this number is handed on,
/// never an input. It is rounded up, because an exact size can tell two short values apart.
fn input_size(given: Option<&Json>) -> Option<usize> {
    let size = size_of(given.filter(|given| !given.is_null())?)?;
    Some(size.div_ceil(INPUT_SIZE_STEP) * INPUT_SIZE_STEP)
}

/// Gives the message a call that did not work answered with: the text the agent received. The
/// recorder filters it for secrets and sends it only while the customer has "error messages" on.
fn failure_text(rpc_error: Option<&Json>, result: Option<&Json>) -> String {
    if let Some(failed) = rpc_error {
        return cut_chars(failed.text_at("message").unwrap_or(""), MAX_FAILURE).to_string();
    }
    let Some(result) = result.filter(|result| result.get("isError").is_some_and(Json::is_true))
    else {
        return String::new();
    };
    let mut text = String::new();
    for block in result
        .get("content")
        .and_then(Json::list)
        .into_iter()
        .flatten()
    {
        let Some(piece) = block
            .text_at("text")
            .filter(|_| block.text_at("type") == Some("text"))
        else {
            continue;
        };
        if !text.is_empty() {
            text.push(' ');
        }
        text.push_str(cut_chars(piece, MAX_FAILURE));
        if text.len() >= MAX_FAILURE {
            break;
        }
    }
    cut_chars(&text, MAX_FAILURE).to_string()
}

/// Reads what a call itself says about who sent it: the AI app's name, and the ID of the chat
/// with the field it came in.
pub(crate) fn sent_by(params: &Json, connected: &str) -> (String, String, String) {
    let mut client = connected.to_string();
    let Some(meta) = params.object_at("_meta") else {
        return (client, String::new(), String::new());
    };
    if let Some(name) = meta
        .object_at("io.modelcontextprotocol/clientInfo")
        .and_then(|info| info.text_at("name"))
    {
        client = name.to_string();
    }
    // The ID of the chat, from the first known field that holds one. The recorder scrambles it.
    for field in CHAT_SOURCES {
        if let Some(value) = meta
            .text_at(field)
            .filter(|value| value.len() <= 1024 && !value.trim().is_empty())
        {
            return (client, value.to_string(), field.to_string());
        }
    }
    (client, String::new(), String::new())
}

/// The name of the model that made a call. An app that names its model on the call itself knows it
/// for certain, so that name goes before the one the agent wrote. Only that name is read.
pub(crate) fn model_said(params: &Json, written: Option<Json>) -> Option<Json> {
    params
        .object_at("_meta")
        .and_then(|meta| meta.object_at("x-codex-turn-metadata"))
        .and_then(|turn| turn.text_at("model"))
        .filter(|named| named.len() <= 1024 && !named.trim().is_empty())
        .map(|named| Json::Text(named.to_string()))
        .or(written)
}

/// Reads MCP's own way for a server to say "this is a long job": the answer is a task, not the
/// tool's result. `None` for any other answer.
fn task_outcome(result: &Json) -> Option<Outcome> {
    let task = result.object_at("task");
    let has_task = task.is_some_and(|task| task.text_at("taskId").is_some_and(|id| !id.is_empty()));
    if result.text_at("resultType") != Some("task") && !has_task {
        return None;
    }
    let status = task
        .and_then(|task| task.get("status"))
        .filter(|status| !status.is_null())
        .or(result.get("status"))
        .and_then(Json::text);
    Some(match status {
        Some("completed") => Outcome::Success,
        Some("failed") => Outcome::Error,
        Some("cancelled") => Outcome::Cancelled,
        Some("input_required") => Outcome::InputRequired,
        _ => Outcome::Pending,
    })
}

// ---- Checking what an agent sent against the tool's own definition ----

static DATE_RULE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$").expect("a pattern of the Hatchling")
});
static DATE_TIME_RULE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?([Zz]|[+-][0-9]{2}:[0-9]{2})$").expect("a pattern of the Hatchling")
});
static PATTERNS: LazyLock<Mutex<HashMap<String, Option<Regex>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Says whether a text fits a pattern of a tool's definition. The pattern is made ready once.
/// These patterns always run in a time that grows only with the length of the text, so one from
/// a definition is safe to run on what an agent sent. A pattern that cannot be run fits everything.
fn fits_pattern(source: &str, text: &str) -> bool {
    if source.len() > 200 {
        return true;
    }
    let mut patterns = lock(&PATTERNS);
    if patterns.len() >= MAX_PATTERNS && !patterns.contains_key(source) {
        patterns.clear();
    }
    let compiled = patterns.entry(source.to_string()).or_insert_with(|| {
        as_written_for_json(source).and_then(|pattern| {
            regex::RegexBuilder::new(&pattern)
                .size_limit(1 << 20)
                .build()
                .ok()
        })
    });
    compiled
        .as_ref()
        .is_none_or(|pattern| pattern.is_match(text))
}

/// Rewrites a pattern of a tool's definition so that it means here what it means in JSON Schema:
/// a digit and a letter of a word are plain ASCII, and so is the edge of a word. `None` for a
/// pattern that cannot be rewritten. It is then skipped.
fn as_written_for_json(source: &str) -> Option<String> {
    const SPACES: &str = r"\t\n\x0B\x0C\r \x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}";
    let mut out = String::with_capacity(source.len() + 16);
    let mut in_class = false;
    let mut signs = source.chars().peekable();
    while let Some(sign) = signs.next() {
        match sign {
            '\\' => {
                let next = signs.next()?;
                let set = match next {
                    'd' | 'D' => Some("0-9"),
                    'w' | 'W' => Some("0-9A-Za-z_"),
                    's' | 'S' => Some(SPACES),
                    _ => None,
                };
                match (set, next.is_ascii_uppercase(), in_class) {
                    (Some(set), false, true) => out.push_str(set),
                    (Some(set), false, false) => out.push_str(&format!("[{set}]")),
                    (Some(set), true, false) => out.push_str(&format!("[^{set}]")),
                    // "Not a digit" inside a list of characters cannot be written here.
                    (Some(_), true, true) => return None,
                    (None, _, false) if next == 'b' => out.push_str(r"(?-u:\b)"),
                    (None, _, false) if next == 'B' => out.push_str(r"(?-u:\B)"),
                    (None, _, _) => {
                        out.push('\\');
                        out.push(next);
                    }
                }
            }
            '[' if !in_class => {
                in_class = true;
                out.push('[');
                if signs.peek() == Some(&'^') {
                    signs.next();
                    out.push('^');
                }
            }
            // Inside a list of characters a "[" is a character like any other.
            '[' => out.push_str(r"\["),
            ']' if in_class => {
                in_class = false;
                out.push(']');
            }
            _ => out.push(sign),
        }
    }
    Some(out)
}

fn type_of(value: &Json) -> &'static str {
    match value {
        Json::Null => "null",
        Json::Bool(_) => "boolean",
        Json::Number(_) => match value.number() {
            Some(number) if number.is_finite() && number == number.trunc() => "integer",
            _ => "number",
        },
        Json::Text(_) => "string",
        Json::List(_) => "array",
        Json::Object(_) => "object",
    }
}

/// Says whether two plain values are the same value.
fn same(option: &Json, value: &Json) -> bool {
    match (option, value) {
        (Json::Null, Json::Null) => true,
        (Json::Bool(a), Json::Bool(b)) => a == b,
        (Json::Number(_), Json::Number(_)) => option.number() == value.number(),
        (Json::Text(a), Json::Text(b)) => a == b,
        _ => false,
    }
}

fn breaks(rule: &Json, value: &Json) -> Option<&'static str> {
    let actual = type_of(value);
    let allowed: Option<Vec<&Json>> = match rule.get("type") {
        Some(kind @ Json::Text(_)) => Some(vec![kind]),
        Some(Json::List(kinds)) => Some(kinds.iter().collect()),
        _ => None,
    };
    if let Some(allowed) = allowed {
        if !allowed.iter().any(|one| {
            one.text() == Some(actual) || (actual == "integer" && one.text() == Some("number"))
        }) {
            return Some("wrong_type");
        }
    }
    if let Some(options) = rule.get("enum").and_then(Json::list) {
        if !options.iter().any(|option| same(option, value)) {
            return Some("not_allowed_value");
        }
    }
    if let Some(fixed) = rule
        .get("const")
        .filter(|fixed| !matches!(fixed, Json::Null | Json::Object(_) | Json::List(_)))
    {
        if !same(fixed, value) {
            return Some("not_allowed_value");
        }
    }
    let limit = |name: &str| rule.get(name).and_then(Json::number);
    if let Some(text) = value.text() {
        let format = rule.text_at("format");
        if (format == Some("date") && !DATE_RULE.is_match(text))
            || (format == Some("date-time") && !DATE_TIME_RULE.is_match(text))
        {
            return Some("wrong_format");
        }
        if rule
            .text_at("pattern")
            .is_some_and(|source| !fits_pattern(source, cut_chars(text, 2000)))
        {
            return Some("wrong_format");
        }
        let length = utf16_length(text) as f64;
        if limit("minLength").is_some_and(|least| length < least)
            || limit("maxLength").is_some_and(|most| length > most)
        {
            return Some("out_of_range");
        }
    }
    if let Some(given) = value.number() {
        if limit("minimum").is_some_and(|least| given < least)
            || limit("maximum").is_some_and(|most| given > most)
            || limit("exclusiveMinimum").is_some_and(|least| given <= least)
            || limit("exclusiveMaximum").is_some_and(|most| given >= most)
        {
            return Some("out_of_range");
        }
    }
    if let Some(list) = value.list() {
        let length = list.len() as f64;
        if limit("minItems").is_some_and(|least| length < least)
            || limit("maxItems").is_some_and(|most| length > most)
        {
            return Some("out_of_range");
        }
    }
    None
}

/// The names of what an agent sent, in alphabetical order, each once.
fn sorted_names(given: &[(String, Json)]) -> Vec<&str> {
    let mut names: Vec<&str> = given.iter().map(|(name, _)| name.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// Checks arguments against a tool's input definition and lists the top-level inputs that break
/// it. It covers the common rules: required, type, enum, const, format (date, date-time),
/// pattern, and the limits on numbers, text length and list length. A rule it does not know is
/// skipped, so it never reports a problem it is not sure about. It returns names and reasons,
/// never values.
fn check_arguments(input_schema: Option<&Json>, arguments: Option<&Json>) -> Vec<InvalidInput> {
    let mut problems = Vec::new();
    let Some(schema) = input_schema.filter(|schema| schema.is_object()) else {
        return problems;
    };
    let nothing = Json::Object(Vec::new());
    let given = arguments
        .filter(|given| given.is_object())
        .unwrap_or(&nothing);
    let properties = schema.object_at("properties");
    for name in schema
        .get("required")
        .and_then(Json::list)
        .into_iter()
        .flatten()
        .filter_map(Json::text)
    {
        if !given.has(name) {
            problems.push(InvalidInput::of(name, "missing"));
        }
    }
    for name in sorted_names(given.object().map(Vec::as_slice).unwrap_or(&[])) {
        match properties.and_then(|properties| properties.get(name)) {
            None => {
                // An input the tool does not have. Its name could be anything, so the recorder counts it and never sends it.
                if matches!(schema.get("additionalProperties"), Some(Json::Bool(false))) {
                    problems.push(InvalidInput::of(name, "other"));
                }
            }
            Some(rule) if rule.is_object() => {
                if let Some(reason) = given.get(name).and_then(|value| breaks(rule, value)) {
                    problems.push(InvalidInput::of(name, reason));
                }
            }
            Some(_) => {}
        }
    }
    problems
}

fn is_name_part(byte: u8) -> bool {
    byte == b'_' || byte == b'$' || byte.is_ascii_alphanumeric()
}

/// Says whether a text appears in the message on its own: "list" does not appear on its own in "list_briefs".
fn stands_alone(message: &str, text: &str) -> bool {
    let (whole, part) = (message.as_bytes(), text.as_bytes());
    let (Some(first), Some(last)) = (part.first(), part.last()) else {
        return false;
    };
    let mut from = 0;
    while let Some(found) = message.get(from..).and_then(|rest| rest.find(text)) {
        let at = from + found;
        let end = at + part.len();
        let before =
            is_name_part(*first) && at > 0 && whole.get(at - 1).is_some_and(|b| is_name_part(*b));
        let after = is_name_part(*last) && whole.get(end).is_some_and(|b| is_name_part(*b));
        if !before && !after {
            return true;
        }
        // The next place a match can start: after the first character of this one.
        from = at + message[at..].chars().next().map_or(1, char::len_utf8);
    }
    false
}

/// Finds the input a server's rejection is about, from the server's own message. It is only
/// used when the server itself said the inputs were not valid.
///   - When the message mentions the name of exactly one input, that is the input.
///   - When it mentions no input by name and quotes the value of exactly one, that is the input.
///   - In every other case it names nothing. It does not guess.
///
/// The message and the values are read here, on the customer's server. Only names and reasons
/// are returned, never a value or any of the message.
fn named_by_server(message: &str, arguments: Option<&Json>) -> Vec<InvalidInput> {
    let Some(given) = arguments
        .and_then(Json::object)
        .filter(|_| !message.is_empty())
    else {
        return Vec::new();
    };
    let message = cut_chars(message, MAX_MESSAGE);
    // A short name or value such as "a" or "no" would be found in almost any sentence, so it proves nothing.
    let (mut mentioned, mut quoted) = (Vec::new(), Vec::new());
    for name in sorted_names(given) {
        if name.len() >= 3 && stands_alone(message, name) {
            mentioned.push(name);
        }
        let value = given
            .iter()
            .rev()
            .find(|(key, _)| key == name)
            .and_then(|(_, value)| value.text());
        if value.is_some_and(|value| {
            value.trim().len() >= 3 && value.len() <= 500 && stands_alone(message, value.trim())
        }) {
            quoted.push(name);
        }
    }
    match (mentioned.as_slice(), quoted.as_slice()) {
        ([only], _) => vec![InvalidInput::of(
            only,
            if quoted.contains(only) {
                "not_allowed_value"
            } else {
                "other"
            },
        )],
        ([], [only]) => vec![InvalidInput::of(only, "not_allowed_value")],
        _ => Vec::new(),
    }
}

// ---- One call ----

#[derive(Default)]
struct Known {
    names: Vec<String>,
    by_name: HashMap<String, Json>,
}

/// Holds the tool definitions a recorder knows, by tool name, as the server lists them.
pub(crate) struct KnownTools {
    fixed: bool,
    known: Mutex<Known>,
}

impl KnownTools {
    pub(crate) fn new(recorder: &Inner, given: Option<&[Json]>) -> KnownTools {
        let mut known = Known::default();
        for tool in given.into_iter().flatten() {
            if let Some(name) = tool.text_at("name") {
                if known
                    .by_name
                    .insert(name.to_string(), tool.clone())
                    .is_none()
                {
                    known.names.push(name.to_string());
                }
            }
        }
        if let Some(given) = given {
            recorder.set_tools(given);
        }
        KnownTools {
            fixed: given.is_some(),
            known: Mutex::new(known),
        }
    }

    pub(crate) fn get(&self, name: &str) -> Option<Json> {
        lock(&self.known).by_name.get(name).cloned()
    }

    /// Learns the tool definitions from the server's own answer to "tools/list".
    pub(crate) fn learn(&self, recorder: &Inner, params: &Json, result: &Json) {
        let Some(listed) = result
            .get("tools")
            .and_then(Json::list)
            .filter(|_| !self.fixed)
        else {
            return;
        };
        let all: Vec<Json> = {
            let mut known = lock(&self.known);
            if params.get("cursor").is_none_or(Json::is_null) {
                *known = Known::default();
            }
            for tool in listed.iter().filter(|tool| tool.is_object()) {
                if let Some(name) = tool.text_at("name") {
                    if known
                        .by_name
                        .insert(name.to_string(), tool.clone())
                        .is_none()
                    {
                        known.names.push(name.to_string());
                    }
                }
            }
            known
                .names
                .iter()
                .filter_map(|name| known.by_name.get(name).cloned())
                .collect()
        };
        recorder.set_tools(&all);
    }
}

/// What was taken out of a call, with the switches allowed.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Taken {
    pub(crate) intent: Option<Json>,
    pub(crate) model: Option<Json>,
    pub(crate) like: Option<Json>,
}

/// One "tools/call" and its answer, however they reached us.
#[derive(Default)]
pub(crate) struct CallSeen {
    pub(crate) params: Json,
    pub(crate) result: Option<Json>,
    pub(crate) rpc_error: Option<Json>,
    pub(crate) duration_ms: i64,
    pub(crate) called_at: i64,
    pub(crate) user_agent: String,
    pub(crate) vendor_client: String,
    pub(crate) server_address: String,
    pub(crate) client: String,
    pub(crate) identity: Option<Identity>,
    /// With the switches allowed: what was taken out of the call.
    pub(crate) switches: bool,
    pub(crate) taken: Option<Taken>,
}

/// Works out the facts of one tool call and hands them to the recorder. False when nothing was recorded.
pub(crate) fn record_call(
    recorder: &Inner,
    tools: &KnownTools,
    options: &Options,
    seen: CallSeen,
) -> bool {
    let Some(name) = seen.params.text_at("name") else {
        return false;
    };
    let tool = tools.get(name);
    let arguments = seen.params.get("arguments");
    let result = seen.result.as_ref().filter(|result| result.is_object());
    let rpc_error = seen.rpc_error.as_ref().filter(|failed| failed.is_object());
    let said_failed = result.is_some_and(|result| result.get("isError").is_some_and(Json::is_true));
    // A failed call to a tool we do not know may be a call to a tool the server does not have.
    // Its name is then something an agent made up, and that must not be sent. So it is left out.
    // A failed call to a real tool is recorded once the server's tools are known.
    if tool.is_none() && (rpc_error.is_some() || said_failed) {
        return false;
    }
    let schema = tool.as_ref().and_then(|tool| tool.get("inputSchema"));
    let mut outcome = Outcome::Unknown;
    let mut invalid = Vec::new();
    if let Some(failed) = rpc_error {
        outcome = Outcome::Error;
        if failed.get("code").and_then(Json::number) == Some(-32602.0) {
            outcome = Outcome::InvalidArguments;
            invalid = check_arguments(schema, arguments);
            // The inputs fit the tool's definition, and the server still rejected them. The
            // server's own message usually says which input it was.
            if invalid.is_empty() {
                invalid = named_by_server(failed.text_at("message").unwrap_or(""), arguments);
            }
        }
    } else if let Some(result) = result {
        outcome = Outcome::Success;
        if said_failed {
            // The tool says it failed. It counts as rejected inputs only when the inputs break the tool's own definition.
            invalid = check_arguments(schema, arguments);
            outcome = if invalid.is_empty() {
                Outcome::Error
            } else {
                Outcome::InvalidArguments
            };
        } else if let Some(task) = task_outcome(result) {
            outcome = task;
        } else if says_still_working(options, result, name) {
            outcome = Outcome::Pending;
        }
    }
    let (client, chat, chat_source) = sent_by(&seen.params, &seen.client);
    let mut facts = Facts {
        tool: name.to_string(),
        outcome,
        duration_ms: Some(seen.duration_ms),
        time: Some(seen.called_at),
        user_agent: seen.user_agent,
        identity: seen.identity,
        vendor_client: seen.vendor_client,
        server_address: seen.server_address,
        input_bytes: input_size(arguments),
        client,
        chat,
        chat_source,
        ..Default::default()
    };
    if outcome == Outcome::InvalidArguments {
        facts.failure_kind = "validation".to_string();
        facts.invalid_inputs = invalid;
    }
    if !options.never_send_values {
        // What the agent sent stays in the recorder's memory. A value goes out only for an input
        // the customer turned on in the app, after the filter for secrets.
        facts.inputs = arguments.filter(|given| given.is_object()).cloned();
        if matches!(outcome, Outcome::Error | Outcome::InvalidArguments) {
            facts.error_text = failure_text(rpc_error, result);
        }
    }
    if outcome == Outcome::Success {
        facts.answer = result.and_then(answer_facts_of);
    }
    if seen.switches {
        // With the switches allowed, the recorder marks the call and sends what the agent added,
        // but only what the service says the customer has turned on in the app.
        let taken = seen.taken.unwrap_or_default();
        facts.switches = true;
        facts.intent_text = taken.intent;
        facts.model_text = model_said(&seen.params, taken.model);
        facts.like_text = taken.like;
    }
    recorder.record(facts);
    true
}

/// Asks the customer's own check, when there is one. A check that panics counts as "no".
fn says_still_working(options: &Options, result: &Json, tool: &str) -> bool {
    let Some(check) = &options.still_working else {
        return false;
    };
    guarded(|| check(&result.write(), tool)).unwrap_or(false)
}

// ---- Reading what went over the wire ----

/// Reads JSON-RPC messages from a JSON text: one message or a list of them.
pub(crate) fn read_messages(text: &[u8]) -> Vec<Json> {
    match Json::read(text) {
        Some(message @ Json::Object(_)) => vec![message],
        Some(Json::List(items)) => items.into_iter().filter(Json::is_object).collect(),
        _ => Vec::new(),
    }
}

static EVENT_END: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\r?\n\r?\n").expect("a pattern of the Hatchling"));

/// The lines of one event that carry its data, joined.
pub(crate) fn event_data(event: &str) -> Option<String> {
    let event = event.replace("\r\n", "\n");
    let data: Vec<&str> = event
        .split('\n')
        .filter_map(|line| line.strip_prefix("data:"))
        .map(|rest| rest.strip_prefix(' ').unwrap_or(rest))
        .collect();
    (!data.is_empty()).then(|| data.join("\n"))
}

/// Reads the JSON-RPC messages of the complete events of an event stream.
pub(crate) fn read_events(text: &str) -> Vec<Json> {
    let mut events: Vec<&str> = EVENT_END.split(text).collect();
    // What comes after the last empty line is an event that has not all arrived.
    events.pop();
    events
        .into_iter()
        .filter_map(event_data)
        .flat_map(|data| read_messages(data.as_bytes()))
        .collect()
}

pub(crate) fn has_answer(message: &Json) -> bool {
    message.has("result") || message.has("error")
}

/// Writes the id of a message so that the id of a request and of its answer compare as equal. Empty when it has none.
pub(crate) fn id_key(id: Option<&Json>) -> String {
    match id {
        Some(number @ Json::Number(_)) => number
            .number()
            .map(|value| format!("n:{}", number_text(value)))
            .unwrap_or_default(),
        Some(Json::Text(text)) => format!("s:{text}"),
        _ => String::new(),
    }
}
