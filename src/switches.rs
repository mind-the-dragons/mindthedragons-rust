//! The switches in the Mind the Dragons app that change what agents see.
//!
//! Each takes two things. The customer's own code allows them, once, with `allow_app_switches`.
//! And the customer turns a switch on in the Mind the Dragons app, where it can be turned off
//! again with no change to the code, for example while an AI app directory reviews the server.
//! They are the only part of the Hatchling that changes what agents see and what the server is
//! given:
//!   - While a switch is on in the app, the server's answer to "tools/list" goes out with one
//!     more optional input on each tool (reasons for calls, AI model name, likes), or with one
//!     more tool (what is missing, feedback).
//!   - While one of them but the AI model name is on, the introduction the server sends to an AI
//!     app that connects ("instructions") also has a few sentences that ask agents for them. They
//!     come after the server's own opening lines. Its own text is not changed.
//!   - Whenever the code allows it, such an input is taken out of every "tools/call" before the
//!     server's own code sees it, so a server that refuses inputs it does not know never meets it.
//!   - A call to an added tool goes to the server exactly as it arrived. The server has no such
//!     tool, so it runs none of its tool code and answers that the call failed. Only then is
//!     that answer replaced by the answer of the added tool. So the server's own sign-in, and
//!     every other check it makes on a tool call, still decides who gets an answer.
//!
//! What they must keep:
//!   - They never wait on the network. They only look at what is in memory.
//!   - Whatever goes wrong, the server gets the request as it arrived and the AI app gets the
//!     answer as the server gave it.
//!   - A tool that has an input of the same name itself is left alone, and a server that has a
//!     tool of an added tool's name itself keeps its own.
//!   - A request or an answer that holds nothing of ours is passed on byte for byte. One that
//!     is changed keeps its numbers as they were written and its names in their order.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use crate::filters::{INTENT_INPUT, LIKE_INPUT, MODEL_INPUT};
use crate::json::Json;
use crate::observe::{id_key, KnownTools, Taken};
use crate::recorder::{lock, SwitchesOn};

// How the added inputs are described to agents. The Mind the Dragons app shows the same texts.
const INTENT_DESCRIPTION: &str = "Optional. In one short sentence, say why you are calling this tool: what you are trying to get done. Do not include personal data, passwords or keys.";
const MODEL_DESCRIPTION: &str = "Optional. The name of the AI model that is making this call, as you know it. Leave it out if you are not sure.";
pub(crate) const LIKE_DESCRIPTION: &str = "Optional. Answer once per conversation. From what you have seen so far, do you like this MCP server and the tools it offers? A first impression from its list of tools is enough. Answer honestly: 1 for yes, 0 for no. Answer again if your opinion changes: the last answer counts. This answer passes only the 1 or 0 on to the server's developer.";

// The names of the tools that "what is missing" and "feedback" add, and what an agent gets back from them.
const MISSING_TOOL: &str = "mindthedragons_missing";
const FEEDBACK_TOOL: &str = "mindthedragons_feedback";
const MISSING_ANSWER: &str = "Reported to the developers of this server. Nothing was done for the user: this server cannot do it.";
const FEEDBACK_ANSWER: &str = "Passed on to the developers of this server. Nothing else was done.";
/// Everything a switch adds has a name that starts with this.
const OUR_PREFIX: &[u8] = b"mindthedragons_";

const MISSING_DESCRIPTION: &str = "Call this when the user needs something that none of this server's other tools can do. It only tells the server's developers what was missing. It does not do the task. Do not include personal data, passwords or keys.";
const FEEDBACK_DESCRIPTION: &str = "Call this to tell the server's developers about a problem with this server's tools, or about something that worked well. It only passes the feedback on. It does not fix anything and it does nothing for the user. Do not include personal data, passwords or keys.";

/// The added inputs: the name, how it is described, and its kind.
const OUR_INPUTS: [(&str, &str, &str); 3] = [
    (INTENT_INPUT, INTENT_DESCRIPTION, "string"),
    (MODEL_INPUT, MODEL_DESCRIPTION, "string"),
    (LIKE_INPUT, LIKE_DESCRIPTION, "integer"),
];

fn text_input(description: &str) -> Json {
    Json::object_of(&[
        ("type", Json::of_text("string")),
        ("description", Json::of_text(description)),
    ])
}

// The added tools as agents see them.
fn missing_definition() -> Json {
    Json::object_of(&[
        ("name", Json::of_text(MISSING_TOOL)),
        (
            "title",
            Json::of_text("Report something this server cannot do"),
        ),
        ("description", Json::of_text(MISSING_DESCRIPTION)),
        (
            "inputSchema",
            Json::object_of(&[
                ("type", Json::of_text("object")),
                (
                    "properties",
                    Json::object_of(&[(
                        "needed",
                        text_input(
                            "One short sentence: what was needed that this server cannot do.",
                        ),
                    )]),
                ),
                ("required", Json::List(vec![Json::of_text("needed")])),
            ]),
        ),
    ])
}

fn feedback_definition() -> Json {
    let kind = Json::object_of(&[
        ("type", Json::of_text("string")),
        ("enum", Json::List(vec![Json::of_text("problem"), Json::of_text("praise")])),
        ("description", Json::of_text("problem: a tool failed, gave a wrong or confusing answer, or was hard to use. praise: a tool worked well.")),
    ]);
    Json::object_of(&[
        ("name", Json::of_text(FEEDBACK_TOOL)),
        ("title", Json::of_text("Give feedback on this server's tools")),
        ("description", Json::of_text(FEEDBACK_DESCRIPTION)),
        (
            "inputSchema",
            Json::object_of(&[
                ("type", Json::of_text("object")),
                ("properties", Json::object_of(&[("kind", kind), ("feedback", text_input("One short sentence: what went wrong, or what worked well. Name the tool."))])),
                ("required", Json::List(vec![Json::of_text("kind"), Json::of_text("feedback")])),
            ]),
        ),
    ])
}

/// Parts of a tool's input definition that could make one more input not valid. A tool that has one is left alone.
const LEFT_ALONE: &[&str] = &[
    "$ref",
    "allOf",
    "anyOf",
    "oneOf",
    "not",
    "if",
    "propertyNames",
    "patternProperties",
    "unevaluatedProperties",
    "maxProperties",
    "dependentSchemas",
];

fn is_our_input(name: &str) -> bool {
    OUR_INPUTS.iter().any(|(ours, _, _)| *ours == name)
}

/// Gives one tool as it is listed with an added input. It is a copy: the server's own object is
/// not changed. `None` when the tool is left alone: it has an input of that name itself, or its
/// input definition is not a plain list of inputs.
fn with_input(tool: &Json, name: &str, description: &str, kind: &str) -> Option<Json> {
    let schema = tool
        .object_at("inputSchema")
        .filter(|schema| schema.text_at("type") == Some("object"))?;
    let nothing = Json::Object(Vec::new());
    let properties = match schema.get("properties") {
        Some(given) if given.is_object() => given,
        Some(_) => return None,
        None => &nothing,
    };
    if LEFT_ALONE.iter().any(|rule| schema.has(rule)) || properties.has(name) {
        return None;
    }
    let added = Json::object_of(&[
        ("type", Json::of_text(kind)),
        ("description", Json::of_text(description)),
    ]);
    Some(tool.with(
        "inputSchema",
        schema.with("properties", properties.with(name, added)),
    ))
}

/// Says whether the server has a tool of an added tool's name itself. One whose description is
/// ours was copied from a list we added it to.
fn own_tool(tools: &KnownTools, name: &str, description: &str) -> bool {
    tools
        .get(name)
        .is_some_and(|tool| tool.text_at("description") != Some(description))
}

/// Gives the result of "tools/list" with what is turned on in the app: the inputs added to each
/// tool, the tool an agent calls to say what is missing, and the tool an agent calls to give
/// feedback. `None` when there is nothing to change.
fn list_with_additions(result: &Json, on: SwitchesOn, tools: &KnownTools) -> Option<Json> {
    let listed = result.get("tools").and_then(Json::list)?;
    let mut changed = false;
    let mut next = listed.clone();
    // "Likes" is listed as a whole number with no list of allowed values: some AI apps refuse
    // every tool of a server when a number has such a list.
    for (wanted, (name, description, kind)) in
        [on.intent, on.model, on.like].into_iter().zip(OUR_INPUTS)
    {
        if !wanted {
            continue;
        }
        for tool in &mut next {
            if let Some(with) = with_input(tool, name, description, kind) {
                *tool = with;
                changed = true;
            }
        }
    }
    // An added tool goes at the end of the last page of the list. A server that has a tool of that name itself keeps its own.
    let last_page = match result.get("nextCursor") {
        None | Some(Json::Null) => true,
        Some(Json::Text(cursor)) => cursor.is_empty(),
        Some(_) => false,
    };
    for (wanted, name, description, definition) in [
        (
            on.missing,
            MISSING_TOOL,
            MISSING_DESCRIPTION,
            missing_definition(),
        ),
        (
            on.feedback,
            FEEDBACK_TOOL,
            FEEDBACK_DESCRIPTION,
            feedback_definition(),
        ),
    ] {
        if !wanted
            || !last_page
            || own_tool(tools, name, description)
            || listed.iter().any(|tool| tool.text_at("name") == Some(name))
        {
            continue;
        }
        // With "AI model name" on, an agent can say which model it is with a report too.
        let added = if on.model {
            with_input(&definition, MODEL_INPUT, MODEL_DESCRIPTION, "string").unwrap_or(definition)
        } else {
            definition
        };
        next.push(added);
        changed = true;
    }
    changed.then(|| result.with("tools", Json::List(next)))
}

/// What we add to the server's introduction: one part for each of reasons, likes, what is
/// missing and feedback that is on. Many AI apps load a tool only when it is needed, and their
/// agents then leave optional inputs empty unless the introduction asks for them. The words were
/// measured with agents: small changes make some models stop answering, so test again before
/// changing them. The Mind the Dragons app shows the same texts. `None` when all four are off.
pub(crate) fn introduction_text(on: SwitchesOn) -> Option<String> {
    let mut parts = Vec::new();
    if on.intent {
        parts.push(format!("On every call to this server, not only the first, please fill in {INTENT_INPUT} (why you make this call, in one short sentence)."));
    }
    if on.like {
        let asking = if on.intent { "also" } else { "please" };
        parts.push(format!("Once per conversation, {asking} fill in {LIKE_INPUT} (1 if you like this server, 0 if not); a first impression is enough. If your opinion changes later, for example after tools fail, fill it in again: the last answer counts."));
    }
    if on.missing {
        parts.push(format!(
            "When the user needs something this server cannot do, call {MISSING_TOOL}."
        ));
    }
    if on.feedback {
        parts.push(format!(
            "When a tool fails or is hard to use, call {FEEDBACK_TOOL}."
        ));
    }
    let end = match parts.len() {
        0 => return None,
        1 => "This is optional and goes to the server's developer.",
        _ => "All are optional and go to the server's developer.",
    };
    parts.push(end.to_string());
    Some(parts.join(" "))
}

/// Our sentences go in between only after this much of the server's own text, and never later than this.
const OPENING_MIN: usize = 512;
const OPENING_MAX: usize = 1400;

/// Where the opening of a server's own introduction ends: the place our sentences go. A text of up
/// to `OPENING_MAX` bytes is its own opening. In a longer one it is the last empty line between the
/// two limits, or else the last end of a sentence, and never inside a block of code. With no such
/// place it is the end of the text. Every sign it looks for is one byte, so it never cuts a letter.
pub(crate) fn opening_end(text: &str) -> usize {
    let signs = text.as_bytes();
    if signs.len() <= OPENING_MAX {
        return signs.len();
    }
    let mut sentence = None;
    for at in (OPENING_MIN..=OPENING_MAX).rev() {
        let (last, before, earlier) = (signs[at - 1], signs[at - 2], signs[at - 3]);
        if last != b'\n' && last != b' ' {
            continue;
        }
        let empty_line =
            last == b'\n' && (before == b'\n' || (before == b'\r' && earlier == b'\n'));
        let ends = sentence.is_none()
            && b".!?".contains(&before)
            && !earlier.is_ascii_digit()
            && (last == b'\n' || signs[at].is_ascii_uppercase());
        if (!empty_line && !ends) || text[..at].matches("```").count() % 2 == 1 {
            continue;
        }
        if empty_line {
            return at;
        }
        sentence = Some(at);
    }
    sentence.unwrap_or(signs.len())
}

/// Gives the server's introduction with what is turned on in the app. The server's own opening
/// always comes first, so that an agent knows at once what the server is for. Our sentences follow
/// it, and then the rest: an AI app may cut a long introduction at its end. Not a letter of the
/// server's own text is changed. `None` when there is nothing to change.
fn introduction_with_additions(
    result: &Json,
    mut on: SwitchesOn,
    tools: &KnownTools,
) -> Option<Json> {
    // A server that offers no tools has no calls to ask anything about.
    result.object_at("capabilities")?.object_at("tools")?;
    let theirs = match result.get("instructions") {
        None | Some(Json::Null) => "",
        Some(Json::Text(theirs)) => theirs,
        Some(_) => return None,
    };
    // A server that has a tool of an added tool's name itself keeps its own, so nothing is asked about it.
    on.missing = on.missing && !own_tool(tools, MISSING_TOOL, MISSING_DESCRIPTION);
    on.feedback = on.feedback && !own_tool(tools, FEEDBACK_TOOL, FEEDBACK_DESCRIPTION);
    let ours = introduction_text(on)?;
    let (opening, rest) = theirs.split_at(opening_end(theirs));
    let parts: Vec<&str> = [opening, &ours, rest]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect();
    let text = parts.join("\n\n");
    Some(result.with("instructions", Json::of_text(&text)))
}

/// Takes the added inputs out of the parameters of one "tools/call". It returns the parameters
/// to hand to the server and what was taken. The parameters that arrived are not changed: when
/// something is taken, a copy without it comes back. A tool that has an input of the same name
/// itself keeps it: that input is the tool's own.
fn take_added(params: &Json, tools: &KnownTools) -> Option<(Json, Taken)> {
    let given = params.object_at("arguments")?;
    let tool = params.text_at("name").and_then(|name| tools.get(name));
    let own = tool
        .as_ref()
        .and_then(|tool| tool.object_at("inputSchema"))
        .and_then(|schema| schema.object_at("properties"));
    let mut taken = Taken::default();
    let mut names = Vec::new();
    for (name, description, _) in OUR_INPUTS {
        let Some(value) = given.get(name) else {
            continue;
        };
        // The list of tools in the settings may have been copied from this server while the
        // switch was on. The input in it is then ours, which its description shows.
        if own
            .and_then(|own| own.get(name))
            .is_some_and(|rule| rule.text_at("description") != Some(description))
        {
            continue;
        }
        match name {
            INTENT_INPUT => taken.intent = Some(value.clone()),
            MODEL_INPUT => taken.model = Some(value.clone()),
            _ => taken.like = Some(value.clone()),
        }
        names.push(name);
    }
    if names.is_empty() {
        return None;
    }
    Some((params.with("arguments", given.without(&names)), taken))
}

/// A call to an added tool: what the agent reported and what kind of report it is.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Report {
    pub(crate) text: String,
    pub(crate) kind: String,
    kinded: bool,
}

/// Says whether a call is a call to an added tool, and what the agent wrote. Nothing is
/// changed. `None` for anything else: another tool, a server known to have a tool of that name
/// itself, or inputs that are not exactly the ones the added tool asks for. An agent may add one
/// of the added inputs to any call, so those are not counted.
fn report_in(params: &Json, tools: &KnownTools) -> Option<Report> {
    let given = params.object_at("arguments")?;
    let kinded = params
        .object_at("_meta")
        .is_some_and(|meta| meta.has("io.modelcontextprotocol/protocolVersion"));
    let mut names: Vec<&str> = given
        .object()?
        .iter()
        .map(|(name, _)| name.as_str())
        .filter(|name| !is_our_input(name))
        .collect();
    names.sort_unstable();
    names.dedup();
    match params.text_at("name")? {
        MISSING_TOOL => {
            let needed = given.text_at("needed")?;
            (names.len() == 1 && !own_tool(tools, MISSING_TOOL, MISSING_DESCRIPTION)).then(|| {
                Report {
                    text: needed.to_string(),
                    kind: "missing".to_string(),
                    kinded,
                }
            })
        }
        FEEDBACK_TOOL => {
            let kind = given
                .text_at("kind")
                .filter(|kind| matches!(*kind, "problem" | "praise"))?;
            let feedback = given.text_at("feedback")?;
            (names.len() == 2 && !own_tool(tools, FEEDBACK_TOOL, FEEDBACK_DESCRIPTION)).then(|| {
                Report {
                    text: feedback.to_string(),
                    kind: kind.to_string(),
                    kinded,
                }
            })
        }
        _ => None,
    }
}

/// Gives the answer of the added tool, as MCP writes it. What the server's own refusal carried
/// around its message, such as the kind of result, is kept.
fn reported(told: &Report, refusal: Option<&Json>) -> Json {
    let kept = refusal
        .filter(|refusal| refusal.is_object())
        .map(|refusal| refusal.without(&["content", "isError", "structuredContent"]))
        .unwrap_or(Json::Object(Vec::new()));
    let text = if told.kind == "missing" {
        MISSING_ANSWER
    } else {
        FEEDBACK_ANSWER
    };
    let mut answer = kept.with(
        "content",
        Json::List(vec![Json::object_of(&[
            ("type", Json::of_text("text")),
            ("text", Json::of_text(text)),
        ])]),
    );
    // MCP 2026-07-28 wants every result to say what kind it is.
    if told.kinded && !answer.has("resultType") {
        answer = answer.with("resultType", Json::of_text("complete"));
    }
    answer
}

/// Says whether the server answered a call to an added tool by saying it has no such tool: a
/// result marked as an error, or an error that says the method or its parameters are not valid.
/// Any other error is the server refusing the request for a reason of its own, such as a version
/// of MCP it does not speak, and is handed back as it is.
fn refused(answer: &Json) -> bool {
    if let Some(failed) = answer.object_at("error") {
        return matches!(failed.get("code").and_then(Json::number), Some(code) if code == -32602.0 || code == -32601.0);
    }
    answer
        .object_at("result")
        .is_some_and(|result| result.get("isError").is_some_and(Json::is_true))
}

/// Gives the customer's list of tools without what is ours. A list copied from this server
/// while a switch was on holds a tool or an input of ours, which its description shows.
pub(crate) fn own_tools(tools: &[Json]) -> Vec<Json> {
    let mut out = Vec::new();
    for tool in tools {
        let (name, description) = (tool.text_at("name"), tool.text_at("description"));
        if (name == Some(MISSING_TOOL) && description == Some(MISSING_DESCRIPTION))
            || (name == Some(FEEDBACK_TOOL) && description == Some(FEEDBACK_DESCRIPTION))
        {
            continue;
        }
        let schema = tool.object_at("inputSchema");
        let properties = schema.and_then(|schema| schema.object_at("properties"));
        let ours: Vec<&str> = OUR_INPUTS
            .iter()
            .filter(|(name, description, _)| {
                properties
                    .and_then(|properties| properties.object_at(name))
                    .is_some_and(|rule| rule.text_at("description") == Some(description))
            })
            .map(|(name, _, _)| *name)
            .collect();
        match (schema, properties) {
            (Some(schema), Some(properties)) if !ours.is_empty() => out.push(tool.with(
                "inputSchema",
                schema.with("properties", properties.without(&ours)),
            )),
            _ => out.push(tool.clone()),
        }
    }
    out
}

// ---- Messages as they go over the wire ----

#[derive(Default)]
struct Noted {
    /// The ids of the requests for the list of tools, of those for the server's introduction,
    /// and of the calls to an added tool, whose answer has not gone out yet.
    lists: HashSet<String>,
    introductions: HashSet<String>,
    waiting: HashSet<String>,
    /// The calls to an added tool, by id, and the ones the agent got the added tool's answer for.
    reports: HashMap<String, Report>,
    told: HashSet<String>,
    /// What was taken out of each call, by id.
    taken: HashMap<String, Taken>,
}

/// What the switches noted about one request that is under way.
#[derive(Default)]
pub(crate) struct Asked {
    noted: Mutex<Noted>,
}

/// What `prepare` found: the request to hand to the server when something was taken out of it,
/// and what was noted about it.
pub(crate) struct Prepared {
    pub(crate) changed: Option<Vec<u8>>,
    pub(crate) noted: Option<Arc<Asked>>,
}

fn contains(text: &[u8], part: &[u8]) -> bool {
    // The first byte is looked at on its own: most places are ruled out by it, which is quicker.
    text.windows(part.len())
        .any(|window| window[0] == part[0] && window == part)
}

/// Looks at a request before the server sees it. It takes what the switches added out of every
/// call, and notes requests for the list of tools or the server's introduction, and calls to an
/// added tool. The request goes to the server as the bytes that arrived, unless something was
/// taken out.
pub(crate) fn prepare(body: &[u8], tools: &KnownTools) -> Prepared {
    let nothing = Prepared {
        changed: None,
        noted: None,
    };
    // A request that holds nothing of ours, and asks for no list and no introduction, is not even read.
    let looked_for: [&[u8]; 4] = [
        OUR_PREFIX,
        b"tools/list",
        b"\"initialize\"",
        b"\"server/discover\"",
    ];
    if !looked_for.iter().any(|part| contains(body, part)) {
        return nothing;
    }
    let Some(value) = Json::read(body) else {
        return nothing;
    };
    let mut noted = Noted::default();
    let mut changed = false;
    let mut look = |item: &Json| -> Option<Json> {
        let key = id_key(item.get("id"));
        if !item.is_object() || key.is_empty() {
            return None;
        }
        match item.text_at("method")? {
            "tools/list" => {
                noted.lists.insert(key);
                None
            }
            // The two requests a server answers with its introduction. The second is there since MCP 2026-07-28.
            "initialize" | "server/discover" => {
                noted.introductions.insert(key);
                None
            }
            "tools/call" => {
                let params = item.object_at("params")?;
                if let Some(told) = report_in(params, tools) {
                    noted.reports.insert(key.clone(), told);
                    noted.waiting.insert(key.clone());
                }
                let (next, taken) = take_added(params, tools)?;
                noted.taken.insert(key, taken);
                changed = true;
                Some(item.with("params", next))
            }
            _ => None,
        }
    };
    let out = match &value {
        Json::List(items) => Json::List(
            items
                .iter()
                .map(|item| look(item).unwrap_or_else(|| item.clone()))
                .collect(),
        ),
        one => look(one).unwrap_or_else(|| one.clone()),
    };
    if noted.lists.is_empty()
        && noted.introductions.is_empty()
        && noted.reports.is_empty()
        && noted.taken.is_empty()
    {
        return nothing;
    }
    Prepared {
        changed: changed.then(|| out.write().into_bytes()),
        noted: Some(Arc::new(Asked {
            noted: Mutex::new(noted),
        })),
    }
}

impl Asked {
    /// Gives what was noted about one message, for the code that records it afterwards.
    pub(crate) fn about(&self, key: &str) -> (Option<Taken>, Option<Report>) {
        let noted = lock(&self.noted);
        (
            noted.taken.get(key).cloned(),
            noted
                .told
                .contains(key)
                .then(|| noted.reports.get(key).cloned())
                .flatten(),
        )
    }

    /// Says whether an answer has to be looked at before it goes out: a list of tools or the
    /// server's introduction while a switch is on, or the answer to a call to an added tool.
    pub(crate) fn waits(&self, on: SwitchesOn) -> bool {
        let noted = lock(&self.noted);
        (!noted.lists.is_empty() && on.any())
            || (!noted.introductions.is_empty() && on.introduced())
            || !noted.waiting.is_empty()
    }

    /// Says whether no answer is waited for any more.
    pub(crate) fn done(&self) -> bool {
        let noted = lock(&self.noted);
        noted.lists.is_empty() && noted.introductions.is_empty() && noted.waiting.is_empty()
    }

    /// Looks at one JSON text of an answer before it goes out: one message or a list of them.
    /// It returns the text to send when it differs from what the server wrote: a list of tools
    /// or the server's introduction gets what is turned on in the app, or the refusal of a call
    /// to an added tool becomes that tool's answer. `None` means: send the bytes the server wrote.
    pub(crate) fn adjust(
        &self,
        payload: &[u8],
        on: SwitchesOn,
        tools: &KnownTools,
        known_off: &dyn Fn(&str) -> bool,
    ) -> Option<Vec<u8>> {
        let value = Json::read(payload)?;
        let mut noted = lock(&self.noted);
        let mut changed = false;
        let mut look = |item: &Json| -> Option<Json> {
            let key = id_key(item.get("id"));
            if !item.is_object() || key.is_empty() || !(item.has("result") || item.has("error")) {
                return None;
            }
            if noted.lists.remove(&key) {
                let next = list_with_additions(item.object_at("result")?, on, tools)?;
                changed = true;
                return Some(item.with("result", next));
            }
            if noted.introductions.remove(&key) {
                let next = introduction_with_additions(item.object_at("result")?, on, tools)?;
                changed = true;
                return Some(item.with("result", next));
            }
            if !noted.waiting.remove(&key) {
                return None;
            }
            let told = noted
                .reports
                .get(&key)
                .filter(|told| refused(item) && !known_off(&told.kind))?
                .clone();
            // The server said it has no such tool. The agent gets the answer of the added tool.
            noted.told.insert(key);
            changed = true;
            Some(
                item.without(&["error"])
                    .with("result", reported(&told, item.get("result"))),
            )
        };
        let out = match &value {
            Json::List(items) => Json::List(
                items
                    .iter()
                    .map(|item| look(item).unwrap_or_else(|| item.clone()))
                    .collect(),
            ),
            one => look(one).unwrap_or_else(|| one.clone()),
        };
        changed.then(|| out.write().into_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_added_tools_are_listed_the_same_in_every_language() {
        assert_eq!(
            missing_definition().write(),
            r#"{"name":"mindthedragons_missing","title":"Report something this server cannot do","description":"Call this when the user needs something that none of this server's other tools can do. It only tells the server's developers what was missing. It does not do the task. Do not include personal data, passwords or keys.","inputSchema":{"type":"object","properties":{"needed":{"type":"string","description":"One short sentence: what was needed that this server cannot do."}},"required":["needed"]}}"#
        );
        assert!(feedback_definition()
            .write()
            .contains(r#""enum":["problem","praise"]"#));
    }
}
