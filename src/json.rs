//! JSON as the Hatchling reads and writes it.
//!
//! It is a reader and a writer of its own, so that the Hatchling brings no JSON package along and
//! changes nothing about the one a server uses. Two things matter here:
//!   - The names of an object keep the order they were written in.
//!   - A number is kept as the text that was written, so that a message that is written out again
//!     holds the same numbers.

use std::fmt::Write as _;

/// A value read from JSON.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) enum Json {
    #[default]
    Null,
    Bool(bool),
    /// A number, as the text that was written.
    Number(String),
    Text(String),
    List(Vec<Json>),
    Object(Vec<(String, Json)>),
}

/// Values nested deeper than this are not read.
const MAX_DEPTH: usize = 200;

impl Json {
    /// The value under a name of an object. The last one when a name is written twice.
    pub(crate) fn get(&self, name: &str) -> Option<&Json> {
        match self {
            Json::Object(pairs) => pairs
                .iter()
                .rev()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value),
            _ => None,
        }
    }

    pub(crate) fn has(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    pub(crate) fn text(&self) -> Option<&str> {
        match self {
            Json::Text(text) => Some(text),
            _ => None,
        }
    }

    pub(crate) fn number(&self) -> Option<f64> {
        match self {
            Json::Number(text) => text.parse::<f64>().ok(),
            _ => None,
        }
    }

    pub(crate) fn list(&self) -> Option<&Vec<Json>> {
        match self {
            Json::List(items) => Some(items),
            _ => None,
        }
    }

    pub(crate) fn object(&self) -> Option<&Vec<(String, Json)>> {
        match self {
            Json::Object(pairs) => Some(pairs),
            _ => None,
        }
    }

    pub(crate) fn is_object(&self) -> bool {
        matches!(self, Json::Object(_))
    }

    pub(crate) fn is_true(&self) -> bool {
        matches!(self, Json::Bool(true))
    }

    pub(crate) fn is_null(&self) -> bool {
        matches!(self, Json::Null)
    }

    /// The text under a name of an object.
    pub(crate) fn text_at(&self, name: &str) -> Option<&str> {
        self.get(name).and_then(Json::text)
    }

    /// The object under a name of an object.
    pub(crate) fn object_at(&self, name: &str) -> Option<&Json> {
        self.get(name).filter(|value| value.is_object())
    }

    /// A copy of an object with one name set. The name keeps its place when it was there, and goes last otherwise.
    pub(crate) fn with(&self, name: &str, value: Json) -> Json {
        let mut pairs = self.object().cloned().unwrap_or_default();
        match pairs.iter_mut().rev().find(|(key, _)| key == name) {
            Some(pair) => pair.1 = value,
            None => pairs.push((name.to_string(), value)),
        }
        Json::Object(pairs)
    }

    /// A copy of an object without some names.
    pub(crate) fn without(&self, names: &[&str]) -> Json {
        let pairs = self.object().cloned().unwrap_or_default();
        Json::Object(
            pairs
                .into_iter()
                .filter(|(key, _)| !names.contains(&key.as_str()))
                .collect(),
        )
    }

    pub(crate) fn object_of(pairs: &[(&str, Json)]) -> Json {
        Json::Object(
            pairs
                .iter()
                .map(|(name, value)| (name.to_string(), value.clone()))
                .collect(),
        )
    }

    pub(crate) fn of_text(text: &str) -> Json {
        Json::Text(text.to_string())
    }

    pub(crate) fn of_number(value: i64) -> Json {
        Json::Number(value.to_string())
    }

    /// Reads one JSON text. `None` when it is not one, or holds anything after its value.
    pub(crate) fn read(text: &[u8]) -> Option<Json> {
        let text = std::str::from_utf8(text).ok()?;
        let mut reader = Reader {
            text: text.as_bytes(),
            source: text,
            at: 0,
        };
        reader.space();
        let value = reader.value(0)?;
        reader.space();
        if reader.at != reader.text.len() {
            return None;
        }
        Some(value)
    }

    /// Writes the value as JSON, with no spaces, the names of each object in the order they are held.
    pub(crate) fn write(&self) -> String {
        let mut out = String::new();
        self.write_into(&mut out);
        out
    }

    fn write_into(&self, out: &mut String) {
        match self {
            Json::Null => out.push_str("null"),
            Json::Bool(true) => out.push_str("true"),
            Json::Bool(false) => out.push_str("false"),
            Json::Number(text) => out.push_str(text),
            Json::Text(text) => quote(out, text),
            Json::List(items) => {
                out.push('[');
                for (at, item) in items.iter().enumerate() {
                    if at > 0 {
                        out.push(',');
                    }
                    item.write_into(out);
                }
                out.push(']');
            }
            Json::Object(pairs) => {
                out.push('{');
                for (at, (name, value)) in pairs.iter().enumerate() {
                    if at > 0 {
                        out.push(',');
                    }
                    quote(out, name);
                    out.push(':');
                    value.write_into(out);
                }
                out.push('}');
            }
        }
    }
}

/// Writes text the way JSON.stringify does.
pub(crate) fn quote(out: &mut String, text: &str) {
    out.push('"');
    for sign in text.chars() {
        match sign {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            sign if (sign as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", sign as u32);
            }
            sign => out.push(sign),
        }
    }
    out.push('"');
}

struct Reader<'a> {
    text: &'a [u8],
    source: &'a str,
    at: usize,
}

impl Reader<'_> {
    fn peek(&self) -> Option<u8> {
        self.text.get(self.at).copied()
    }

    fn space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    fn word(&mut self, word: &str, value: Json) -> Option<Json> {
        if self.text.get(self.at..self.at + word.len())? == word.as_bytes() {
            self.at += word.len();
            return Some(value);
        }
        None
    }

    fn value(&mut self, depth: usize) -> Option<Json> {
        if depth > MAX_DEPTH {
            return None;
        }
        match self.peek()? {
            b'n' => self.word("null", Json::Null),
            b't' => self.word("true", Json::Bool(true)),
            b'f' => self.word("false", Json::Bool(false)),
            b'"' => self.string().map(Json::Text),
            b'[' => {
                self.at += 1;
                let mut items = Vec::new();
                self.space();
                if self.peek()? == b']' {
                    self.at += 1;
                    return Some(Json::List(items));
                }
                loop {
                    self.space();
                    items.push(self.value(depth + 1)?);
                    self.space();
                    match self.peek()? {
                        b',' => self.at += 1,
                        b']' => {
                            self.at += 1;
                            return Some(Json::List(items));
                        }
                        _ => return None,
                    }
                }
            }
            b'{' => {
                self.at += 1;
                let mut pairs = Vec::new();
                self.space();
                if self.peek()? == b'}' {
                    self.at += 1;
                    return Some(Json::Object(pairs));
                }
                loop {
                    self.space();
                    if self.peek()? != b'"' {
                        return None;
                    }
                    let name = self.string()?;
                    self.space();
                    if self.peek()? != b':' {
                        return None;
                    }
                    self.at += 1;
                    self.space();
                    let value = self.value(depth + 1)?;
                    pairs.push((name, value));
                    self.space();
                    match self.peek()? {
                        b',' => self.at += 1,
                        b'}' => {
                            self.at += 1;
                            return Some(Json::Object(pairs));
                        }
                        _ => return None,
                    }
                }
            }
            b'-' | b'0'..=b'9' => self.number(),
            _ => None,
        }
    }

    fn digits(&mut self) -> usize {
        let from = self.at;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.at += 1;
        }
        self.at - from
    }

    fn number(&mut self) -> Option<Json> {
        let from = self.at;
        if self.peek() == Some(b'-') {
            self.at += 1;
        }
        if self.peek()? == b'0' {
            self.at += 1;
        } else if self.digits() == 0 {
            return None;
        }
        if self.peek() == Some(b'.') {
            self.at += 1;
            if self.digits() == 0 {
                return None;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.at += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.at += 1;
            }
            if self.digits() == 0 {
                return None;
            }
        }
        Some(Json::Number(self.source.get(from..self.at)?.to_string()))
    }

    fn hex4(&mut self) -> Option<u32> {
        let digits = self.source.get(self.at..self.at + 4)?;
        if !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        self.at += 4;
        u32::from_str_radix(digits, 16).ok()
    }

    fn string(&mut self) -> Option<String> {
        self.at += 1;
        let mut out = String::new();
        loop {
            let from = self.at;
            while !matches!(self.peek()?, b'"' | b'\\' | 0..=0x1f) {
                self.at += 1;
            }
            out.push_str(self.source.get(from..self.at)?);
            match self.peek()? {
                b'"' => {
                    self.at += 1;
                    return Some(out);
                }
                b'\\' => {
                    self.at += 1;
                    let sign = self.peek()?;
                    self.at += 1;
                    match sign {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{8}'),
                        b'f' => out.push('\u{c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let first = self.hex4()?;
                            let mut point = first;
                            if (0xd800..0xdc00).contains(&first) {
                                // The first half of a pair. Without its second half it is not a character.
                                point = 0xfffd;
                                if self.text.get(self.at..self.at + 2) == Some(b"\\u") {
                                    let back = self.at;
                                    self.at += 2;
                                    let second = self.hex4()?;
                                    if (0xdc00..0xe000).contains(&second) {
                                        point =
                                            0x10000 + ((first - 0xd800) << 10) + (second - 0xdc00);
                                    } else {
                                        self.at = back;
                                    }
                                }
                            }
                            out.push(char::from_u32(point).unwrap_or('\u{fffd}'));
                        }
                        _ => return None,
                    }
                }
                // A control character may not stand in a text as it is.
                _ => return None,
            }
        }
    }
}

/// Writes a number the way JavaScript does: 1.0 is "1", and a very large or very small one has an exponent.
pub(crate) fn number_text(value: f64) -> String {
    if value.is_nan() || value.is_infinite() {
        return "null".to_string();
    }
    if value == 0.0 {
        return "0".to_string();
    }
    let size = value.abs();
    if (1e-6..1e21).contains(&size) {
        return format!("{value}");
    }
    let text = format!("{value:e}");
    match text.split_once('e') {
        Some((mantissa, exponent)) if !exponent.starts_with('-') => {
            format!("{mantissa}e+{exponent}")
        }
        _ => text,
    }
}

/// How long a text is the way JavaScript counts it, so that limits agree across languages.
pub(crate) fn utf16_length(text: &str) -> usize {
    text.chars().map(char::len_utf16).sum()
}

/// The first characters of a text.
pub(crate) fn cut_chars(text: &str, most: usize) -> &str {
    match text.char_indices().nth(most) {
        Some((at, _)) => &text[..at],
        None => text,
    }
}

/// The first bytes of a text, never cutting a character in two.
pub(crate) fn cut_bytes(text: &str, most: usize) -> &str {
    if text.len() <= most {
        return text;
    }
    let mut end = most;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Whether one text comes before another in the order JavaScript sorts text: by UTF-16 code unit.
pub(crate) fn utf16_order(a: &str, b: &str) -> std::cmp::Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// Writes a value as JSON with the names of every object in alphabetical order and every number
/// the way JavaScript writes it, so the same definition gives the same text in every language.
pub(crate) fn stable(out: &mut String, value: &Json) {
    match value {
        Json::Null => out.push_str("null"),
        Json::Bool(true) => out.push_str("true"),
        Json::Bool(false) => out.push_str("false"),
        Json::Number(text) => match text.parse::<f64>() {
            Ok(number) => out.push_str(&number_text(number)),
            Err(_) => out.push_str("null"),
        },
        Json::Text(text) => quote(out, text),
        Json::List(items) => {
            out.push('[');
            for (at, item) in items.iter().enumerate() {
                if at > 0 {
                    out.push(',');
                }
                stable(out, item);
            }
            out.push(']');
        }
        Json::Object(pairs) => {
            // A name written twice counts once, with its last value.
            let mut names: Vec<&str> = pairs.iter().map(|(name, _)| name.as_str()).collect();
            names.sort_by(|a, b| utf16_order(a, b));
            names.dedup();
            out.push('{');
            for (at, name) in names.iter().enumerate() {
                if at > 0 {
                    out.push(',');
                }
                quote(out, name);
                out.push(':');
                if let Some(item) = value.get(name) {
                    stable(out, item);
                }
            }
            out.push('}');
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_and_writes_what_it_read() {
        let text = r#"{"b":1.0,"a":[true,null,"x\n\"y\u00e9\ud83d\ude00"],"n":-1.5e+10,"big":12345678901234567890}"#;
        let value = Json::read(text.as_bytes()).unwrap();
        assert_eq!(value.get("b").unwrap(), &Json::Number("1.0".into()));
        assert_eq!(value.write(), "{\"b\":1.0,\"a\":[true,null,\"x\\n\\\"y\u{e9}\u{1f600}\"],\"n\":-1.5e+10,\"big\":12345678901234567890}");
    }

    #[test]
    fn refuses_what_is_not_json() {
        for text in [
            "",
            "{",
            "{\"a\":1,}",
            "[1 2]",
            "01",
            "1.",
            "\"a",
            "{\"a\":1} x",
            "nul",
            "\"\u{1}\"",
            "{a:1}",
            "+1",
        ] {
            assert!(Json::read(text.as_bytes()).is_none(), "{text}");
        }
        assert!(Json::read(&[b'"', 0xff, b'"']).is_none());
        assert!(Json::read("[".repeat(500).as_bytes()).is_none());
    }

    #[test]
    fn writes_numbers_as_javascript_does() {
        for (value, text) in [
            (1.0, "1"),
            (-0.0, "0"),
            (0.1 + 0.2, "0.30000000000000004"),
            (1e21, "1e+21"),
            (1e-7, "1e-7"),
            (1.5e-7, "1.5e-7"),
            (123456789012345680000.0, "123456789012345680000"),
            (-2.5, "-2.5"),
            (0.000001, "0.000001"),
            (1.7976931348623157e308, "1.7976931348623157e+308"),
        ] {
            assert_eq!(number_text(value), text);
        }
    }

    #[test]
    fn writes_a_definition_the_same_way_every_time() {
        let value =
            Json::read(r#"{"b":1.0,"a":{"z":[1,2.50],"é":null,"Z":"x"}}"#.as_bytes()).unwrap();
        let mut out = String::new();
        stable(&mut out, &value);
        assert_eq!(
            out,
            "{\"a\":{\"Z\":\"x\",\"z\":[1,2.5],\"é\":null},\"b\":1}"
        );
    }
}
