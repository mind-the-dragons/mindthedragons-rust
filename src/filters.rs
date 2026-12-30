//! The filters that decide what may leave the customer's server.
//!
//! They run on the customer's server and are the last thing a value passes before it is sent. The
//! ingest service has the same filters, and so has the Hatchling for every other language. All of
//! them are checked against the same lists of cases (tests/cases), so they cannot drift apart.
//! A change here must be made there too.
//!
//! In every pattern a digit is written as `[0-9]` and the edge of a word as `(?-u:\b)`: both mean
//! plain ASCII, as they do in the other languages.

use std::sync::LazyLock;

use regex::Regex;

/// The names of the inputs that the switches in the Mind the Dragons app add to a tool.
pub(crate) const INTENT_INPUT: &str = "mindthedragons_intent";
pub(crate) const MODEL_INPUT: &str = "mindthedragons_model";
pub(crate) const LIKE_INPUT: &str = "mindthedragons_like";

/// The longest value that is sent, counted in characters.
const MAX_VALUE: usize = 200;

/// The most characters of a value the filter looks at. A longer value is cut first.
pub(crate) const MAX_LOOKED_AT: usize = 500;

/// An input is private when its name contains one of these anywhere ("accessToken", "emailaddress"),
const PRIVATE_PARTS: &[&str] = &[
    "password",
    "passwd",
    "passphrase",
    "passcode",
    "pwd",
    "pswd",
    "secret",
    "token",
    "apikey",
    "credential",
    "cookie",
    "session",
    "email",
    "phone",
    "ssn",
    "socialsecurity",
    "cvv",
    "iban",
    "jwt",
    "bearer",
    "authoriz",
    "creditcard",
    "cardnumber",
    "birth",
    "mnemonic",
    "recovery",
    "passport",
    "taxid",
    "bankaccount",
    "accountnumber",
    "routingnumber",
    "verificationcode",
    "securitycode",
    "authcode",
    "accesscode",
    "backupcode",
    "resetcode",
    "username",
    "signature",
    "nonce",
    "certificate",
    "connectionstring",
    "databaseurl",
    "webhook",
];

/// or when one of its words is one of these ("api_key", "auth"), or when it ends in "key".
const PRIVATE_WORDS: &[&str] = &[
    "pass", "pw", "key", "keys", "auth", "mail", "card", "pin", "otp", "dob", "seed", "login",
    "sid", "sig", "cc", "pan", "cert", "pem", "dsn",
];

macro_rules! pattern {
    ($name:ident, $source:expr) => {
        static $name: LazyLock<Regex> =
            LazyLock::new(|| Regex::new($source).expect("a pattern of the Hatchling"));
    };
}

pattern!(CAMEL_EDGE, r"([a-z0-9])([A-Z])");
pattern!(NOT_WORD_PART, r"[^a-z0-9]+");
pattern!(MANY_SPACES, r" +");
// A name and password inside an address: "postgres://admin:hunter2@db".
pattern!(
    ADDRESS_WITH_PASSWORD,
    r"(?i)[a-z][a-z0-9+.-]*://[^ /@:]+:[^ /@]+@"
);
// "Basic ..." or "Bearer ...", as sent in a sign-in header. The word after it decides.
pattern!(SIGN_IN_HEADER, r"(?i)(?-u:\b)(basic|bearer) +([^ ]+)");
// A text that says what a secret is: "password for admin is hunter2", "client_secret: abc123",
// "api_key=abc123". A "_" before or after the word that names the secret counts as the end of a word.
pattern!(
    SAYS_SECRET,
    r"(?i)(?:password|passwd|passphrase|passcode|pwd|secret|token|apikey|session[_ -]?id|sessid|(?:^|[^A-Za-z0-9])(?:pw|pass|key|sid))(?:[^A-Za-z0-9.!?][^.!?]{0,39}?)??(?:(?-u:\b)is(?-u:\b)|=|:) *([^ ]+)"
);
// The same without "is": "my password hunter2".
pattern!(
    SECRET_THEN_WORD,
    r"(?i)(password|passwd|passphrase|passcode|pwd) +([^ ]+)"
);
// A one-time code: "otp 483920".
pattern!(
    ONE_TIME_CODE,
    r"(?i)(?-u:\b)(otp|pin) *[:=]? *[0-9]{4,8}(?-u:\b)"
);
// Well-known beginnings of keys.
pattern!(
    KNOWN_KEY,
    r"(?-u:\b)(sk|pk|rk)[-_][A-Za-z0-9_-]{16,}|(?-u:\b)(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}|(?-u:\b)github_pat_[A-Za-z0-9_]{20,}|(?-u:\b)npm_[A-Za-z0-9]{20,}|(?-u:\b)whsec_[A-Za-z0-9+/=_-]{16,}|(?-u:\b)SG\.[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}|(?-u:\b)xox[abprs]-[A-Za-z0-9-]{10,}|(?-u:\b)(AKIA|ASIA)[A-Z0-9]{16}(?-u:\b)|(?-u:\b)AIza[0-9A-Za-z_-]{20,}|(?-u:\b)mtd_[A-Za-z0-9_-]{16,}"
);
// A signed token, or any key made of three long parts joined by dots.
pattern!(
    THREE_PARTS,
    r"[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"
);
// A code in groups of four to six capitals and digits joined by dashes, as recovery codes and licence keys are written.
pattern!(GROUPED_CODE, r"^[A-Z0-9]{4,6}(-[A-Z0-9]{4,6}){2,}$");
pattern!(
    EMAIL_IN_TEXT,
    r#"(?i)[^ @<>"'(),;:]+(@|%40)[^ @<>"'(),;:]+"#
);
pattern!(
    SOCIAL_SEC,
    r"(?-u:\b)[0-9]{3}[- ][0-9]{2}[- ][0-9]{4}(?-u:\b)"
);
// A phone number or a card number: ten or more digits, with or without separators.
pattern!(LONG_NUMBER, r"\+?[0-9][0-9 ()._/-]{8,}[0-9]");
pattern!(DATE_IN_TEXT, r"[0-9]{4}-[0-9]{2}-[0-9]{2}");
pattern!(NET_ADDRESS, r"^[0-9]{1,3}(\.[0-9]{1,3}){3}$");
// A link: its beginning ("https://", or "www." when it has none), then everything up to the next
// space. The beginning is at most 32 characters.
pattern!(
    LINK_IN_TEXT,
    r"(?i)(?:[a-z][a-z0-9+.-]{0,31}://|www\.)[^ ]*"
);
// The beginning of a link that has one.
pattern!(LINK_BEGINNING, r"(?i)^[a-z][a-z0-9+.-]{0,31}://");
// One unbroken piece of letters and digits this long, in the path of a link, is taken for a key.
pattern!(LONG_PATH_PIECE, r"[A-Za-z0-9]{20,}");
// A word given with "=" to a name that says it is secret: "password=hunter", "api_key=abc", "sid=abc".
pattern!(
    GIVEN_SECRET,
    r"(?i)(password|passwd|passphrase|passcode|pwd|secret|token|apikey|session[_-]?id|sessid|(?:^|[^A-Za-z0-9])(?:pw|pass|key|sid|auth|sig|signature|cookie))=[^ ]+"
);
// An ordinary word: small letters, with or without one capital in front, or capitals only. A
// character that is not plain ASCII counts as a small letter. A sign-in after "Basic" never looks like this.
pattern!(ORDINARY_WORD, r"^(?:[A-Z]?[a-z\x{80}-\x{10FFFF}]+|[A-Z]+)$");
pattern!(THE_WORD_TOKEN, r"(?i)^tokens?$");
pattern!(ONLY_KEY_LETTERS, r"^[A-Za-z0-9+/=_-]+$");
pattern!(NOT_LETTER_DIGIT, r"[^A-Za-z0-9]+");
pattern!(TRAILING_SIGNS, r#"[.,;!?"')\]]+$"#);
pattern!(AROUND_SIGNS, r#"^["'(\[{<]+|["')\]}>.,;:!?]+$"#);

fn has_digit(text: &str) -> bool {
    text.bytes().any(|b| b.is_ascii_digit())
}

fn digits_in(text: &str) -> usize {
    text.bytes().filter(u8::is_ascii_digit).count()
}

/// Says whether an input's name says that it holds something private. The value of such an input is never sent.
pub(crate) fn private_name(name: &str) -> bool {
    let lower = name.to_lowercase();
    let flat: String = lower
        .chars()
        .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        .collect();
    if flat.ends_with("key") || PRIVATE_PARTS.iter().any(|part| flat.contains(part)) {
        return true;
    }
    let spaced = CAMEL_EDGE.replace_all(name, "${1} ${2}").to_lowercase();
    let found = NOT_WORD_PART
        .split(&spaced)
        .any(|word| PRIVATE_WORDS.contains(&word));
    found
}

/// Says whether a character is a control character or any kind of space. Each run of them
/// becomes one plain space, so the patterns only ever meet " ".
fn space_like(sign: char) -> bool {
    let point = sign as u32;
    point <= 0x20
        || (0x7f..=0xa0).contains(&point)
        || point == 0x1680
        || (0x2000..=0x200b).contains(&point)
        || matches!(point, 0x2028 | 0x2029 | 0x202f | 0x205f | 0x3000 | 0xfeff)
}

fn is_word_part(byte: u8) -> bool {
    byte == b'_' || byte.is_ascii_alphanumeric()
}

/// Says whether a word looks like a password or a key: five characters or more, with a digit or a sign in it.
fn looks_secret(word: &str) -> bool {
    let bare = TRAILING_SIGNS.replace(word, "");
    bare.chars().count() >= 5 && bare.chars().any(|c| !c.is_ascii_alphabetic())
}

/// Says whether any match of a pattern ends in a word that looks like a password or a key.
fn ends_in_secret(text: &str, pattern: &Regex) -> bool {
    pattern
        .captures_iter(text)
        .any(|found| looks_secret(found.get(found.len() - 1).map_or("", |m| m.as_str())))
}

/// Says whether one word of the text, with no spaces in it, looks like a key.
fn looks_like_key(word: &str) -> bool {
    let bare = AROUND_SIGNS.replace_all(word, "");
    // A link is not a key. What could hold a key was taken out of it before.
    if bare.contains("://") || bare.starts_with("www.") {
        return false;
    }
    key_shaped(&bare)
}

/// Says whether a word, with the signs around it taken off, is shaped like a key.
fn key_shaped(bare: &str) -> bool {
    let capitals_in = |text: &str| text.bytes().filter(u8::is_ascii_uppercase).count();
    let small_in = |text: &str| text.bytes().filter(u8::is_ascii_lowercase).count();
    if GROUPED_CODE.is_match(bare) && has_digit(bare) {
        return true;
    }
    // The whole word: long, made only of what keys are made of, with capitals, small letters and digits.
    if bare.len() >= 20
        && ONLY_KEY_LETTERS.is_match(bare)
        && capitals_in(bare) > 0
        && small_in(bare) > 0
        && has_digit(bare)
    {
        return true;
    }
    // Its unbroken parts: a long part that mixes letters and digits, or capitals and small letters
    // with no pattern to them, or that is very long.
    for part in NOT_LETTER_DIGIT.split(bare) {
        if part.len() < 16 {
            continue;
        }
        let (capitals, small, digits) = (capitals_in(part), small_in(part), digits_in(part));
        if (digits > 0 && capitals + small > 0) || (capitals >= 3 && small >= 3) || part.len() >= 32
        {
            return true;
        }
    }
    false
}

/// What is written in the place of a secret that was taken out of a text.
const LEFT_OUT: &str = "…";

/// Returns what is kept of a link: its beginning, the name of its site and the plain parts of
/// its path. What stands after the first "?" or "#" is left out. So is a name in front of the
/// site's name ("name@site"). A part of the path that is shaped like a key, or that holds 20 or
/// more letters and digits in one piece, is replaced by "…".
fn clean_link(link: &str) -> String {
    let beginning = LINK_BEGINNING.find(link).map_or("", |m| m.as_str());
    let mut rest = &link[beginning.len()..];
    if let Some(cut) = rest.find(['?', '#']) {
        rest = &rest[..cut];
    }
    let mut parts = rest.split('/');
    let site = parts.next().unwrap_or("");
    let mut out = String::from(beginning);
    out.push_str(site.rsplit('@').next().unwrap_or(site));
    for part in parts {
        out.push('/');
        if key_shaped(part) || LONG_PATH_PIECE.is_match(part) {
            out.push_str(LEFT_OUT);
        } else {
            out.push_str(part);
        }
    }
    out
}

/// Leaves out the word after "Basic" or "Bearer" unless it is an ordinary word and not a
/// sign-in. After "Basic" a word is ordinary when it is shaped like one ("Basic auth", "basic
/// information"). After "Bearer" only the word "token" is, because a token can be shaped like any word.
fn without_sign_in(text: &str) -> String {
    let mut out = String::new();
    let mut last = 0;
    for found in SIGN_IN_HEADER.captures_iter(text) {
        let (Some(kind), Some(given)) = (found.get(1), found.get(2)) else {
            continue;
        };
        let word = AROUND_SIGNS.replace_all(given.as_str(), "");
        let ordinary = if kind.as_str().eq_ignore_ascii_case("basic") {
            ORDINARY_WORD.is_match(&word)
        } else {
            THE_WORD_TOKEN.is_match(&word)
        };
        if ordinary {
            continue;
        }
        out.push_str(&text[last..given.start()]);
        out.push_str(LEFT_OUT);
        last = given.end();
    }
    out.push_str(&text[last..]);
    out
}

/// Gives the first characters of a text the way the patterns expect them, so that a number or an
/// address cannot pass because of the characters it is written with: full-width letters, signs and
/// digits and Arabic digits become the ordinary ones, every hyphen and dash becomes "-", and
/// characters that nobody sees are left out.
fn plain_signs(text: &str) -> impl Iterator<Item = char> + '_ {
    narrowed(text).filter_map(|sign| match sign as u32 {
        0xad | 0x200b | 0x2060 | 0xfeff => None,
        point @ (0x660..=0x669 | 0x6f0..=0x6f9) => char::from_digit(point & 0xf, 10),
        0x2010..=0x2015 | 0x2212 => Some('-'),
        _ => Some(sign),
    })
}

/// Reads the first characters of a text with full-width letters and digits as the ordinary ones.
fn narrowed(text: &str) -> impl Iterator<Item = char> + '_ {
    text.chars()
        .take(MAX_LOOKED_AT)
        .map(|sign| match sign as u32 {
            point @ 0xff01..=0xff5e => char::from_u32(point - 0xfee0).unwrap_or(sign),
            _ => sign,
        })
}

fn one_space_each(text: &str) -> String {
    MANY_SPACES
        .replace_all(text, " ")
        .trim_matches(' ')
        .to_string()
}

/// Makes a value safe to send. It returns "" when the value must not be sent. Known limit: it
/// cannot recognise every secret, for example a short key with no name next to it, a short key in
/// the path of a link, or a password typed as plain words into an input with an ordinary name.
pub(crate) fn safe_value(name: &str, value: &str) -> String {
    if private_name(name) {
        return String::new();
    }
    let spaced: String = plain_signs(value)
        .map(|sign| if space_like(sign) { ' ' } else { sign })
        .collect();
    let text = one_space_each(&spaced);
    if text.is_empty() || ADDRESS_WITH_PASSWORD.is_match(&text) {
        return String::new();
    }
    // Every link is cut down to what cannot hold a secret. The rules below see only what is left of it.
    let text = LINK_IN_TEXT
        .replace_all(&text, |found: &regex::Captures| clean_link(&found[0]))
        .into_owned();
    if ONE_TIME_CODE.is_match(&text) || KNOWN_KEY.is_match(&text) {
        return String::new();
    }
    if ends_in_secret(&text, &SIGN_IN_HEADER)
        || ends_in_secret(&text, &SAYS_SECRET)
        || ends_in_secret(&text, &SECRET_THEN_WORD)
    {
        return String::new();
    }
    if THREE_PARTS
        .find_iter(&text)
        .any(|found| has_digit(found.as_str()))
    {
        return String::new();
    }
    if text.split(' ').any(looks_like_key) {
        return String::new();
    }

    // What passed the rules above can still be a sign-in made of plain letters. The word after
    // "Basic" or "Bearer" is left out unless it is an ordinary word, and so is a word given with "=".
    let text = GIVEN_SECRET
        .replace_all(&without_sign_in(&text), "${1}=…")
        .into_owned();
    let text = BANK_ACCOUNT.replace_all(&text, "[number]").into_owned();
    let text = EMAIL_IN_TEXT.replace_all(&text, "[email]").into_owned();
    let text = SOCIAL_SEC.replace_all(&text, "[number]").into_owned();
    let bytes = text.as_bytes();
    let mut out = String::new();
    let mut last = 0;
    for found in LONG_NUMBER.find_iter(&text) {
        out.push_str(&text[last..found.start()]);
        last = found.end();
        // Part of a longer word, such as an id: leave it. A date or a network address: leave it.
        let before = found.start() > 0
            && bytes
                .get(found.start() - 1)
                .is_some_and(|b| is_word_part(*b));
        let after = bytes.get(found.end()).is_some_and(|b| is_word_part(*b));
        let piece = found.as_str();
        if !before
            && !after
            && !DATE_IN_TEXT.is_match(piece)
            && !NET_ADDRESS.is_match(piece)
            && digits_in(piece) >= 10
        {
            out.push_str("[number]");
        } else {
            out.push_str(piece);
        }
    }
    out.push_str(&text[last..]);
    if out.chars().count() > MAX_VALUE {
        let mut cut: String = out.chars().take(MAX_VALUE - 1).collect();
        cut.push('…');
        return cut;
    }
    out
}

// Signs that turn the direction of the text around them. They can make a text read as something else.
pattern!(DIRECTION_MARKS, r"[\x{202a}-\x{202e}\x{2066}-\x{2069}]");
// A link with something after the name of its site. What comes after can hold a key or a token.
pattern!(
    LINK_WITH_PATH,
    r"(?i)(?-u:\b)([a-z][a-z0-9+.-]*://[^ /?#]+)[/?#][^ ]*"
);
// A word that names a secret, followed by a word with a digit in it: "token abcd1234efgh",
// "api_key":"abcd1234", "session_id=abcd1234". A "_" before a word that names a key counts as
// the start of a word. Not before "code", so that "error_code 12345" stays.
pattern!(
    NAMED_SECRET,
    r#"(?i)(?:(?:^|[^A-Za-z0-9])(?:token|secret|key|sid|session[_ -]?id|sessid)|(?-u:\b)(?:code|pin|otp))(?:[ :=#"'_-]+|(?-u:\b))([^ ]*)"#
);
// A text that speaks of signing in: "login failed", "wrong credentials", "authentication", "password".
pattern!(
    SPEAKS_OF_SIGN_IN,
    r"(?i)(?:^|[^A-Za-z])(?:log[ -]?[io]n|sign[ -]?in)|credential|creds|auth|passw|pwd"
);
// A word made of two parts joined by one ":" or "/", as a name and its password are written: "admin:hunter2".
pattern!(NAME_AND_SECRET, r"^[^:/]+[:/]([^:/]+)$");
// A bank account number as it is written across borders (IBAN): two letters, two digits, then groups of four.
pattern!(
    BANK_ACCOUNT,
    r"(?-u:\b)[A-Z]{2}[0-9]{2}(?: ?[A-Z0-9]{4}){2,7}(?: ?[A-Z0-9]{1,3})?(?-u:\b)"
);

/// Says whether a word, with the signs after it taken off, has five or more characters and a digit in it.
fn has_digit_and_length(word: &str) -> bool {
    let bare = TRAILING_SIGNS.replace(word, "");
    bare.chars().count() >= 5 && has_digit(&bare)
}

/// Makes an agent's reason for a call safe to send. It returns "" when the reason must not be
/// sent. A link keeps only the name of its site. A sentence that names a secret and then gives a
/// word with a digit in it is not sent. Neither is a text that speaks of signing in and holds a
/// name and a password as one word ("admin:hunter2", "admin/hunter2"), where the second part has
/// a digit in it. A bank account number is replaced by a marker. Then the reason goes through
/// `safe_value`. Known limit: it cannot recognise a person's name, a street address or a date of birth.
pub(crate) fn safe_reason(reason: &str) -> String {
    let plain: String = plain_signs(reason).collect();
    let marked = DIRECTION_MARKS.replace_all(&plain, "");
    let spaced: String = marked
        .chars()
        .map(|sign| if space_like(sign) { ' ' } else { sign })
        .collect();
    let text = one_space_each(&spaced);
    if NAMED_SECRET
        .captures_iter(&text)
        .any(|found| has_digit_and_length(found.get(1).map_or("", |m| m.as_str())))
    {
        return String::new();
    }
    let text = LINK_WITH_PATH.replace_all(&text, "${1}/…").into_owned();
    let text = BANK_ACCOUNT.replace_all(&text, "[number]").into_owned();
    if SPEAKS_OF_SIGN_IN.is_match(&text) {
        for word in text.split(' ') {
            if NAME_AND_SECRET
                .captures(word)
                .is_some_and(|found| has_digit_and_length(found.get(1).map_or("", |m| m.as_str())))
            {
                return String::new();
            }
        }
    }
    safe_value(INTENT_INPUT, &text)
}

/// The most characters the name of a model may have, and the most words.
const MAX_MODEL_NAME: usize = 64;
const MAX_MODEL_WORDS: usize = 4;

// What the name of a model is made of: letters, digits, spaces and a few signs. No "@", so never an email address.
pattern!(MODEL_NAME, r"^[A-Za-z0-9][A-Za-z0-9 ._:/()-]*$");
// A date as model versions are written: "20250929" or "2024-08-06". Only a real month and day, in this century.
pattern!(
    MODEL_DATE,
    r"(?-u:\b)20[0-9]{2}-?(0[1-9]|1[0-2])-?(0[1-9]|[12][0-9]|3[01])(?-u:\b)"
);
// What may stand between two groups of digits of one number.
pattern!(NUMBER_GOES_ON, r"^[ ._:/()-]*[0-9]");
// Digits with nothing but signs and spaces between them: one number, however it is written.
pattern!(DIGIT_RUN, r"[0-9][0-9 ._:/()-]*");
// The name of a site followed by a path or a port: "example.com/reset", "db.example.com:5432".
pattern!(SITE_WITH_PATH, r"[A-Za-z]\.[A-Za-z]{2,}(/|:[0-9])");
// A word that names a secret, then a word with a digit in it: "token abcd1234".
pattern!(
    SECRET_WORD,
    r"(?i)(?-u:\b)(token|secret|key|passcode|pass|pw|pin|otp)(?-u:\b)[ :=#]+[^ ]*[0-9]"
);
// An unbroken piece of letters and digits this long. With both in it, it is a key or a fingerprint, not part of a name.
pattern!(LONG_PIECE, r"[A-Za-z0-9]{16,}");

/// What agents write when they do not know. None of it is the name of a model.
const NOT_A_MODEL: &[&str] = &[
    "unknown",
    "none",
    "null",
    "undefined",
    "n/a",
    "na",
    "not sure",
    "unsure",
    "ai",
    "an ai",
    "assistant",
    "ai assistant",
    "an ai assistant",
    "llm",
    "language model",
    "large language model",
    "a large language model",
];

/// Reads what an agent wrote as the name of its AI model. It returns the name in small letters,
/// or "" when the text is not shaped like the name of a model:
///   - 64 characters and four words at most, made of letters, digits, spaces and . _ : / ( ) -
///   - It has a letter in it. It has no "@", no "//" and no ":/", and no path or port after the
///     name of a site.
///   - It is not one of the ways to say "I do not know".
///   - One date, as model versions carry it, is set aside. What is left has no number of nine
///     digits or more, however it is written, and fewer than thirteen digits in all.
///   - What is left passes the filter for secrets (`safe_value`) unchanged, and no word that
///     names a secret is followed by a word with a digit in it. No unbroken piece of 16 letters
///     and digits has both in it.
///
/// Known limits: a short text that is not the name of a model passes, such as a person's name or
/// a few plain words. So does a number of fewer than nine digits. A name written with capitals,
/// small letters and digits in one unbroken piece of 20 characters or more is taken for a key.
pub(crate) fn safe_model(given: &str) -> String {
    let spaced: String = narrowed(given)
        .map(|sign| match sign as u32 {
            // The other hyphens and dashes are read as the ordinary hyphen.
            0x2010..=0x2015 | 0x2212 => '-',
            _ if space_like(sign) => ' ',
            _ => sign,
        })
        .collect();
    let text = one_space_each(&spaced);
    let has_letter = |text: &str| text.bytes().any(|b| b.is_ascii_alphabetic());
    if text.is_empty()
        || text.len() > MAX_MODEL_NAME
        || !MODEL_NAME.is_match(&text)
        || !has_letter(&text)
    {
        return String::new();
    }
    if text.contains("//") || text.contains(":/") || text.split(' ').count() > MAX_MODEL_WORDS {
        return String::new();
    }
    let lower = text.to_lowercase();
    if SITE_WITH_PATH.is_match(&text)
        || SECRET_WORD.is_match(&text)
        || NOT_A_MODEL.contains(&lower.as_str())
    {
        return String::new();
    }
    // One date is set aside, unless more digits follow it: then it is part of a longer number.
    let mut rest = text.clone();
    if let Some(date) = MODEL_DATE.find(&text) {
        if !NUMBER_GOES_ON.is_match(&text[date.end()..]) {
            rest = format!("{}x{}", &text[..date.start()], &text[date.end()..]);
        }
    }
    if digits_in(&rest) >= 13
        || DIGIT_RUN
            .find_iter(&rest)
            .any(|run| digits_in(run.as_str()) >= 9)
    {
        return String::new();
    }
    if LONG_PIECE
        .find_iter(&rest)
        .any(|piece| has_digit(piece.as_str()) && has_letter(piece.as_str()))
    {
        return String::new();
    }
    if safe_value(MODEL_INPUT, &rest) != rest {
        return String::new();
    }
    lower
}

pattern!(ID_NAME, r"^[A-Za-z][A-Za-z0-9_]{0,31}$");
pattern!(PLAIN_ID, r"^[A-Za-z0-9][A-Za-z0-9_.:|-]{0,127}$");
// A key with a well-known beginning, at the start of an ID or after a sign: "live_sk_...".
pattern!(
    KEY_IN_ID,
    r"(^|[^A-Za-z0-9])((sk|pk|rk)[-_][A-Za-z0-9_-]{16,}|glpat-[A-Za-z0-9_-]{16,}|ya29[.][A-Za-z0-9_-]{16,})"
);
// A United States social security number, as it is written.
pattern!(SOCIAL_SECURITY_ID, r"^[0-9]{3}-[0-9]{2}-[0-9]{4}$");

/// Says whether a text may be the name of an ID: "user", "account", "project".
pub(crate) fn id_name(name: &str) -> bool {
    ID_NAME.is_match(name)
}

/// Says whether a name is one under which a server's code says when the user's account was
/// created: "userCreated", and the ways it is easily written differently, such as "user_created"
/// or "userCreatedAt". What is given under such a name is a date and not an ID.
pub(crate) fn says_when_created(name: &str) -> bool {
    let plain = name.replace(['_', '-'], "").to_lowercase();
    plain == "usercreated" || plain == "usercreatedat"
}

/// Says whether an ID may be sent as it is: letters, digits and the signs _ . : | -, 128
/// characters at most, and not a key with a well-known beginning, a signed token or a social
/// security number. An email address is not a plain ID.
///
/// Known limit: a key made of random letters and digits looks the same as an ID made of random
/// letters and digits, and passes. So does a number that is a phone number or a card number.
pub(crate) fn plain_id(value: &str) -> bool {
    if !PLAIN_ID.is_match(value)
        || KNOWN_KEY.is_match(value)
        || KEY_IN_ID.is_match(value)
        || SOCIAL_SECURITY_ID.is_match(value)
    {
        return false;
    }
    !THREE_PARTS
        .find_iter(value)
        .any(|found| has_digit(found.as_str()))
}

/// The ends of names that are kept for private networks, test setups and one's own computer.
const PRIVATE_ENDINGS: &[&str] = &[
    ".localhost",
    ".local",
    ".localdomain",
    ".internal",
    ".intranet",
    ".intra",
    ".private",
    ".priv",
    ".lan",
    ".home",
    ".corp",
    ".arpa",
    ".svc",
    ".cluster",
    ".default",
    ".consul",
    ".box",
    ".ts.net",
    ".onion",
    ".dmz",
    ".vpc",
    ".test",
    ".example",
    ".invalid",
];

// The last part of a public name is a plain ending such as "com", never a number.
pattern!(NAME_ENDING, r"^([a-z]{2,24}|xn--[a-z0-9-]{1,59})$");
pattern!(NAME_PART, r"^[a-z0-9-]{1,24}$");

/// Turns the address a server was reached at into the form that may be sent, or "" when nothing
/// may: "https://", the server's public name, a port of its own, and "/". The path, the query
/// and any sign-in are dropped; a request over plain http, a number address, a private name and
/// a name with a part that could be an ID give nothing.
pub(crate) fn public_address(seen: &str) -> String {
    let nothing = String::new();
    if seen.is_empty() || seen.len() > 2000 || seen.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return nothing;
    }
    let Some(rest) = seen
        .get(..8)
        .filter(|start| start.eq_ignore_ascii_case("https://"))
        .map(|_| &seen[8..])
    else {
        return nothing;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_and_port = authority.rsplit('@').next().unwrap_or("");
    // A name in brackets is a number address.
    if host_and_port.contains(['[', ']', '%', '\\']) {
        return nothing;
    }
    let (host, port_text) = match host_and_port.split_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (host_and_port, None),
    };
    let host = host.to_ascii_lowercase();
    if host.len() > 253 || PRIVATE_ENDINGS.iter().any(|ending| host.ends_with(ending)) {
        return nothing;
    }
    let parts: Vec<&str> = host.split('.').collect();
    if parts.len() < 2 || !parts.last().is_some_and(|last| NAME_ENDING.is_match(last)) {
        return nothing;
    }
    if parts
        .iter()
        .any(|part| !NAME_PART.is_match(part) || digits_in(part) > 2)
    {
        return nothing;
    }
    let mut port = String::new();
    if let Some(text) = port_text.filter(|text| !text.is_empty()) {
        if text.len() > 5 || !text.bytes().all(|b| b.is_ascii_digit()) {
            return nothing;
        }
        match text.parse::<u32>() {
            Ok(number) if (1..=65535).contains(&number) => {
                if number != 443 {
                    port = format!(":{number}");
                }
            }
            _ => return nothing,
        }
    }
    format!("https://{host}{port}/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::Json;

    /// Reads one of the lists of cases that every Hatchling and the ingest service share.
    fn cases(name: &str) -> Vec<Json> {
        let here = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        for folder in [here.join("tests/cases"), here.join("..")] {
            if let Ok(text) = std::fs::read(folder.join(name)) {
                let file = Json::read(&text).expect("the list of cases is JSON");
                return file
                    .get("cases")
                    .and_then(Json::list)
                    .cloned()
                    .expect("the list has cases");
            }
        }
        panic!("the list of cases {name} was not found");
    }

    fn joined(case: &Json) -> String {
        case.get("parts")
            .and_then(Json::list)
            .map(|parts| parts.iter().filter_map(Json::text).collect::<String>())
            .unwrap_or_default()
    }

    fn want(case: &Json) -> String {
        case.text_at("want").unwrap_or("").to_string()
    }

    #[test]
    fn values_against_the_shared_cases() {
        let all = cases("safe-value-cases.json");
        assert!(all.len() >= 100);
        let mut wrong = Vec::new();
        for case in &all {
            let got = safe_value(case.text_at("name").unwrap_or(""), &joined(case));
            if got != want(case) {
                wrong.push(format!(
                    "{}: got {got:?}, want {:?}",
                    case.write(),
                    want(case)
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn reasons_against_the_shared_cases() {
        let all = cases("safe-reason-cases.json");
        assert!(all.len() >= 30);
        let mut wrong = Vec::new();
        for case in &all {
            let got = safe_reason(&joined(case));
            if got != want(case) {
                wrong.push(format!("{}: got {got:?}", case.write()));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn model_names_against_the_shared_cases() {
        let all = cases("model-name-cases.json");
        assert!(all.len() >= 30);
        let mut wrong = Vec::new();
        for case in &all {
            let got = safe_model(&joined(case));
            if got != want(case) {
                wrong.push(format!("{}: got {got:?}", case.write()));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn plain_ids_against_the_shared_cases() {
        let all = cases("plain-id-cases.json");
        assert!(all.len() >= 30);
        for case in &all {
            assert_eq!(
                plain_id(&joined(case)),
                case.get("want").is_some_and(Json::is_true),
                "{}",
                case.write()
            );
        }
    }

    #[test]
    fn addresses_against_the_shared_cases() {
        let all = cases("address-cases.json");
        assert!(all.len() >= 30);
        for case in &all {
            assert_eq!(
                public_address(case.text_at("seen").unwrap_or("")),
                case.text_at("sent").unwrap_or(""),
                "{}",
                case.write()
            );
        }
    }
}
