//! What a server remembers about the switches between one start and the next.
//!
//! A server that has just started does not know which switches are on in the Mind the Dragons
//! app until the ingest service has answered once. A server that is started for each chat, as
//! one over standard input and output is, would then never list what a switch adds. So a server
//! that allows the switches keeps which of them are on in a small file in the cache folder of
//! the computer it runs on, and a server that starts reads it at once. The file holds six
//! yes-or-no values and a time, and nothing else. What it says counts for 30 days at most, and
//! what the service says replaces it. The Hatchlings for the other languages keep the same file.

use std::path::PathBuf;
use std::sync::atomic::Ordering;

use crate::json::Json;
use crate::recorder::{guarded, lock, Inner, REMEMBERED};
use crate::sha::{hex, sha256};

/// What is remembered is written again when it changed, and otherwise this often.
const REMEMBER_AGAIN: i64 = 60 * 60 * 1000;
/// What is remembered is a few words. A longer file is not ours and is not read.
const MAX_REMEMBERED: usize = 1000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Remembered {
    intent: bool,
    model: bool,
    like: bool,
    missing: bool,
    feedback: bool,
    errors: bool,
}

/// The folder the file is kept in. `None` when the computer has no cache folder.
pub(crate) fn memory_folder() -> Option<PathBuf> {
    let set = |name: &str| {
        std::env::var_os(name)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    };
    let folder = if cfg!(windows) {
        set("LocalAppData")?
    } else if cfg!(any(target_os = "macos", target_os = "ios")) {
        set("HOME")?.join("Library").join("Caches")
    } else {
        match set("XDG_CACHE_HOME") {
            Some(folder) if folder.is_absolute() => folder,
            Some(_) => return None,
            None => set("HOME")?.join(".cache"),
        }
    };
    Some(folder.join("mindthedragons"))
}

impl Inner {
    /// Tells the recorder where to remember the switches, and reads what an earlier start knew.
    /// It is called once, when the server is given to the one line, never during a call.
    pub(crate) fn use_memory(&self, folder: Option<PathBuf>, endpoint: &str) {
        guarded(|| {
            let Some(folder) = folder.filter(|_| !self.no_values.load(Ordering::Relaxed)) else {
                return;
            };
            // The name holds a fingerprint of the server's key, so that it cannot be guessed and holds nothing of the key.
            let sum =
                sha256(format!("mindthedragons-settings-v1\n{endpoint}\n{}", self.key).as_bytes());
            let file = folder.join(format!("switches-{}.json", hex(&sum[..16])));
            let mut state = lock(&self.state);
            state.memory_file = Some(file.clone());
            if state.known {
                return;
            }
            let Some(said) = std::fs::read(&file)
                .ok()
                .filter(|text| text.len() <= MAX_REMEMBERED)
                .and_then(|text| Json::read(&text))
            else {
                return;
            };
            let Some(at) = said
                .get("at")
                .and_then(Json::number)
                .filter(|at| *at > 0.0 && *at < 1e16)
                .map(|at| at as i64)
            else {
                return;
            };
            // What is remembered is not used when it is too old or says it is from the future.
            let age = self.now() - at;
            if !(-5 * 60 * 1000..=REMEMBERED).contains(&age) {
                return;
            }
            let on = |name: &str| said.get(name).is_some_and(Json::is_true);
            state.intent_on = on("intent");
            state.model_on = on("model");
            state.like_on = on("like");
            state.missing_on = on("missing");
            state.feedback_on = on("feedback");
            state.errors_on = on("errors");
            state.known = true;
            state.known_at = at;
        });
    }

    /// Writes which switches are on to the file. It is called after the service said so, on a
    /// thread of the Hatchling's own. It writes when something changed, and otherwise once an
    /// hour. It never panics.
    pub(crate) fn remember(&self) {
        guarded(|| {
            let now = self.now();
            let (file, said) = {
                let state = lock(&self.state);
                let said = Remembered {
                    intent: state.intent_on,
                    model: state.model_on,
                    like: state.like_on,
                    missing: state.missing_on,
                    feedback: state.feedback_on,
                    errors: state.errors_on,
                };
                let unchanged = state.remembered_what == Some(said)
                    && now - state.remembered_at < REMEMBER_AGAIN;
                match &state.memory_file {
                    Some(file) if !unchanged => (file.clone(), said),
                    _ => return,
                }
            };
            let text = Json::object_of(&[
                ("intent", Json::Bool(said.intent)),
                ("model", Json::Bool(said.model)),
                ("like", Json::Bool(said.like)),
                ("missing", Json::Bool(said.missing)),
                ("feedback", Json::Bool(said.feedback)),
                ("errors", Json::Bool(said.errors)),
                ("at", Json::of_number(now)),
            ])
            .write();
            if let Some(folder) = file.parent() {
                if make_private_folder(folder).is_err() {
                    return;
                }
            }
            // Written under another name first, so that a server that starts never reads half a file.
            let mut draft = file.clone().into_os_string();
            draft.push(".tmp");
            let draft = PathBuf::from(draft);
            if write_private(&draft, text.as_bytes()).is_err()
                || std::fs::rename(&draft, &file).is_err()
            {
                let _ = std::fs::remove_file(&draft);
                return;
            }
            // Noted only once it is written, so that a write that failed is tried again.
            let mut state = lock(&self.state);
            state.remembered_what = Some(said);
            state.remembered_at = now;
        });
    }
}

/// Makes a folder that only the user the server runs as can open.
fn make_private_folder(folder: &std::path::Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(folder)
}

/// Writes a file that only the user the server runs as can read.
fn write_private(file: &std::path::Path, text: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(file)?.write_all(text)
}
