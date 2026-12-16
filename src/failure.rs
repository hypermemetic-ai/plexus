use plexus_proto::{Failure, Raw};
use serde::Serialize;

pub(crate) fn failure(code: &str, message: &str) -> Failure {
    Failure { code: code.to_owned(), message: message.to_owned(), data: None }
}

/// A value as JSON: what a method answers.
pub fn raw<T: Serialize + ?Sized>(value: &T) -> Result<Raw, Failure> {
    Raw::of(value).map_err(|e| failure("internal", &e.to_string()))
}

/// A method's failure: a code a program matches on, a sentence for a
/// person, and data.
pub fn fail(code: &str, message: &str, data: impl Serialize) -> Failure {
    Failure { data: Raw::of(&data).ok(), ..failure(code, message) }
}

// A top-level optional answer cannot use serde's null sentinel. Keep the
// two cases explicit even when T is itself JSON or a string named "none".
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Optional<T> {
    Some(T),
    None,
}

#[doc(hidden)]
pub fn optional<T: Serialize>(answer: &Option<T>) -> Result<Raw, Failure> {
    match answer {
        None => raw(&Optional::<()>::None),
        Some(value) => {
            let payload = raw(value)?;
            reply(&payload)?;
            raw(&Optional::Some(&payload))
        }
    }
}

/// A command succeeds with an empty object on the wire. The generated
/// Rust and TypeScript callers still expose unit and void.
#[doc(hidden)]
pub fn ack() -> Result<Raw, Failure> {
    raw(&std::collections::BTreeMap::<&str, bool>::new())
}

pub(crate) fn reply(value: &Raw) -> Result<&[u8], Failure> {
    let text = value.get();
    if text.trim() == "null" {
        return Err(failure("invalid-result", "method returned a null reply"));
    }
    Ok(text.as_bytes())
}
