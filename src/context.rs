//! Caller identities and the path keys used to open an activation.

use std::collections::HashMap;
use std::str::FromStr;

use crate::failure::failure;
use crate::{Caller, Failure};

/// Resolve a transport-proved caller against the activation's own state.
/// An implementation can reject identities the activation does not admit.
pub trait FromCaller<A>: Sized {
    fn from_caller(activation: &A, caller: &Caller) -> Result<Self, Failure>;
}

impl<A> FromCaller<A> for Caller {
    fn from_caller(_: &A, caller: &Caller) -> Result<Self, Failure> {
        Ok(caller.clone())
    }
}

/// An activation's context, filled on its own thread from the connection's
/// caller and the named keys on the activation's own path segment.
pub trait Context<A>: Sized {
    const KEYS: &'static [&'static str];
    fn from_context(activation: &A, caller: Option<&Caller>, keys: &ContextKeys) -> Result<Self, Failure>;
}

/// The named keys supplied on an activation's path segment.
#[derive(Clone, Default)]
pub struct ContextKeys(HashMap<String, String>);

// Only these ASCII bytes acquire a new spelling in a key value. Older
// literal percent signs followed by other text keep their original meaning.
const ESCAPES: [(char, &str); 5] = [('%', "%25"), (',', "%2C"), ('=', "%3D"), ('[', "%5B"), (']', "%5D")];

impl ContextKeys {
    /// Whether a decoded key value can be addressed in a bracketed group.
    pub fn valid_value(value: &str) -> bool {
        !value.is_empty() && !value.bytes().any(|b| b.is_ascii_control())
    }

    /// Write one logical key value into a path. Names and delimiters are
    /// written separately. Periods and Unicode are ordinary value text.
    pub fn encode_value(value: &str) -> Result<String, Failure> {
        if !Self::valid_value(value) { return Err(invalid("a context key must be nonempty and contain no control bytes")); }
        let mut wire = String::with_capacity(value.len());
        for c in value.chars() {
            match ESCAPES.iter().find(|(raw, _)| c == *raw) {
                Some((_, escaped)) => wire.push_str(escaped),
                None => wire.push(c),
            }
        }
        Ok(wire)
    }

    /// Read one wire value after splitting the group. Decode a reserved
    /// escape exactly once, so e.g. `%252C` represents the text `%2C`.
    fn decode_value(mut wire: &str) -> Result<String, Failure> {
        if !Self::valid_value(wire) || wire.contains(['[', ']', ',', '=']) {
            return Err(invalid("invalid value in context key"));
        }
        let mut value = String::with_capacity(wire.len());
        while let Some((plain, rest)) = wire.split_once('%') {
            value.push_str(plain);
            if let Some(hex) = rest.get(..2)
                && let Some((raw, _)) = ESCAPES.iter().find(|(_, escaped)| hex.eq_ignore_ascii_case(&escaped[1..]))
            {
                value.push(*raw);
                wire = &rest[2..];
            } else {
                value.push('%');
                wire = rest;
            }
        }
        value.push_str(wire);
        Ok(value)
    }

    /// Borrow a key's original text for a child taking `&str`.
    pub fn text(&self, key: &str) -> Result<&str, Failure> {
        self.0.get(key).map(String::as_str).ok_or_else(|| missing(key))
    }

    /// Read a declared key using its field type's `FromStr` implementation.
    pub fn parse<T: FromStr>(&self, key: &str) -> Result<T, Failure> {
        self.text(key)?.parse().map_err(|_| invalid(&format!("invalid context key `{key}`")))
    }

    fn pairs<'a>(&'a self, names: &'a [&str]) -> impl Iterator<Item = Result<(&'a str, &'a str), Failure>> {
        names.iter().map(|&name| Ok((name, self.text(name)?)))
    }

    /// Re-encode decoded fields when projecting them into a selected context.
    pub(crate) fn group(&self, names: &[&str]) -> Result<String, Failure> {
        if names.is_empty() { return Ok(String::new()); }
        let pairs = self.pairs(names).map(|pair| {
            let (name, value) = pair?;
            Ok(format!("{name}={}", Self::encode_value(value)?))
        }).collect::<Result<Vec<_>, Failure>>()?;
        Ok(format!("[{}]", pairs.join(",")))
    }

    /// Select a stable store directory, even for a long key or one containing
    /// slashes. Include the parent path (possibly an enclosing selection) and
    /// each declared key name and value. Control bytes cannot occur in keys.
    #[doc(hidden)]
    pub fn child_place(&self, at: &str, names: &[&str], canonical: impl Fn(&str) -> Option<String>) -> Result<String, Failure> {
        #[cfg(feature = "store")]
        if !names.is_empty() {
            use sha2::{Digest, Sha256};
            let mut hash = Sha256::new();
            hash.update(at);
            for pair in self.pairs(names) {
                let (key, value) = pair?;
                hash.update([0]);
                hash.update(key);
                hash.update([0]);
                hash.update(canonical(key).as_deref().unwrap_or(value));
            }
            return Ok(format!("_key.{:x}", hash.finalize()));
        }
        #[cfg(not(feature = "store"))]
        let _ = (names, canonical);
        Ok(at.to_owned())
    }

    pub(crate) fn check(&self, expected: &[&str]) -> Result<(), Failure> {
        if let Some(key) = self.0.keys().find(|key| !expected.contains(&key.as_str())) {
            return Err(invalid(&format!("unexpected context key `{key}`")));
        }
        if let Some(key) = expected.iter().find(|key| !self.0.contains_key(**key)) {
            return Err(missing(key));
        }
        Ok(())
    }
}

/// Connection identity and validated path keys for one local invocation.
#[doc(hidden)]
pub struct CallContext {
    pub(crate) chain: Option<crate::peer_access::Chain>,
    pub(crate) peers: Option<std::sync::Arc<crate::bindings::Bindings>>,
    pub(crate) input: Option<crate::RawInput>,
    caller: Option<Caller>,
    keys: ContextKeys,
}

impl CallContext {
    pub(crate) fn new(caller: Option<Caller>, keys: ContextKeys) -> Self {
        Self { chain: None, caller, keys, input: None, peers: None }
    }

    /// Take the streamed input of this call. Polling it grants the first
    /// credit, so a refused call never starts pulling its caller's source.
    pub fn take_input<T: 'static>(&mut self, decode: impl Fn(crate::Raw) -> Result<T, Failure> + Send + 'static) -> Result<crate::Input<T>, Failure> {
        self.receive(false, move |item| decode(item.json()?))
    }

    /// Raw binary chunks on capable peers, base64 JSON on text-only peers.
    pub fn take_byte_input(&mut self) -> Result<crate::Input<crate::Bytes>, Failure> {
        self.receive(true, crate::input::InputItem::bytes)
    }

    fn receive<T: 'static>(&mut self, bytes: bool, decode: impl Fn(crate::input::InputItem) -> Result<T, Failure> + Send + 'static) -> Result<crate::Input<T>, Failure> {
        self.input.take().map(|input| crate::Input::receive(input, bytes, decode))
            .ok_or_else(|| failure("invalid-params", "this method requires an input stream"))
    }

    pub fn peer<T: crate::PeerInterface>(&self) -> Result<crate::Peer<T>, Failure> {
        self.peers.as_ref().ok_or_else(|| failure("unavailable", "activation has no peer bindings"))?.resolve(None, self.chain.as_ref())
    }

    pub fn caller(&self) -> Option<&Caller> {
        self.caller.as_ref()
    }

    pub fn require_caller(&self) -> Result<&Caller, Failure> {
        require_caller(self.caller())
    }

    pub fn keys(&self) -> &ContextKeys {
        &self.keys
    }
}

/// Require a transport-proved caller before running a caller-aware method.
pub fn require_caller(caller: Option<&Caller>) -> Result<&Caller, Failure> {
    caller.ok_or_else(|| failure("unauthenticated", "this method requires a signed-in caller"))
}

fn missing(key: &str) -> Failure {
    invalid(&format!("missing context key `{key}`"))
}

fn invalid(message: &str) -> Failure {
    failure("invalid-context", message)
}

pub(crate) struct KeyedPath<'a> {
    pub(crate) name: String,
    pub(crate) groups: HashMap<usize, ContextKeys>,
    pub(crate) segments: Vec<&'a str>,
}

/// Split the segments and their key groups. Periods inside brackets belong
/// to the values. Keep the original segments for forwarding to a child.
pub(crate) fn keyed_path(mut rest: &str) -> Result<KeyedPath<'_>, Failure> {
    let mut path = KeyedPath { name: String::new(), groups: HashMap::new(), segments: Vec::new() };
    loop {
        let original = rest;
        let index = path.segments.len();
        let end = rest.find(['.', '[']).unwrap_or(rest.len());
        let segment = &rest[..end];
        if !valid_name(segment) {
            return Err(invalid("invalid name in keyed method path"));
        }
        if index > 0 {
            path.name.push('.');
        }
        path.name.push_str(segment);
        rest = &rest[end..];
        if let Some(keys) = rest.strip_prefix('[') {
            let (keys, after) = keys.split_once(']').ok_or_else(|| invalid("missing `]` in keyed method path"))?;
            let mut values = HashMap::new();
            for key in keys.split(',') {
                let (key, value) = key.split_once('=').ok_or_else(|| invalid("context keys must be written as `name=value`"))?;
                if !valid_name(key) {
                    return Err(invalid("invalid name in context key"));
                }
                if values.insert(key.to_owned(), ContextKeys::decode_value(value)?).is_some() {
                    return Err(invalid(&format!("duplicate context key `{key}`")));
                }
            }
            path.groups.insert(index, ContextKeys(values));
            rest = after;
        }
        path.segments.push(&original[..original.len() - rest.len()]);
        if rest.is_empty() {
            return Ok(path);
        }
        rest = rest.strip_prefix('.').ok_or_else(|| invalid("expected `.` after context keys"))?;
    }
}

pub(crate) fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_values_and_many_keys_stay_on_one_segment() {
        let long = "x.[a,b]=%".repeat(8192);
        let mut pairs = (0..512).map(|i| format!("k{i}={i}")).collect::<Vec<_>>();
        pairs.push(format!("label={}", ContextKeys::encode_value(&long).unwrap()));
        pairs.reverse();
        let address = format!("parent.child[{}].read", pairs.join(","));
        let path = keyed_path(&address).unwrap();
        assert_eq!(path.name, "parent.child.read");
        let keys = &path.groups[&1];
        assert_eq!(keys.text("label").unwrap(), long);
        for i in 0..512 {
            assert_eq!(keys.parse::<usize>(&format!("k{i}")).unwrap(), i);
        }
    }

    #[test]
    fn key_values_escape_only_reserved_bytes_and_decode_once() {
        for (value, wire) in [
            ("a,b=c[d].e", "a%2Cb%3Dc%5Bd%5D.e"),
            ("🪴.é/%2C%00%ff", "🪴.é/%252C%2500%25ff"),
            ("%", "%25"),
        ] {
            assert_eq!(ContextKeys::encode_value(value).unwrap(), wire);
            assert_eq!(ContextKeys::decode_value(wire).unwrap(), value);
        }
        assert_eq!(ContextKeys::decode_value("%5b%2c%5d%3d%25").unwrap(), "[,]=%");
        for old in ["100%", "%41", "%FF", "%00", "%x", "%%", "%é"] {
            assert_eq!(ContextKeys::decode_value(old).unwrap(), old);
        }
        for bad in ["", "x\n", "x\x7f"] {
            assert!(ContextKeys::encode_value(bad).is_err());
            assert!(ContextKeys::decode_value(bad).is_err());
        }
        for raw_delimiter in ["=", "[", "]", ","] {
            assert!(ContextKeys::decode_value(raw_delimiter).is_err());
        }
    }
}
