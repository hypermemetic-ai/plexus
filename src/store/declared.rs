//! The stores an activation declares, by the place they are claimed at:
//! what `<at>._stores` answers, so whoever holds a version learns what
//! shape of database it needs before any of its methods runs, and nothing
//! is opened to say it.

#[cfg(not(target_arch = "wasm32"))]
use super::Migration;

/// A store an activation declares: the place of the activation whose
/// field it is, its name, the number of migrations it knows and whether
/// each is additive. A store opened with a schema knows none.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Declared {
    pub place: String,
    pub name: String,
    pub count: u32,
    pub additive: Vec<bool>,
}

#[cfg(not(target_arch = "wasm32"))]
static DECLARED: std::sync::Mutex<Vec<Declared>> = std::sync::Mutex::new(Vec::new());

/// Said by [`Store::claim`](super::Store::claim): one entry a place and
/// name, the last claim's winning. A keyed child is made at each opening,
/// at a place of its keys' own (`_key.…`), so it is not said: the list
/// would grow with every key asked for.
#[cfg(not(target_arch = "wasm32"))]
pub(super) fn claimed(place: &str, name: &str, migrations: Option<&[Migration]>) {
    if place.starts_with("_key.") {
        return;
    }
    let migrations = migrations.unwrap_or_default();
    let declared = Declared {
        place: place.to_owned(),
        name: name.to_owned(),
        count: migrations.len() as u32,
        additive: migrations.iter().map(Migration::is_additive).collect(),
    };
    let mut all = DECLARED.lock().unwrap_or_else(|e| e.into_inner());
    match all.iter_mut().find(|d| d.place == place && d.name == name) {
        Some(was) => *was = declared,
        None => all.push(declared),
    }
}

/// Every store claimed at `at` or below it, in the order they were claimed.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn declared_under(at: &str) -> Vec<Declared> {
    let all = DECLARED.lock().unwrap_or_else(|e| e.into_inner());
    all.iter().filter(|d| d.place.strip_prefix(at).is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))).cloned().collect()
}
