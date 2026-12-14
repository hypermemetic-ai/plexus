use crate::failure::failure;
use crate::{Caller, Failure, Passed, Place, Raw, RawInput};

/// Any activation at all: what a parent holds when it does not know, when it
/// is compiled, what it will be given (`Box<dyn Activation>`), or knows only
/// the interface of (`Box<dyn Glazes>`, `trait Glazes: Activation`). Every
/// call under the place it is held at is passed to it by name, with JSON,
/// paced as its caller paces it. A [`Remote`](crate::Remote) is one: an activation across
/// a channel, in another process or on another machine.
pub trait Activation: Send + Sync + 'static {
    /// Pass a call on: `method` is named below where it is held (`recipes`,
    /// `_ir`, `shelf.get`).
    fn pass(&self, method: &str, params: Option<Raw>) -> Passed;

    /// Pass a call with a key group on the mounted activation's segment.
    /// `keys` is the parsed wire group's original spelling, including the
    /// brackets. The child decides whether those keys open its context.
    fn pass_keyed(&self, _keys: &str, _method: &str, _params: Option<Raw>) -> Result<Passed, Failure> {
        Err(failure("invalid-context", "the mounted activation does not accept context keys at its place"))
    }

    /// Pass a call carrying an input stream. The mounted activation must
    /// forward input credit and cancellation to be able to accept it.
    fn pass_with_input(&self, _keys: Option<&str>, _method: &str, _params: Option<Raw>, _input: RawInput) -> Result<Passed, Failure> {
        Err(failure("invalid-params", "the mounted activation cannot forward input"))
    }

    /// Dispatch a mounted call with its opening caller and optional input.
    /// Existing mounts retain their service-identity behavior.
    fn pass_call(&self, keys: Option<&str>, method: &str, params: Option<Raw>, _caller: Option<&Caller>, input: Option<RawInput>) -> Result<Passed, Failure> {
        match (input, keys) {
            (Some(input), keys) => self.pass_with_input(keys, method, params, input),
            (None, Some(keys)) => self.pass_keyed(keys, method, params),
            (None, None) => Ok(self.pass(method, params)),
        }
    }

    /// Per-caller discovery for a mount that implements selective routing.
    /// Existing mounts keep their shared interface.
    fn tree_for(&self, at: &str, _caller: Option<&Caller>) -> futures::future::BoxFuture<'static, Result<Vec<Place>, Failure>> {
        self.tree(at)
    }

    /// Every place it serves, with its hash, named under `at`, where it is
    /// held: what `_tree` lists for it.
    fn tree(&self, at: &str) -> futures::future::BoxFuture<'static, Result<Vec<Place>, Failure>>;
}
