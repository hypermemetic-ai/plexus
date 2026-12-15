import Migration
import Services

/- A route policy for one destination computer. One verified ingress
   followed by any number of trusted in-process calls. A later network
   departure needs independent admission. Path and binding are supplied
   by trusted runtime code, never by an RPC argument. -/
namespace RoutePolicy

-- One identifier stands for an exact principal, destination, operation,
-- resource, direction and session binding, already authenticated.
abbrev Binding := Nat

inductive Leg where
  | localCall
  | plainNetwork
  | relayTLS
  | mutualTLS (binding : Binding)
  | privateMLS (binding : Binding)
  deriving DecidableEq

inductive Need where
  | localOnly
  | securePeer
  | privateWorkload
  deriving DecidableEq

-- A trusted local call has no encryption requirement. It cannot substitute
-- for the browser's private opening. The initial leg determines the origin.
def ingress (b : Binding) : Need → Leg → Bool
  | .localOnly, .localCall => true
  | .securePeer, .mutualTLS actual => actual == b
  | .securePeer, .privateMLS actual => actual == b
  | .privateWorkload, .privateMLS actual => actual == b
  | _, _ => false

def meets (b : Binding) (need : Need) : List Leg → Bool
  | [] => false
  | first :: rest => ingress b need first && rest.all (· == .localCall)

-- Migration preserves both the old decision and the old route restriction.
def allow (r : Migration.Request) (old exact : Bool) (b : Binding)
    (prior current : Need) (path : List Leg) : Bool :=
  Migration.accept (Migration.migrate r old exact) &&
    meets b prior path && meets b current path

variable {r : Migration.Request} {old exact : Bool} {b : Binding}
  {prior current : Need} {path : List Leg}

theorem noEscalation (ok : allow r old exact b prior current path) :
    old ∧ exact ∧ Migration.accept r ∧ meets b prior path ∧ meets b current path := by
  simp only [allow, Bool.and_eq_true] at ok
  obtain ⟨previous, bound, grants⟩ := Migration.noEscalation r old exact ok.1.1
  exact ⟨previous, bound, grants, ok.1.2, ok.2⟩

theorem privateOrigin (ok : meets b .privateWorkload path) :
    ∃ rest, path = .privateMLS b :: rest ∧ rest.all (· == Leg.localCall) := by
  cases path with
  | nil => contradiction
  | cons x xs =>
    cases x with
    | privateMLS id =>
      simp [meets, ingress] at ok
      exact ⟨xs, by rw [ok.1], by simpa using ok.2⟩
    | _ => contradiction

theorem preservePrivate (ok : allow r old exact b .privateWorkload current path) :
    ∃ rest, path = .privateMLS b :: rest ∧ rest.all (· == Leg.localCall) :=
  privateOrigin (noEscalation ok).2.2.2.1

-- Appending any number of local calls to a recorded nonempty path
-- leaves the route result unchanged, including when ingress was rejected.
theorem localDispatch (x : Leg) (xs extra : List Leg)
    (localOnly : extra.all (· == Leg.localCall)) :
    allow r old exact b prior current (x :: (xs ++ extra)) =
    allow r old exact b prior current (x :: xs) := by
  have same : (xs ++ extra).all (· == Leg.localCall) = xs.all (· == Leg.localCall) := by
    induction xs with
    | nil => exact localOnly
    | cons y ys ih => simp only [List.cons_append, List.all_cons, ih]
  simp only [allow, meets, same]

theorem denyPlainNetwork (xs : List Leg) :
    allow r old exact b prior current (.plainNetwork :: xs) = false := by
  cases prior <;> simp [allow, meets, ingress]

theorem revoked (xs : List Leg) :
    allow {r with active := false} old exact b prior current xs = false := by
  simp [allow, Migration.revoked]

-- A live policy refresh must run the decision again on the original
-- authenticated path. Raising the minimum never upgrades a TLS path to MLS.
theorem tighten (id : Binding) (xs : List Leg) :
    allow r old exact b prior .privateWorkload (.mutualTLS id :: xs) = false := by
  simp [allow, meets, ingress]

theorem freshSession {previous : Binding} (changed : previous ≠ b) (xs : List Leg) :
    allow r old exact b prior .privateWorkload (.privateMLS previous :: xs) = false := by
  simp [allow, meets, ingress, changed]

theorem localOriginCannotOpenChat (xs : List Leg) :
    allow r old exact b prior .privateWorkload (.localCall :: xs) = false := by
  simp [allow, meets, ingress]

open App2 App2.Services

-- One trusted in-process leg for each checked service hop. The origin
-- is the same authenticated binding throughout this one-host segment.
def segment (p : Policy) (s : State) (actors : List Principal)
    (r : Migration.Request) (old exact : Bool) (b : Binding)
    (prior current : Need) (entry : Leg) (hops : List Hop) : Prop :=
  allow r old exact b prior current (entry :: hops.map (fun _ => .localCall)) ∧
  Admitted p s actors hops

-- No local intermediary can rewrite the private ingress or lend the
-- original actor a permission it lacks on the later operation.
theorem privateChain {p : Policy} {s : State} {actors : List Principal}
    {entry : Leg} {hops : List Hop} {x : Principal} {h : Hop}
    (ok : segment p s actors r old exact b .privateWorkload current entry hops)
    (hx : x ∈ actors) (hh : h ∈ hops) :
    entry = .privateMLS b ∧ Migration.accept r ∧ Allowed p s x h.request := by
  obtain ⟨_, eq, _⟩ := preservePrivate ok.1
  exact ⟨(List.cons.inj eq).1, (noEscalation ok.1).2.2.1, retained ok.2 hx hh⟩

theorem serviceLimit {p : Policy} {s : State} {actors : List Principal}
    {entry : Leg} {before after : List Hop} {a h : Hop}
    (ok : segment p s actors r old exact b prior current entry (before ++ a :: after))
    (hh : h ∈ a :: after) :
    p.cap h.request ∧ p.limit (.app a.service) h.request ∧
    p.hostAllows h.request (.app a.service) ∧ ¬ s.revoked (.app a.service) :=
  noAmplification ok.2 hh

def ready : Migration.Request := ⟨7, 7, true, true, true, true, 63⟩
example : allow ready true true 9 .localOnly .localOnly [.localCall, .localCall] := by decide
example : allow ready true true 9 .securePeer .securePeer [.mutualTLS 9] := by decide
example : allow ready true true 9 .privateWorkload .privateWorkload
    [.privateMLS 9, .localCall, .localCall] := by decide
example : allow ready true true 9 .privateWorkload .securePeer
    [.mutualTLS 9, .localCall] = false := by decide
example : allow ready true true 9 .privateWorkload .privateWorkload
    [.relayTLS, .localCall] = false := by decide
example : allow ready true true 9 .privateWorkload .privateWorkload
    [.privateMLS 8, .localCall] = false := by decide
example : allow ready true true 9 .privateWorkload .privateWorkload
    [.privateMLS 9, .localCall, .plainNetwork] = false := by decide
example : allow { ready with mask := 31 } true true 9 .privateWorkload .privateWorkload
    [.privateMLS 9] = false := by decide
end RoutePolicy
#print axioms RoutePolicy.noEscalation
#print axioms RoutePolicy.preservePrivate
#print axioms RoutePolicy.localDispatch
#print axioms RoutePolicy.denyPlainNetwork
#print axioms RoutePolicy.revoked
#print axioms RoutePolicy.tighten
#print axioms RoutePolicy.freshSession
#print axioms RoutePolicy.localOriginCannotOpenChat
#print axioms RoutePolicy.privateChain
#print axioms RoutePolicy.serviceLimit

namespace RoutePolicy

-- The runtime validates the authenticated peer and group independently
-- from the private workload's host and purpose. An unrelated purpose can
-- satisfy a general secure-peer rule but never the exact private rule.
def sample (i : Nat) : Leg :=
  match i with
  | 0 => .localCall
  | 1 => .plainNetwork
  | 2 => .relayTLS -- no private authority for a shared directory
  | 3 => .mutualTLS 0
  | 4 => .mutualTLS 1
  | 5 | 6 | 7 => .privateMLS 0
  | 8 | 9 => .privateMLS 2
  | _ => .privateMLS 1

def accepts (need : Need) (i : Nat) : Bool :=
  let leg := sample i
  ingress 1 need leg || (need == .securePeer && leg == .privateMLS 2)

def onward (egress : Option Need) (out : Nat) : Bool :=
  match egress, out with
  | none, 0 => true
  | some .securePeer, k+1 => accepts .securePeer k
  | some .privateWorkload, k+1 => accepts .privateWorkload k
  | _, _ => false

def check (need : Need) (entry : Nat) (next : Option Need) (out : Nat) : Bool :=
  accepts need entry && onward next out

theorem remoteNeedsGrant (need : Need) (entry out : Nat) :
    check need entry none (out+1) = false := by simp [check,onward]
theorem noLocalEgress (need : Need) (entry out : Nat) :
    check need entry (some .localOnly) out = false := by
  cases out <;> simp [check,onward]
theorem noPrivateDowngrade {entry out : Nat}
    (ok : check .privateWorkload entry (some .privateWorkload) (out + 1)) :
    sample entry = .privateMLS 1 ∧ sample out = .privateMLS 1 := by
  have aux : ∀ n, accepts .privateWorkload n = true → sample n = .privateMLS 1 := by
    intro n h
    cases e : sample n <;> simp [accepts, e, ingress] at h ⊢
    exact h
  simp only [check,onward,Bool.and_eq_true] at ok
  exact ⟨aux _ ok.1,aux _ ok.2⟩

def requirements : List Need := [.localOnly, .securePeer, .privateWorkload]
def wireMatrix (need : Need) : List Char :=
  (List.range 11).bind fun entry =>
    (none :: requirements.map some).bind fun next =>
      (List.range 12).map fun out => if check need entry next out then '1' else '0'

set_option maxRecDepth 12000
set_option maxHeartbeats 6000000
theorem matchesRust : wireMatrix .localOnly = routeDecisions0.data ∧
    wireMatrix .securePeer = routeDecisions1.data ∧
    wireMatrix .privateWorkload = routeDecisions2.data := by
  exact ⟨by decide,by decide,by decide⟩
end RoutePolicy
#print axioms RoutePolicy.remoteNeedsGrant
#print axioms RoutePolicy.noLocalEgress
#print axioms RoutePolicy.noPrivateDowngrade
#print axioms RoutePolicy.matchesRust
