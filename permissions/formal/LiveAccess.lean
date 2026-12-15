import RoutePolicy

/- A session is a set of exact dependencies, including the computer's
   generation, group cap, actor and service grants, route and session.
   Opening captures the latest relevant edit. The clock numbers edits
   strictly after earlier snapshots. A flat revoke also counts as an edit.
   These are assumptions about the authenticated store and runtime. -/
namespace LiveAccess

abbrev Dependency := Nat
structure Session where
  uses : Dependency → Bool
  opened : Nat

structure Store where
  clock : Nat
  stamp : Dependency → Nat
  allowed : Dependency → Bool
  bounded : ∀ d, stamp d ≤ clock

def edit (s : Store) (d : Dependency) (grant : Bool) : Store where
  clock := s.clock + 1
  stamp := fun k => if k = d then s.clock + 1 else s.stamp k
  allowed := fun k => if k = d then grant else s.allowed k
  bounded := by
    intro k
    dsimp only
    split
    · exact Nat.le_refl _
    · exact Nat.le.step (s.bounded k)

def Active (q : Session) (s : Store) : Prop :=
  ∀ d, q.uses d = true → s.allowed d = true ∧ s.stamp d ≤ q.opened

variable {q : Session} {s : Store} {d : Dependency}

theorem unrelated (before : Active q s) (miss : q.uses d = false) (b : Bool) :
    Active q (edit s d b) := by
  intro k hk
  have ne : k ≠ d := by
    intro eq
    rw [eq,miss] at hk
    contradiction
  simpa [edit,ne] using before k hk

theorem revoked (hit : q.uses d = true) : ¬ Active q (edit s d false) := by
  intro ok
  have h := (ok d hit).1
  simp [edit] at h

def StableAfter (s t : Store) := ∀ k, s.stamp k ≤ t.stamp k

theorem monotoneEdit (s : Store) (d : Dependency) (b : Bool) :
    StableAfter s (edit s d b) := by
  intro k
  simp only [edit]
  split
  · exact Nat.le.step (s.bounded k)
  · exact Nat.le_refl _

theorem neverRevives {t : Store} (hit : q.uses d = true)
    (opened : q.opened ≤ s.clock) (later : StableAfter (edit s d false) t) :
    ¬ Active q t := by
  intro ok
  have h := Nat.le_trans (later d) (ok d hit).2
  simp [edit] at h
  omega

theorem rapidRestore (hit : q.uses d = true) (opened : q.opened ≤ s.clock) :
    ¬ Active q (edit (edit s d false) d true) :=
  neverRevives hit opened (monotoneEdit _ _ _)

-- Selecting a host is no grant. Only an exact live admission and a
-- successful check on the private route can yield a delivery.
structure Choice where
  account : Nat
  group : Nat
  host : Nat
  generation : Nat
  deriving DecidableEq

def deliver (saved actual : Choice) (q : Session) (s : Store)
    (r : Migration.Request) (requested : Bool) (b : RoutePolicy.Binding)
    (path : List RoutePolicy.Leg) : Prop :=
  requested ∧ saved = actual ∧ Active q s ∧
    RoutePolicy.allow r true true b .privateWorkload .privateWorkload path

theorem exactDestination {saved actual : Choice} {r : Migration.Request}
    {requested : Bool} {b : RoutePolicy.Binding} {path : List RoutePolicy.Leg}
    (ok : deliver saved actual q s r requested b path) :
    requested ∧ saved = actual ∧ Migration.accept r ∧
      ∃ rest, path = .privateMLS b :: rest ∧ rest.all (· == RoutePolicy.Leg.localCall) :=
  ⟨ok.1,ok.2.1,(RoutePolicy.noEscalation ok.2.2.2).2.2.1,RoutePolicy.preservePrivate ok.2.2.2⟩

theorem oldChatCannotSend {saved actual : Choice} {r : Migration.Request}
    {b : RoutePolicy.Binding} {path : List RoutePolicy.Leg}
    (hit : q.uses d = true) (opened : q.opened ≤ s.clock) :
    ¬ deliver saved actual q (edit (edit s d false) d true) r true b path :=
  fun ok => rapidRestore hit opened ok.2.2.1

end LiveAccess
#print axioms LiveAccess.unrelated
#print axioms LiveAccess.revoked
#print axioms LiveAccess.neverRevives
#print axioms LiveAccess.rapidRestore
#print axioms LiveAccess.exactDestination
#print axioms LiveAccess.oldChatCannotSend
