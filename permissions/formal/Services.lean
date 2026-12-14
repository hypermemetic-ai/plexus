import Authority

namespace App2.Services
-- A trusted local dispatcher appends its service identity at every opening.
-- The proof is for one live snapshot within an authenticated process.
structure Hop where
  service : Nat
  request : Scope

variable {p : Policy} {s : State} {actors : List Principal} {path : List Hop}

def Allowed (p : Policy) (s : State) (x : Principal) (q : Scope) : Prop :=
  p.hostAllows q x ∧ ∃ b, Right p s x q b

def Admitted (p : Policy) (s : State) (actors : List Principal) : List Hop → Prop
  | [] => True
  | h :: rest =>
    (∀ x ∈ Principal.app h.service :: actors, Allowed p s x h.request) ∧
    Admitted p s (.app h.service :: actors) rest

-- At any depth the original principals still constrain the operation.
theorem retained (ok : Admitted p s actors path) {x : Principal} (hx : x ∈ actors)
    {h : Hop} (hh : h ∈ path) : Allowed p s x h.request := by
  induction path generalizing actors with
  | nil => cases hh
  | cons a rest ih =>
    have mem := List.mem_cons_of_mem (Principal.app a.service) hx
    cases hh with
    | head => exact ok.1 x mem
    | tail _ later => exact ih ok.2 mem later

-- Every intermediary constrains its own hop and all later hops,
-- even if a later service holds more authority.
theorem noAmplification {before after : List Hop} {a h : Hop}
    (ok : Admitted p s actors (before ++ a :: after)) (hh : h ∈ a :: after) :
    p.cap h.request ∧ p.limit (.app a.service) h.request ∧
    p.hostAllows h.request (.app a.service) ∧ ¬ s.revoked (.app a.service) := by
  induction before generalizing actors with
  | cons _ _ ih => exact ih ok.2
  | nil =>
    have auth : Allowed p s (.app a.service) h.request := by
      cases hh with
      | head => exact ok.1 _ (List.Mem.head _)
      | tail _ later => exact retained ok.2 (List.Mem.head _) later
    obtain ⟨host, _, right⟩ := auth
    have e := eligible right
    exact ⟨e.cap, e.inside, host, e.live⟩
end App2.Services
