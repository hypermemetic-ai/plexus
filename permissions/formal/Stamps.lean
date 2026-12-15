import LiveAccess

/- Policy.stamp takes the largest revision across the exact actor and
   operation pairs in a permit. The dependency list is a flattened version
   of those pairs. No ordering or uniqueness assumption is needed. -/
namespace LiveAccess

def maximum (s : Store) : List Dependency → Nat
  | [] => 0
  | d :: ds => max (s.stamp d) (maximum s ds)

theorem maximumLe (s : Store) (ds : List Dependency) (n : Nat) :
    maximum s ds ≤ n ↔ ∀ d ∈ ds, s.stamp d ≤ n := by
  induction ds with
  | nil => simp [maximum]
  | cons d ds ih => simp [maximum, Nat.max_le, ih]

theorem maximumBounded (s : Store) (ds : List Dependency) :
    maximum s ds ≤ s.clock :=
  (maximumLe _ _ _).2 fun d _ => s.bounded d

theorem unchangedAfterOther (s : Store) (ds : List Dependency)
    (d : Dependency) (b : Bool) (outside : d ∉ ds) :
    maximum (edit s d b) ds = maximum s ds := by
  induction ds with
  | nil => rfl
  | cons k ds ih =>
    simp only [List.mem_cons, not_or] at outside
    rw [maximum, maximum, ih outside.2]
    simp [edit, Ne.symm outside.1]

theorem detectsWithdrawal {s t : Store} {ds : List Dependency} {d : Dependency}
    (inside : d ∈ ds) (later : StableAfter (edit s d false) t) :
    maximum s ds < maximum t ds := by
  have upper := maximumBounded s ds
  have lower := (maximumLe t ds _).1 (Nat.le_refl _) d inside
  have next := later d
  simp [edit] at next
  omega

theorem detectsRapidRestore (s : Store) (ds : List Dependency)
    (d : Dependency) (inside : d ∈ ds) :
    maximum s ds ≠ maximum (edit (edit s d false) d true) ds :=
  Nat.ne_of_lt (detectsWithdrawal inside (monotoneEdit _ _ _))

-- The runtime compares stamps AND checks the current positive rights.
-- This implication requires that the dependency list is complete.
theorem checkedIsActive {s t : Store} {ds : List Dependency} {q : Session}
    (complete : ∀ d, q.uses d → d ∈ ds)
    (opened : maximum s ds ≤ q.opened)
    (same : maximum s ds = maximum t ds)
    (rights : ∀ d ∈ ds, t.allowed d = true) :
    Active q t := by
  rw [same] at opened
  exact fun d used => ⟨rights d (complete d used),
    (maximumLe _ _ _).1 opened d (complete d used)⟩
end LiveAccess
#print axioms LiveAccess.maximumLe
#print axioms LiveAccess.unchangedAfterOther
#print axioms LiveAccess.detectsWithdrawal
#print axioms LiveAccess.detectsRapidRestore
#print axioms LiveAccess.checkedIsActive
