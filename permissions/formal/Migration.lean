import NativeObserved
namespace Migration

-- Evaluate a single operation at a single instant. The authenticated
-- admission binds host, browser, group and generation. A paired leaf has
-- a hostLimit ceiling even after import. Neither path can override a tombstone.
structure Request where
  currentGeneration : Nat
  generation : Nat
  signatureValid : Bool
  active : Bool
  approved : Bool
  hostLimit : Bool
  mask : Nat

def granted (m : Nat) : Bool :=
  m.testBit 0 && m.testBit 1 && m.testBit 2 &&
    m.testBit 3 && m.testBit 4 && m.testBit 5

def accept (r : Request) : Bool :=
  r.generation == r.currentGeneration && r.signatureValid && r.active &&
    r.approved && r.hostLimit && granted r.mask

def migrate (r : Request) (oldAllowed exactBinding : Bool) : Request :=
  {r with hostLimit := r.hostLimit && oldAllowed, approved := r.approved && exactBinding}

theorem noEscalation (r : Request) (old exactBinding : Bool)
    (h : accept (migrate r old exactBinding)) :
    old ∧ exactBinding ∧ accept r := by
  simp only [accept, migrate, Bool.and_eq_true] at h ⊢
  exact ⟨h.1.2.2, h.1.1.2.2, ⟨⟨h.1.1.1,h.1.1.2.1⟩,h.1.2.1⟩,h.2⟩

theorem preserve (r : Request) : accept (migrate r true true) = accept r := by
  simp [accept, migrate]

theorem revoked (r : Request) (old exactBinding : Bool) :
    accept (migrate {r with active := false} old exactBinding) = false := by
  simp [accept, migrate]

theorem stale (r : Request) (h : r.generation ≠ r.currentGeneration) :
    accept r = false := by
  simp [accept, h]

theorem allBounds (r : Request) (h : accept r) :
    r.signatureValid ∧ r.hostLimit ∧ r.approved ∧ r.active ∧
    r.mask.testBit 0 ∧ r.mask.testBit 1 ∧ r.mask.testBit 2 ∧
    r.mask.testBit 3 ∧ r.mask.testBit 4 ∧ r.mask.testBit 5 := by
  simp only [accept, granted, Bool.and_eq_true] at h
  obtain ⟨⟨⟨⟨⟨_,s⟩,a⟩,p⟩,l⟩,⟨⟨⟨⟨⟨c,x⟩,u⟩,b⟩,app⟩,svc⟩⟩ := h
  exact ⟨s,l,p,a,c,x,u,b,app,svc⟩

set_option maxRecDepth 12000
set_option maxHeartbeats 6000000
theorem matchesRust :
    ((List.range 320).map fun i => if granted (i % 64) then '1' else '0') =
      computerDecisions.data := by decide
end Migration
#print axioms Migration.noEscalation
#print axioms Migration.matchesRust
