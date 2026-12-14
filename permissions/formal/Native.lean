import NativeObserved
namespace Native
-- Independent expectations for a one-hop agent opening. Test every subset of
-- the four actor approvals, group cap, issuer rights, revision and signature.
def permits (m : Nat) : Bool :=
  let has := fun bit => m.testBit bit
  let actors := has 1 && has 2 && has 3 && has 4
  let delegated := has 5 && has 6 && has 7 && has 8
  has 0 && actors && delegated

theorem everyActor (m : Nat) (ok : permits m) :
    m.testBit 1 ∧ m.testBit 2 ∧ m.testBit 3 ∧ m.testBit 4 := by
  simp only [permits, Bool.and_eq_true] at ok
  exact ⟨ok.1.2.1.1.1,ok.1.2.1.1.2,ok.1.2.1.2,ok.1.2.2⟩

set_option maxRecDepth 12000
set_option maxHeartbeats 6000000
theorem nativeMatches :
    ((List.range 512).map fun m => if permits m then '1' else '0') = decisions.data := by decide
end Native
#print axioms Native.nativeMatches
