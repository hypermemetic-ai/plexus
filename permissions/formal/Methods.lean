import NativeObserved

namespace Methods

inductive Workload where
  | paired | terminal | desktop
  deriving DecidableEq

inductive Required where
  | describe | read | write | view | control | deny
  deriving DecidableEq

-- Order matches method_matrix.rs. An unexpected upload, a missing input
-- stream and an unknown operation must all be denied.
open Required
def calls : List Required := [
  describe,
  .read, .read, .read, .read, .read, .read,
  write, write, write, write, write, write, write, write,
  view, view, view, view, view, view, view, view,
  view, view, view, view, view, view, view, view,
  view, view, view, view, view, view, view, view,
  .control, .control, .control, .control, .control, .control, .control, .control,
  .control, .control,
  deny, deny, deny, deny, deny, deny, deny, deny,
  deny, deny, deny, deny, deny, deny, deny, deny,
  deny
]

def dispatch (work : Workload) (mask : Nat) (call : Required) : Bool :=
  let terminal := work != .desktop && mask.testBit 1
  let desktop := work != .terminal && mask.testBit 3
  match call with
  | .describe => terminal || desktop
  | .read => terminal
  | .write => terminal && mask.testBit 2
  | .view => desktop
  | .control => desktop && mask.testBit 4
  | .deny => false

theorem writeBound (w : Workload) (m : Nat) (ok : dispatch w m .write) :
    w ≠ .desktop ∧ m.testBit 1 ∧ m.testBit 2 := by
  simpa [dispatch, and_assoc] using ok

theorem controlBound (w : Workload) (m : Nat) (ok : dispatch w m .control) :
    w ≠ .terminal ∧ m.testBit 3 ∧ m.testBit 4 := by
  simpa [dispatch, and_assoc] using ok

def matrix (w : Workload) (base : Nat) : List Char :=
  (List.range 8).bind fun n => calls.map fun c => if dispatch w (base+n) c then '1' else '0'

set_option maxRecDepth 12000
set_option maxHeartbeats 10000000
theorem matchesRust :
    matrix .paired 0 = methodDecisions0.data ∧
    matrix .paired 8 = methodDecisions1.data ∧
    matrix .paired 16 = methodDecisions2.data ∧
    matrix .paired 24 = methodDecisions3.data ∧
    matrix .terminal 0 = methodDecisions4.data ∧
    matrix .terminal 8 = methodDecisions5.data ∧
    matrix .terminal 16 = methodDecisions6.data ∧
    matrix .terminal 24 = methodDecisions7.data ∧
    matrix .desktop 0 = methodDecisions8.data ∧
    matrix .desktop 8 = methodDecisions9.data ∧
    matrix .desktop 16 = methodDecisions10.data ∧
    matrix .desktop 24 = methodDecisions11.data := by
  exact ⟨by decide, by decide, by decide, by decide, by decide, by decide, by decide, by decide, by decide, by decide, by decide, by decide⟩
end Methods
#print axioms Methods.writeBound
#print axioms Methods.controlBound
#print axioms Methods.matchesRust
