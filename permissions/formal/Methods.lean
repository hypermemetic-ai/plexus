import NativeObserved

namespace Methods

inductive Workload where
  | paired | terminal | desktop
  deriving DecidableEq

inductive Required where
  | describe | read | write | history | historyWrite | view | control | deny
  deriving DecidableEq

-- Order matches method_matrix.rs. An unexpected upload, a missing input
-- stream and an unknown operation must all be denied.
open Required
def calls : List Required := [
  describe,
  deny, deny, deny, deny, deny, -- no provisioning roster
  .read, .read, .read, .read, .read, .read, .read,
  .history, .history, .history, .history, .history, -- reads and delivery lookup
  .historyWrite, .historyWrite, .historyWrite, .historyWrite, -- adopt, assign, submit, replicate
  write, write, write, write, write, write, write, write, write,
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
  | .history => terminal && (mask.testBit 2 || mask.testBit 5) && mask.testBit 6
  | .historyWrite => terminal && mask.testBit 2 && mask.testBit 6
  | .view => desktop
  | .control => desktop && mask.testBit 4
  | .deny => false

theorem writeBound (w : Workload) (m : Nat) (ok : dispatch w m .write) :
    w ≠ .desktop ∧ m.testBit 1 ∧ m.testBit 2 := by
  simpa [dispatch, and_assoc] using ok

theorem historyBound (w : Workload) (m : Nat) (ok : dispatch w m .history) :
    w ≠ .desktop ∧ m.testBit 1 ∧ (m.testBit 2 ∨ m.testBit 5) ∧ m.testBit 6 := by
  simpa [dispatch, and_assoc] using ok

theorem historyWriteBound (w : Workload) (m : Nat) (ok : dispatch w m .historyWrite) :
    w ≠ .desktop ∧ m.testBit 1 ∧ m.testBit 2 ∧ m.testBit 6 := by
  simpa [dispatch, and_assoc] using ok

theorem controlBound (w : Workload) (m : Nat) (ok : dispatch w m .control) :
    w ≠ .terminal ∧ m.testBit 3 ∧ m.testBit 4 := by
  simpa [dispatch, and_assoc] using ok

def matrix (w : Workload) (base : Nat) : List Char :=
  (List.range 8).bind fun n => calls.map fun c => if dispatch w (base+n) c then '1' else '0'

set_option maxRecDepth 12000
set_option maxHeartbeats 30000000
theorem matchesRust :
    matrix .paired 0 = methodDecisions0.data ∧
    matrix .paired 8 = methodDecisions1.data ∧
    matrix .paired 16 = methodDecisions2.data ∧
    matrix .paired 24 = methodDecisions3.data ∧
    matrix .paired 32 = methodDecisions4.data ∧
    matrix .paired 40 = methodDecisions5.data ∧
    matrix .paired 48 = methodDecisions6.data ∧
    matrix .paired 56 = methodDecisions7.data ∧
    matrix .paired 64 = methodDecisions8.data ∧
    matrix .paired 72 = methodDecisions9.data ∧
    matrix .paired 80 = methodDecisions10.data ∧
    matrix .paired 88 = methodDecisions11.data ∧
    matrix .paired 96 = methodDecisions12.data ∧
    matrix .paired 104 = methodDecisions13.data ∧
    matrix .paired 112 = methodDecisions14.data ∧
    matrix .paired 120 = methodDecisions15.data ∧
    matrix .terminal 0 = methodDecisions16.data ∧
    matrix .terminal 8 = methodDecisions17.data ∧
    matrix .terminal 16 = methodDecisions18.data ∧
    matrix .terminal 24 = methodDecisions19.data ∧
    matrix .terminal 32 = methodDecisions20.data ∧
    matrix .terminal 40 = methodDecisions21.data ∧
    matrix .terminal 48 = methodDecisions22.data ∧
    matrix .terminal 56 = methodDecisions23.data ∧
    matrix .terminal 64 = methodDecisions24.data ∧
    matrix .terminal 72 = methodDecisions25.data ∧
    matrix .terminal 80 = methodDecisions26.data ∧
    matrix .terminal 88 = methodDecisions27.data ∧
    matrix .terminal 96 = methodDecisions28.data ∧
    matrix .terminal 104 = methodDecisions29.data ∧
    matrix .terminal 112 = methodDecisions30.data ∧
    matrix .terminal 120 = methodDecisions31.data ∧
    matrix .desktop 0 = methodDecisions32.data ∧
    matrix .desktop 8 = methodDecisions33.data ∧
    matrix .desktop 16 = methodDecisions34.data ∧
    matrix .desktop 24 = methodDecisions35.data ∧
    matrix .desktop 32 = methodDecisions36.data ∧
    matrix .desktop 40 = methodDecisions37.data ∧
    matrix .desktop 48 = methodDecisions38.data ∧
    matrix .desktop 56 = methodDecisions39.data ∧
    matrix .desktop 64 = methodDecisions40.data ∧
    matrix .desktop 72 = methodDecisions41.data ∧
    matrix .desktop 80 = methodDecisions42.data ∧
    matrix .desktop 88 = methodDecisions43.data ∧
    matrix .desktop 96 = methodDecisions44.data ∧
    matrix .desktop 104 = methodDecisions45.data ∧
    matrix .desktop 112 = methodDecisions46.data ∧
    matrix .desktop 120 = methodDecisions47.data := by
  exact ⟨by decide, by decide, by decide, by decide, by decide, by decide,
    by decide, by decide, by decide, by decide, by decide, by decide,
    by decide, by decide, by decide, by decide, by decide, by decide,
    by decide, by decide, by decide, by decide, by decide, by decide,
    by decide, by decide, by decide, by decide, by decide, by decide,
    by decide, by decide, by decide, by decide, by decide, by decide,
    by decide, by decide, by decide, by decide, by decide, by decide,
    by decide, by decide, by decide, by decide, by decide, by decide⟩
end Methods
#print axioms Methods.writeBound
#print axioms Methods.historyBound
#print axioms Methods.historyWriteBound
#print axioms Methods.controlBound
#print axioms Methods.matchesRust
