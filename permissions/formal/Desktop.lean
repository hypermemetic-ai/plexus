import Observed
namespace Desktop
inductive Mode where | invalid | view | control
  deriving DecidableEq
structure Input where
  context : Bool
  mode : Mode
  writable : Option Bool
  present : Bool
  same : Bool
  grantControl : Bool
  expiry : Option Nat

-- Operational reading of the extracted Rust checks, with an abstract clock.
def gate (i : Input) (now : Nat) : Bool :=
  if !i.context then false else
  match i.mode, i.writable with
  | .invalid, _ | _, none => false
  | m, some w =>
    let ctl := m == .control
    if ctl && !w then false else
    i.present && i.same && (!ctl || i.grantControl) &&
      (match i.expiry with | none => true | some endTime => decide (now < endTime))

def Spec (i : Input) (now : Nat) : Prop :=
  i.context = true ∧ i.present = true ∧ i.same = true ∧ i.writable ≠ none ∧
  (i.mode = .view ∨ (i.mode = .control ∧ i.writable = some true ∧ i.grantControl = true)) ∧
  ∀ t, i.expiry = some t → now < t

theorem gateIff (i : Input) (now : Nat) : gate i now = true ↔ Spec i now := by
  obtain ⟨c,m,w,p,s,g,e⟩ := i
  cases m <;> cases w <;> cases e <;>
    simp [gate,Spec, Bool.or_eq_true, Bool.and_eq_true] <;>
    simp [and_assoc, and_comm, and_left_comm]

def inputs : List Input :=
  ([false,true]).bind fun c =>
  ([Mode.invalid,.view,.control]).bind fun m =>
  ([none,some false,some true]).bind fun w =>
  ([false,true]).bind fun p =>
  ([false,true]).bind fun s =>
  ([false,true]).bind fun g =>
  ([none,some 9,some 10,some 11]).bind fun e =>
  [⟨c,m,w,p,s,g,e⟩]

set_option maxRecDepth 12000
set_option maxHeartbeats 4000000
theorem count : inputs.length = 576 := by decide
theorem rustMatches :
    (inputs.map fun i => if gate i 10 then '1' else '0') = observed.data := by decide
end Desktop
#print axioms Desktop.gateIff
#print axioms Desktop.rustMatches
