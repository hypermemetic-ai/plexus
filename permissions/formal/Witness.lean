import Desktop
import Effects
import Protocol
namespace App2
theorem reflBelow (p : Policy) : Below p p :=
  ⟨fun _ _ _ => id,fun _ _ => id,fun _ => id,fun _ _ => id,fun _ _ => id,fun _ _ _ _ => id⟩
theorem liftHistory {p : Policy} {w : Trust} {s : State} (tr : Trace p w empty s) :
    History p w p s := by
  induction tr with
  | start => exact .start (reflBelow _)
  | next _ e ih => exact ih.event e

namespace Demo
def snapshot : Monitor := ⟨policy,ready,7,0,10⟩
def req : Ticket := ⟨client,chat,7,0,9,15,42⟩
def authentic (r : Ticket) := r = req
def locked : Policy := {policy with cap := fun q => q ≠ chat}

theorem valid : Accept authentic snapshot req :=
  ⟨rfl,rfl,rfl,by decide,by decide,allowed⟩
theorem narrower : Below locked policy :=
  ⟨fun _ _ _ => id,fun _ _ => id,fun _ _ => trivial,
   fun _ _ => id,fun _ _ => id,fun _ _ _ _ => id⟩
def changed := rotate (consume snapshot) locked ready
theorem transition : Run policy world authentic snapshot changed :=
  .edit (.commit .start valid) narrower
theorem deniedEvenAfterRefresh : ¬ Execute changed.policy changed.state client chat := by
  intro ok
  exact (bounded (x := .browser 2) ok (by simp [actors,client])).1 rfl

-- A grant-local check cannot certify global authorization in isolation.
-- The two layers are intentionally different. No claim of a reachable
-- implementation bypass follows from a missing premise.
def desk : Desktop.Input := ⟨true,.view,some false,true,true,false,some 11⟩
theorem gap : Desktop.gate desk 10 = true ∧ ¬ Execute policy ready client video :=
  ⟨by decide,denied⟩

def guarded (m : Monitor) (c : Caller) (q : Scope) (d : Desktop.Input) :=
  Execute m.policy m.state c q ∧ Desktop.gate d m.now = true ∧
  ((d.mode = .view ∧ q.op = .view) ∨ (d.mode = .control ∧ q.op = .control))

theorem combined {m : Monitor} {c : Caller} {q : Scope} {d : Desktop.Input}
    (ok : guarded m c q d) : Execute m.policy m.state c q ∧ Desktop.Spec d m.now :=
  ⟨ok.1,(Desktop.gateIff d m.now).mp ok.2.1⟩
end Demo
end App2
#print axioms App2.Demo.transition
#print axioms App2.Demo.deniedEvenAfterRefresh
#print axioms App2.Demo.gap

namespace App2.Demo
def afterRemoval : Monitor :=
  rotate snapshot policy {ready with revoked := fun i => i = .browser 2 ∨ ready.revoked i}
theorem removeBrowser : Run policy world authentic snapshot afterRemoval :=
  .change .start (.revoke ready (.browser 2))

theorem pastAndFuture :
    Knows world snapshot (.key chat 7) ∧ Knows world afterRemoval (.key chat 7) ∧
    ¬ Knows world afterRemoval (.key chat 8) := by
  have before : Knows world snapshot (.box (.browser 2) 7 (.key chat 7)) :=
    .observe (c := client) allowed (.inl rfl) (by simp [actors,client])
  exact ⟨.unwrap (.own rfl) before,.old (by decide) chat,
    revokedEpoch (m := afterRemoval) (q := chat) (by simp [world,chat])
      (fun _ bad => Or.inl bad)⟩
end App2.Demo
#print axioms App2.Demo.pastAndFuture
