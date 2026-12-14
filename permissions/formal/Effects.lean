import Dynamic
namespace App2
-- Requests to tools may traverse arbitrarily many agents. A process
-- inherits its initiator and a sequence of independently checked agents.
structure Job where
  origin : Caller
  delegates : List Nat

def AgentOK (m : Monitor) (q : Scope) (i : Nat) : Prop :=
  m.policy.hostAllows q (.agent i) ∧ ∃ b, Right m.policy m.state (.agent i) q b

inductive Tree (root : Caller) : Job → Prop
  | start : Tree root ⟨root,[]⟩
  | spawn {j} (i : Nat) : Tree root j → Tree root ⟨j.origin,i :: j.delegates⟩

-- Even arbitrary child code may ask for effects. Only a current mediated
-- operation commits. Old job handles remain usable only under live rights.
inductive Done (root : Caller) (m : Monitor) (q : Scope) : Job → Prop
  | perform {j} : Tree root j → Execute m.policy m.state j.origin q →
      (∀ i ∈ j.delegates, AgentOK m q i) → Done root m q j

variable {root : Caller} {j : Job} {m : Monitor} {q : Scope}
theorem retainsOrigin (t : Tree root j) : j.origin = root := by
  induction t with
  | start => rfl
  | spawn _ _ ih => exact ih

theorem confinement (ok : Done root m q j) :
    Execute m.policy m.state root q ∧ ∀ i ∈ j.delegates, AgentOK m q i := by
  cases ok with
  | perform tree grant checks =>
    rw [retainsOrigin tree] at grant
    exact ⟨grant,checks⟩

theorem noDeputy {top : Policy} {w : Trust} {x : Principal}
    (hist : History top w m.policy m.state) (hx : x ∈ actors root)
    (bad : w.compromised x) (cut : Closed top w q false) : ¬ Done root m q j :=
  fun ok => dynamicSafety hist hx bad cut (confinement ok).1

theorem vetoChild {i : Nat} (hi : i ∈ j.delegates)
    (denied : ¬ AgentOK m q i) : ¬ Done root m q j :=
  fun ok => denied ((confinement ok).2 i hi)

-- Compute indirect effects as transitive reachability, including cycles.
-- A static sandbox profile must be closed under its actual capability graph.
abbrev Edge := Scope → Scope → Prop
inductive Path (e : Edge) (start : Scope) : Scope → Prop
  | here : Path e start start
  | hop {a b} : Path e start a → e a b → Path e start b

theorem sandbox {e : Edge} {allow : Scope → Prop} {a : Scope}
    (closed : ∀ u v, allow u → e u v → allow v)
    (initial : allow a) (reach : Path e a q) : allow q := by
  induction reach with
  | here => exact initial
  | hop _ edge ih => exact closed _ _ ih edge

-- Countermodel: a client can send chat, an unsandboxed tool can issue
-- local control calls, and control bypasses the original client's policy.
def send : Scope := ⟨1,5,.sendChat⟩
def control : Scope := ⟨1,5,.control⟩
def ambient : Edge := fun a b => a = send ∧ b = control
theorem ambientLeak : Path ambient send control ∧
    ¬ (∀ u v, u = send → ambient u v → v = send) := by
  refine ⟨.hop .here ⟨rfl,rfl⟩,?_⟩
  intro h
  have bad := h send control rfl ⟨rfl,rfl⟩
  contradiction
end App2
#print axioms App2.noDeputy
#print axioms App2.sandbox
#print axioms App2.ambientLeak
