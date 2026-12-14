import Dynamic
namespace App2
-- Symbolic key delivery. The directory can be entirely public. Each epoch
-- has independent workload keys. Transport credentials name an endpoint.
inductive Term where
  | directory (g epoch : Nat)
  | channel (recipient : Principal) (epoch : Nat)
  | key (q : Scope) (epoch : Nat)
  | box (recipient : Principal) (epoch : Nat) (body : Term)
  | pair (a b : Term)
  deriving DecidableEq

-- Even old secrets may be retained. A wire observer can copy, combine,
-- split, and decrypt using any known channel key. Boxes are opaque otherwise.
inductive Knows (w : Trust) (m : Monitor) : Term → Prop
  | public (g n) : Knows w m (.directory g n)
  | old {n} : n < m.epoch → (k : Scope) → Knows w m (.key k n)
  | own {x} : w.compromised x → Knows w m (.channel x m.epoch)
  | source {q : Scope} : w.compromised (.host q.host) → Knows w m (.key q m.epoch)
  | observe {q c i} : Execute m.policy m.state c q → readable q.op →
      i ∈ actors c → Knows w m (.box i m.epoch (.key q m.epoch))
  | combine {a b} : Knows w m a → Knows w m b → Knows w m (.pair a b)
  | left {a b} : Knows w m (.pair a b) → Knows w m a
  | right {a b} : Knows w m (.pair a b) → Knows w m b
  | wrap {x n a} : Knows w m a → Knows w m (.box x n a)
  | unwrap {x n a} : Knows w m (.channel x n) → Knows w m (.box x n a) → Knows w m a

def Safe (w : Trust) (q : Scope) (epoch : Nat) : Term → Prop
  | .directory _ _ => True
  | .channel x _ => w.compromised x
  | .key k n => k ≠ q ∨ n ≠ epoch
  | .box x _ a => w.compromised x → Safe w q epoch a
  | .pair a b => Safe w q epoch a ∧ Safe w q epoch b

variable {w : Trust} {top : Policy} {m : Monitor} {q : Scope}
def Excluded (w : Trust) (m : Monitor) (q : Scope) : Prop :=
  ∀ c i, i ∈ actors c → w.compromised i → ¬ Execute m.policy m.state c q

theorem invariant {a : Term} (excluded : Excluded w m q) (host : ¬ w.compromised (.host q.host))
    (k : Knows w m a) : Safe w q m.epoch a := by
  induction k with
  | public => trivial
  | old h _ => exact Or.inr (Nat.ne_of_lt h)
  | own bad => exact bad
  | @source r bad =>
    exact Or.inl (fun eq => host (eq ▸ bad))
  | @observe r c i ok _ hx =>
    intro bad
    exact Or.inl (fun eq => excluded c i hx bad (eq ▸ ok))
  | combine _ _ ha hb => exact ⟨ha,hb⟩
  | left _ ih => exact ih.1
  | right _ ih => exact ih.2
  | wrap _ ih => exact fun _ => ih
  | unwrap _ _ key box => exact box key

theorem workloadSecret (hist : History top w m.policy m.state)
    (cut : Closed top w q false) (host : ¬ w.compromised (.host q.host)) :
    ¬ Knows w m (.key q m.epoch) := by
  intro k
  exact (invariant (q := q) (fun _ _ hx bad => dynamicSafety hist hx bad cut) host k).elim (fun h => h rfl) (fun h => h rfl)

-- No assumption that the adversary lacked a root grant in a past epoch.
theorem revokedEpoch {q : Scope} (host : ¬ w.compromised (.host q.host))
    (lost : ∀ i, w.compromised i → m.state.revoked i) :
    ¬ Knows w m (.key q m.epoch) := by
  have denied : Excluded w m q := by
    intro c i hx bad ok
    exact (bounded ok hx).2.2.2.1 (lost i bad)
  intro k
  exact (invariant denied host k).elim (fun h => h rfl) (fun h => h rfl)

-- An authenticated MLS envelope binds the sender, epoch and exact ticket.
-- The signer of a request must be the enrolled browser. A separate trusted
-- runtime authenticates the full caller tuple (including the app).
structure Envelope where
  sender : Principal
  epoch : Nat
  request : Ticket

def deliver (valid : Envelope → Prop) (m : Monitor) (e : Envelope) : Prop :=
  valid e ∧ e.epoch = m.epoch ∧ e.request.epoch = e.epoch ∧
  e.sender = .browser e.request.caller.browser ∧
  Accept (fun r => ∃ f, valid f ∧ f.request = r) m e.request

theorem senderBinding {valid : Envelope → Prop} {e : Envelope}
    (h : deliver valid m e) :
    m.state.leaf e.request.scope.group e.sender ∧ e.request.epoch = m.epoch := by
  obtain ⟨_,_,_,hs,ok⟩ := h
  exact ⟨hs.symm ▸ ok.live.admitted,ok.fresh⟩

-- A current member sharing the raw workload key in a group broadcast
-- invalidates the same confidentiality goal, irrespective of RPC policy.
inductive Broadcast (w : Trust) (m : Monitor) : Term → Prop
  | visible {k} : Knows w m k → Broadcast w m k
  | shared {i q} : w.compromised i → m.state.leaf q.group i →
      Broadcast w m (.key q m.epoch)

theorem groupLeak {i : Principal} (bad : w.compromised i) (leaf : m.state.leaf q.group i) :
    Broadcast w m (.key q m.epoch) := .shared bad leaf
end App2
#print axioms App2.workloadSecret
#print axioms App2.senderBinding

#print axioms App2.revokedEpoch
