/- Lean 4.8.0. A standalone authorization calculus for App2.
   Identifiers denote authenticated, distinct keys. A snapshot of root policy
   is fixed for a trace. Network input can include unusable grants and cycles.
   Typecheck with lean Authority.lean. -/
namespace App2
inductive Principal where
  | user (id : Nat) | browser (id : Nat) | app (id : Nat)
  | agent (id : Nat) | host (id : Nat)
  deriving DecidableEq, Repr

inductive Op where
  | register | connect | readChat | sendChat | view | control
  deriving DecidableEq, Repr

structure Scope where
  group : Nat
  host : Nat
  op : Op
  deriving DecidableEq, Repr

structure Grant where
  issuer : Principal
  recipient : Principal
  scope : Scope
  mayPass : Bool
  deriving DecidableEq

-- Limit is independently set for each key. Root grants specify whether
-- further delegation is allowed. Host policy can narrow each request.
structure Policy where
  root : Principal → Scope → Bool → Prop
  limit : Principal → Scope → Prop
  cap : Scope → Prop
  hostAllows : Scope → Principal → Prop
  admin : Nat → Principal → Prop
  binding : Nat → Nat → Nat → Option Nat → Prop

structure State where
  member : Nat → Principal → Prop
  route : Nat → Nat → Prop
  edges : Grant → Prop
  revoked : Principal → Prop
  blocked : Scope → Prop
  leaf : Nat → Principal → Prop

def empty : State := ⟨fun _ _ => False, fun _ _ => False, fun _ => False,
  fun _ => False, fun _ => False, fun _ _ => False⟩

structure Eligible (p : Policy) (s : State) (x : Principal) (q : Scope) : Prop where
  joined : s.member q.group x
  live : ¬ s.revoked x
  inside : p.limit x q
  cap : p.cap q
  openScope : ¬ s.blocked q

-- Least fixed point. The host validates a finite chain in the CURRENT
-- snapshot. Each edge binds every field of q, including the group.
inductive Right (p : Policy) (s : State) : Principal → Scope → Bool → Prop
  | seed {x q b} : Eligible p s x q → p.root x q b → Right p s x q b
  | pass {x y q b} : Right p s x q true → s.edges ⟨x,y,q,b⟩ →
      Eligible p s y q → Right p s y q b

variable {p : Policy} {s t : State} {x y : Principal} {q : Scope} {b : Bool}

theorem eligible (r : Right p s x q b) : Eligible p s x q := by
  cases r with
  | seed h _ => exact h
  | pass _ _ h => exact h

-- Independent of the credential validator. This graph over-approximates
-- possible authority by ignoring current membership and revocations.
inductive Origin (p : Policy) (q : Scope) : Principal → Bool → Prop
  | root {x b} : p.root x q b → p.limit x q → Origin p q x b
  | transfer {x y b} : Origin p q x true → p.limit y q → Origin p q y b

theorem provenance (r : Right p s x q b) : Origin p q x b := by
  induction r with
  | seed e grant => exact .root grant e.inside
  | pass _ _ e ih => exact .transfer ih e.inside

-- A host request binds the exact acting identities. The principal list is
-- assembled by the trusted runtime, never supplied as a free list by a client.
structure Caller where
  user : Nat
  browser : Nat
  app : Nat
  agent : Option Nat

def actors (c : Caller) : List Principal :=
  [.user c.user, .browser c.browser, .app c.app] ++
  (match c.agent with | none => [] | some a => [.agent a])

structure Execute (p : Policy) (s : State) (c : Caller) (q : Scope) : Prop where
  bound : p.binding c.user c.browser c.app c.agent
  routed : s.route q.group q.host
  hostLive : ¬ s.revoked (.host q.host)
  admitted : s.leaf q.group (.browser c.browser)
  permitted : ∀ x ∈ actors c, p.hostAllows q x ∧ ∃ b, Right p s x q b

-- Even a malformed arbitrary state cannot bypass an individual ceiling.
theorem bounded {c : Caller} (ok : Execute p s c q) (hx : x ∈ actors c) :
    p.cap q ∧ p.limit x q ∧ p.hostAllows q x ∧ ¬ s.revoked x ∧ ¬ s.blocked q := by
  obtain ⟨host, _, r⟩ := ok.permitted x hx
  have e := eligible r
  exact ⟨e.cap, e.inside, host, e.live, e.openScope⟩

-- The attacker's coalition is any set of keys. Only a trusted signature
-- from outside that set can enter the log as an external grant.
abbrev Coalition := Principal → Prop
structure Trust where
  compromised : Coalition
  signed : Grant → Prop
  approved : Nat → Principal → Principal → Prop
  provesHost : Nat → Nat → Prop

def addGrant (s : State) (d : Grant) : State :=
  { s with edges := fun e => e = d ∨ s.edges e }

-- Use a liberal admission model: approvals are authentic, but even an
-- attacker who is an admin may add arbitrary members and leaves.
inductive Step (p : Policy) (w : Trust) : State → State → Prop
  | submit {s d} : (w.compromised d.issuer ∨ w.signed d) →
      Step p w s (addGrant s d)
  | addMember {s g a x} : p.admin g a → ¬ s.revoked a →
      (w.compromised a ∨ w.approved g a x) →
      Step p w s { s with member := fun i y => (i = g ∧ y = x) ∨ s.member i y }
  | joinMLS {s g a x} : p.admin g a → ¬ s.revoked a → s.member g x →
      (w.compromised a ∨ w.approved g a x) →
      Step p w s { s with leaf := fun i y => (i = g ∧ y = x) ∨ s.leaf i y }
  | register {s a g h b} : Right p s (.agent a) ⟨g,h,.register⟩ b →
      w.provesHost g h → ¬ s.revoked (.host h) →
      Step p w s { s with route := fun i j => (i = g ∧ j = h) ∨ s.route i j }
  -- Revocations can be arbitrarily frequent. No key resurrection.
  | revoke (s : State) (x : Principal) :
      Step p w s { s with revoked := fun y => y = x ∨ s.revoked y }
  | block (s : State) (q : Scope) :
      Step p w s { s with blocked := fun r => r = q ∨ s.blocked r }

inductive Trace (p : Policy) (w : Trust) (s : State) : State → Prop
  | start : Trace p w s s
  | next {t u} : Trace p w s t → Step p w t u → Trace p w s u

variable {w : Trust}
theorem logSound (tr : Trace p w empty t) {d : Grant} (hd : t.edges d) :
    w.compromised d.issuer ∨ w.signed d := by
  induction tr with
  | start => exact False.elim hd
  | next _ step ih =>
    cases step with
    | submit auth =>
      rcases hd with eq | old
      · subst d; exact auth
      · exact ih old
    | _ => exact ih hd

-- A crossing requires a live delegatable chain on the outside, plus
-- an authentic signature binding this exact recipient, scope and mode.
def Crossing (p : Policy) (w : Trust) (s : State) (q : Scope) : Prop :=
  ∃ i j b, ¬ w.compromised i ∧ w.compromised j ∧
    Right p s i q true ∧ w.signed ⟨i,j,q,b⟩ ∧ s.edges ⟨i,j,q,b⟩

theorem boundary (tr : Trace p w empty t) (r : Right p t x q b)
    (bad : w.compromised x) :
    (∃ z m, w.compromised z ∧ p.root z q m) ∨ Crossing p w t q := by
  induction r with
  | seed _ grant => exact .inl ⟨_,_,bad,grant⟩
  | @pass i j scope mode parent edge _ ih =>
    by_cases hi : w.compromised i
    · exact ih hi
    · exact .inr ⟨i,j,mode,hi,bad,parent,(logSound tr edge).resolve_left hi,edge⟩

-- Main theorem: any finite sequence, any coalition, any target.
theorem noEscalation {c : Caller} (tr : Trace p w empty t)
    (hx : x ∈ actors c) (bad : w.compromised x)
    (noRoot : ∀ z m, w.compromised z → ¬ p.root z q m)
    (noEntry : ¬ Crossing p w t q) : ¬ Execute p t c q := by
  intro ok
  obtain ⟨_, _, r⟩ := ok.permitted x hx
  rcases boundary tr r bad with ⟨z,m,hz,grant⟩ | entry
  · exact noRoot z m hz grant
  · exact noEntry entry

theorem revocationPersists (tr : Trace p w s t) (gone : s.revoked x) :
    t.revoked x := by
  induction tr with
  | start => exact gone
  | next _ step ih =>
    cases step with
    | revoke => exact Or.inr ih
    | _ => exact ih

theorem revokedCannotDelegate (tr : Trace p w s t) (gone : s.revoked x) :
    ¬ Right p t x q b :=
  fun r => (eligible r).live (revocationPersists tr gone)

-- Purely initial assumptions: no reference to final authority or reachability.
-- Also covers adversaries who have signatures for other groups or hosts.
def Closed (p : Policy) (w : Trust) (q : Scope) (mode : Bool) : Prop :=
  (∀ z b, w.compromised z → (mode = true → b = true) → ¬ p.root z q b) ∧
  (∀ i j b, ¬ w.compromised i → w.compromised j →
    (mode = true → b = true) → ¬ w.signed ⟨i,j,q,b⟩)

theorem closedCut (tr : Trace p w empty t) (bad : w.compromised x)
    (guard : Closed p w q b) : ¬ Right p t x q b := by
  intro r
  induction r with
  | seed _ grant => exact guard.1 _ _ bad id grant
  | @pass i j scope mode _parent edge _ ih =>
    by_cases hi : w.compromised i
    · apply ih hi
      constructor
      · intro z m hz h
        exact guard.1 z m hz (fun _ => h rfl)
      · intro u v m hu hv h
        exact guard.2 u v m hu hv (fun _ => h rfl)
    · exact guard.2 i j mode hi bad id ((logSound tr edge).resolve_left hi)

theorem noEscalationFromInitial {c : Caller} (tr : Trace p w empty t)
    (hx : x ∈ actors c) (bad : w.compromised x)
    (guard : Closed p w q false) : ¬ Execute p t c q := by
  intro ok
  obtain ⟨_, m, r⟩ := ok.permitted x hx
  apply closedCut tr bad (b := m) _ r
  exact ⟨fun z k hz _ => guard.1 z k hz (by simp),
         fun i j k hi hj _ => guard.2 i j k hi hj (by simp)⟩

-- No re-delegation even when the attacker HAS been granted use.
theorem useOnly (tr : Trace p w empty t) (bad : w.compromised x)
    (guard : Closed p w q true) : ¬ Right p t x q true :=
  closedCut tr bad guard

-- A revoked intermediary cuts every path that depends on that key.
-- Alternative independently authorized paths remain possible.
inductive Avoid (p : Policy) (s : State) (z : Principal) (q : Scope) :
    Principal → Bool → Prop
  | root {x b} : x ≠ z → p.root x q b → Avoid p s z q x b
  | step {x y b} : Avoid p s z q x true → y ≠ z → s.edges ⟨x,y,q,b⟩ →
      Avoid p s z q y b

theorem revocationCutsChains {z : Principal} (tr : Trace p w s t)
    (gone : s.revoked z) (r : Right p t x q b) : Avoid p t z q x b := by
  have live : ∀ i, Eligible p t i q → i ≠ z := by
    intro i e h
    exact e.live (h.symm ▸ revocationPersists tr gone)
  induction r with
  | seed e grant => exact .root (live _ e) grant
  | pass _ edge e ih => exact .step (ih live) (live _ e) edge

-- Symbolic confidentiality. A new epoch gets independent workload keys.
-- Outer coordination secrets have no derivation rule to workload keys.
-- An authorized malicious recipient may share with the whole coalition.
inductive Secret where
  | directory (group epoch : Nat)
  | workload (scope : Scope) (epoch : Nat)
  deriving DecidableEq

def readable (op : Op) : Prop := op = .readChat ∨ op = .view

inductive Learns (p : Policy) (w : Trust) (s : State) (epoch : Nat) : Secret → Prop
  | shared {g i} : s.leaf g i → w.compromised i →
      Learns p w s epoch (.directory g epoch)
  | delivery {c q i} : readable q.op → Execute p s c q →
      i ∈ actors c → w.compromised i →
      Learns p w s epoch (.workload q epoch)
  | source {q} : w.compromised (.host q.host) →
      Learns p w s epoch (.workload q epoch)

theorem privateEpoch {n : Nat} (tr : Trace p w empty t)
    (trustedHost : ¬ w.compromised (.host q.host))
    (guard : Closed p w q false) :
    ¬ Learns p w t n (.workload q n) := by
  intro knows
  cases knows with
  | delivery _ ok hx bad => exact noEscalationFromInitial tr hx bad guard ok
  | source bad => exact trustedHost bad

-- An intentionally unsafe design: the whole group's exporter can derive
-- every host key. One admitted malicious leaf is enough, even with no grants.
inductive Unsafe (p : Policy) (w : Trust) (s : State) (n : Nat) : Secret → Prop
  | known {k} : Learns p w s n k → Unsafe p w s n k
  | derive {q} : Unsafe p w s n (.directory q.group n) →
      Unsafe p w s n (.workload q n)

theorem sharedExporterBreaksIsolation {n : Nat}
    (leaf : t.leaf q.group x) (bad : w.compromised x) :
    Unsafe p w t n (.workload q n) :=
  .derive (.known (.shared leaf bad))

namespace Demo
open Principal
def chat : Scope := ⟨1,5,.readChat⟩
def video : Scope := ⟨1,5,.view⟩
def enroll : Scope := ⟨1,5,.register⟩
def client : Caller := ⟨1,2,3,none⟩
def gift : Grant := ⟨user 1,browser 2,chat,false⟩
def policy : Policy where
  root := fun i r m =>
    (i = user 1 ∧ r = chat ∧ m = true) ∨
    (i = app 3 ∧ r = chat ∧ m = false) ∨
    (i = agent 4 ∧ r = enroll ∧ m = false) ∨
    (i = user 1 ∧ r = video ∧ m = true)
  limit := fun _ _ => True
  cap := fun _ => True
  hostAllows := fun _ _ => True
  admin := fun _ a => a = user 1
  binding := fun u b a d => (u,b,a,d) = (1,2,3,none)
def world : Trust where
  compromised := fun i => i = browser 2
  signed := fun d => d = gift
  approved := fun _ _ _ => True
  provesHost := fun _ _ => True

def join (s : State) (x : Principal) : State :=
  {s with member := fun i y => (i = 1 ∧ y = x) ∨ s.member i y}
def joined := join (join (join (join empty (user 1)) (app 3)) (browser 2)) (agent 4)
def withLeaf : State :=
  {joined with leaf := fun i y => (i = 1 ∧ y = browser 2) ∨ joined.leaf i y}
def routed : State :=
  {withLeaf with route := fun i j => (i = 1 ∧ j = 5) ∨ withLeaf.route i j}
def ready := addGrant routed gift
theorem demoJoin {s} (tr : Trace policy world empty s) (x : Principal)
    (live : ¬ s.revoked (user 1)) : Trace policy world empty (join s x) :=
  tr.next (.addMember (a := user 1) rfl live (.inr trivial))
theorem trace : Trace policy world empty ready := by
  have h1 := demoJoin .start (user 1) id
  have h2 := demoJoin h1 (app 3) id
  have h3 := demoJoin h2 (browser 2) id
  have h4 := demoJoin h3 (agent 4) id
  have h5 : Trace policy world empty withLeaf :=
    h4.next (.joinMLS (a := user 1) rfl id (.inr (.inl ⟨rfl,rfl⟩)) (.inr trivial))
  have reg : Right policy withLeaf (agent 4) enroll false :=
    .seed ⟨.inl ⟨rfl,rfl⟩,id,trivial,trivial,id⟩ (.inr (.inr (.inl ⟨rfl,rfl,rfl⟩)))
  have h6 : Trace policy world empty routed := h5.next (.register reg trivial id)
  exact h6.next (.submit (.inr rfl))

theorem allowed : Execute policy ready client chat := by
  have u : Right policy ready (user 1) chat true :=
    .seed ⟨.inr (.inr (.inr (.inl ⟨rfl,rfl⟩))),id,trivial,trivial,id⟩
      (.inl ⟨rfl,rfl,rfl⟩)
  have a : Right policy ready (app 3) chat false :=
    .seed ⟨.inr (.inr (.inl ⟨rfl,rfl⟩)),id,trivial,trivial,id⟩
      (.inr (.inl ⟨rfl,rfl,rfl⟩))
  have b : Right policy ready (browser 2) chat false :=
    .pass u (.inl rfl) ⟨.inr (.inl ⟨rfl,rfl⟩),id,trivial,trivial,id⟩
  refine ⟨rfl,.inl ⟨rfl,rfl⟩,id,.inl ⟨rfl,rfl⟩,?_⟩
  intro x hx
  simp [actors,client] at hx
  rcases hx with rfl | rfl | rfl
  · exact ⟨trivial,true,u⟩
  · exact ⟨trivial,false,b⟩
  · exact ⟨trivial,false,a⟩

theorem chatOnly : Closed policy world chat true := by
  constructor
  · intro z m hz _hm
    change z = browser 2 at hz
    subst z
    simp [policy]
  · intro i j m _ _ hm h
    have eq : m = false := congrArg Grant.mayPass (show Grant.mk i j chat m = gift from h)
    simp [hm rfl] at eq

theorem noForward : ¬ Right policy ready (browser 2) chat true :=
  useOnly trace rfl chatOnly

theorem videoClosed : Closed policy world video false := by
  constructor
  · intro z m hz _
    change z = browser 2 at hz
    subst z
    simp [policy]
  · intro i j m _ _ _ h
    have eq : video = chat := congrArg Grant.scope (show Grant.mk i j video m = gift from h)
    contradiction

theorem denied : ¬ Execute policy ready client video :=
  noEscalationFromInitial (x := browser 2) trace (by simp [actors,client]) rfl videoClosed

theorem counterexample :
    Learns policy world ready 7 (.workload chat 7) ∧
    ¬ Learns policy world ready 7 (.workload video 7) ∧
    Unsafe policy world ready 7 (.workload video 7) :=
  ⟨.delivery (i := browser 2) (.inl rfl) allowed (by simp [actors,client]) rfl,
   privateEpoch trace (by simp [world,video]) videoClosed,
   sharedExporterBreaksIsolation (x := browser 2) (.inl ⟨rfl,rfl⟩) rfl⟩
end Demo
end App2

#print axioms App2.noEscalationFromInitial
#print axioms App2.boundary
#print axioms App2.useOnly
#print axioms App2.revocationCutsChains
#print axioms App2.privateEpoch
#print axioms App2.Demo.counterexample
