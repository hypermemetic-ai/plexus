import Authority
namespace App2
-- An independent constitutional ceiling. Policy updates can widen or
-- narrow any field within it. The current policy alone authorizes access.
structure Below (p top : Policy) : Prop where
  root : ∀ x q b, p.root x q b → top.root x q b
  limit : ∀ x q, p.limit x q → top.limit x q
  cap : ∀ q, p.cap q → top.cap q
  localRule : ∀ q x, p.hostAllows q x → top.hostAllows q x
  admin : ∀ g x, p.admin g x → top.admin g x
  binding : ∀ u b a d, p.binding u b a d → top.binding u b a d

variable {p top : Policy} {s t : State} {x : Principal} {q : Scope} {b : Bool}
  {w : Trust} {c : Caller}

theorem Below.eligible (h : Below p top) (e : Eligible p s x q) :
    Eligible top s x q :=
  ⟨e.joined,e.live,h.limit _ _ e.inside,h.cap _ e.cap,e.openScope⟩

theorem Below.right (h : Below p top) (r : Right p s x q b) : Right top s x q b := by
  induction r with
  | seed e grant => exact .seed (h.eligible e) (h.root _ _ _ grant)
  | pass _ edge e ih => exact .pass ih edge (h.eligible e)

theorem Below.execute (h : Below p top) (r : Execute p s c q) : Execute top s c q := by
  refine ⟨h.binding _ _ _ _ r.bound,r.routed,r.hostLive,r.admitted,?_⟩
  intro i hi
  obtain ⟨ok,m,ri⟩ := r.permitted i hi
  exact ⟨h.localRule _ _ ok,m,h.right ri⟩

theorem Below.step (h : Below p top) (r : Step p w s t) : Step top w s t := by
  cases r with
  | submit a => exact .submit a
  | addMember a l v => exact .addMember (h.admin _ _ a) l v
  | joinMLS a l m v => exact .joinMLS (h.admin _ _ a) l m v
  | register a k l => exact .register (h.right a) k l
  | revoke => exact .revoke _ _
  | block => exact .block _ _

-- Conservatively allow ANY replacement within top, even by a malicious
-- policy editor. Signatures that were dormant can activate under a wider rule.
inductive History (top : Policy) (w : Trust) : Policy → State → Prop
  | start {p} : Below p top → History top w p empty
  | event {p s t} : History top w p s → Step p w s t → History top w p t
  | edit {p p' s} : History top w p s → Below p' top → History top w p' s

theorem simulation (hist : History top w p s) :
    Below p top ∧ Trace top w empty s := by
  induction hist with
  | start h => exact ⟨h,.start⟩
  | event _ e ih => exact ⟨ih.1,ih.2.next (ih.1.step e)⟩
  | edit _ h ih => exact ⟨h,ih.2⟩

theorem dynamicSafety (hist : History top w p s) (hx : x ∈ actors c)
    (bad : w.compromised x) (cut : Closed top w q false) :
    ¬ Execute p s c q := by
  obtain ⟨le,tr⟩ := simulation hist
  exact fun ok => noEscalationFromInitial tr hx bad cut (le.execute ok)

-- A restriction with unchanged runtime state never creates access.
theorem tighten {new : Policy} (le : Below new p) (was : ¬ Execute p s c q) :
    ¬ Execute new s c q := fun ok => was (le.execute ok)

-- Time, ordering and epoch. A ticket authenticates all fields. Sequence
-- numbers are strictly ordered per verifier, persisted across restarts.
structure Ticket where
  caller : Caller
  scope : Scope
  epoch : Nat
  serial : Nat
  issued : Nat
  expires : Nat
  payload : Nat

structure Monitor where
  policy : Policy
  state : State
  epoch : Nat
  next : Nat
  now : Nat

variable {m n : Monitor} {r : Ticket} {signed : Ticket → Prop}

structure Accept (signed : Ticket → Prop) (m : Monitor) (r : Ticket) : Prop where
  auth : signed r
  fresh : r.epoch = m.epoch
  expected : r.serial = m.next
  started : r.issued ≤ m.now
  unexpired : m.now < r.expires
  live : Execute m.policy m.state r.caller r.scope

def consume (m : Monitor) := {m with next := m.next + 1}
def rotate (m : Monitor) (p : Policy) (s : State) :=
  {m with policy := p, state := s, epoch := m.epoch + 1}

inductive Run (top : Policy) (w : Trust) (signed : Ticket → Prop) (m : Monitor) :
    Monitor → Prop
  | start : Run top w signed m m
  | tick {v} (dt : Nat) : Run top w signed m v →
      Run top w signed m {v with now := v.now + dt}
  | commit {v r} : Run top w signed m v → Accept signed v r →
      Run top w signed m (consume v)
  | edit {v p} : Run top w signed m v → Below p top →
      Run top w signed m (rotate v p v.state)
  | change {v s} : Run top w signed m v → Step v.policy w v.state s →
      Run top w signed m (rotate v v.policy s)

theorem preserve (run : Run top w signed m n) (base : History top w m.policy m.state) :
    History top w n.policy n.state := by
  induction run with
  | start => exact base
  | tick _ _ ih => exact ih
  | commit _ _ ih => exact ih
  | edit _ h ih => exact ih.edit h
  | change _ e ih => exact ih.event e

theorem endToEnd (run : Run top w signed m n) (base : History top w m.policy m.state)
    (hx : x ∈ actors r.caller) (bad : w.compromised x)
    (cut : Closed top w r.scope false) : ¬ Accept signed n r :=
  fun ok => dynamicSafety (preserve run base) hx bad cut ok.live

theorem monotone (run : Run top w signed m n) :
    m.next ≤ n.next ∧ m.now ≤ n.now ∧ m.epoch ≤ n.epoch := by
  induction run with
  | start => exact ⟨Nat.le_refl _,Nat.le_refl _,Nat.le_refl _⟩
  | tick dt _ ih => exact ⟨ih.1,Nat.le_trans ih.2.1 (Nat.le_add_right _ dt),ih.2.2⟩
  | commit _ _ ih => exact ⟨Nat.le.step ih.1,ih.2⟩
  | edit _ _ ih | change _ _ ih => exact ⟨ih.1,ih.2.1,Nat.le.step ih.2.2⟩

theorem noReplay (used : Accept signed m r) (after : Run top w signed (consume m) n) :
    ¬ Accept signed n r := by
  have h : m.next + 1 ≤ n.next := (monotone after).1
  intro again
  have := used.expected
  have := again.expected
  omega

theorem expired (past : r.expires ≤ m.now) (after : Run top w signed m n) :
    ¬ Accept signed n r :=
  fun ok => Nat.not_lt_of_ge (Nat.le_trans past (monotone after).2.1) ok.unexpired

theorem stale (old : r.epoch = m.epoch) (after : Run top w signed (rotate m p s) n) :
    ¬ Accept signed n r := by
  have h : m.epoch + 1 ≤ n.epoch := (monotone after).2.2
  intro again
  have := again.fresh
  omega
end App2
#print axioms App2.endToEnd
#print axioms App2.noReplay
#print axioms App2.stale
#print axioms App2.expired
