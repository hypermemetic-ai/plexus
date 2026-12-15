import LiveAccess

/- Every output below means the external action actually succeeded. The
   interpreter checks that the guide establishes every input first. A checked
   download, fresh proof, verified fingerprint and provider login are external
   evidence. This is a finite model of one owner, one user and five computers. -/
namespace Onboarding
inductive Fact where
  | network | browser | accounts | site | tools | group | user | passkey
  | request | approved | axon | sponsor | grant
  | installed (h : Nat) | localKey (h : Nat) | proof (h : Nat)
  | registered (h : Nat) | project (h : Nat) | running (h : Nat)
  | reachable (h : Nat) | read (h : Nat) | write (h : Nat)
  | channel (h : Nat) | reply (h : Nat) | saved (h : Nat)
  | manualCode | compared | paired
  deriving DecidableEq, BEq, Repr
open Fact

structure Step where
  needs : List Fact
  gives : Fact

structure Audit where
  known : List Fact
  missing : List Fact

def advance (a : Audit) (s : Step) : Audit :=
  let gaps := s.needs.filter fun f => !(a.known.contains f)
  if gaps.isEmpty then ⟨s.gives :: a.known, a.missing⟩
  else ⟨a.known, gaps ++ a.missing⟩

def run (steps : List Step) := steps.foldl advance ⟨[network, browser, accounts], []⟩

def login : List Step := [⟨[browser, accounts],site⟩, ⟨[site],tools⟩]
def shared : List Step :=
  [⟨[site], group⟩, ⟨[group, accounts], user⟩,
   ⟨[site, browser], passkey⟩, ⟨[user, passkey], request⟩,
   ⟨[request, group], approved⟩, ⟨[tools], axon⟩, ⟨[axon], sponsor⟩,
   ⟨[site, group, sponsor], grant⟩]

def prepare (h : Nat) : List Step :=
  [⟨[network, tools], installed h⟩, ⟨[installed h], localKey h⟩,
   ⟨[installed h], project h⟩]

def attach (h : Nat) : List Step :=
  [⟨[localKey h, grant, axon, sponsor, group], proof h⟩,
   ⟨[proof h, axon, grant, site], registered h⟩,
   ⟨[registered h, localKey h, project h], running h⟩,
   ⟨[running h, approved, user], reachable h⟩]

-- Each positive grant represents a checked cap, host, app, service, person
-- and browser. Membership and reachability alone cannot discharge these.
def chat (h : Nat) : List Step :=
  [⟨[registered h, group, user, approved], read h⟩,
   ⟨[registered h, group, user, approved, read h], write h⟩,
   ⟨[reachable h, read h, localKey h], channel h⟩,
   ⟨[channel h, write h, project h], reply h⟩]

def computers := [1,2,3,4,5]
def plan := login ++ shared ++ computers.bind prepare ++ computers.bind attach ++
    computers.bind chat ++ [⟨[channel 1, project 1, write 1], saved 1⟩]
def complete (a : Audit) : Bool := a.missing.isEmpty &&
  computers.all (fun h => a.known.contains (reply h)) && a.known.contains (saved 1)
def skip (f : Fact) := run (plan.filter fun s => s.gives != f)

-- Manual pairing is an alternative enrollment. Its local key and passkey
-- still have to be verified. Its admission applies to one computer only.
def manual := login ++ prepare 1 ++
  [⟨[site, installed 1, localKey 1], manualCode⟩,
   ⟨[manualCode, browser], compared⟩, ⟨[browser,site], passkey⟩,
   ⟨[manualCode, compared, passkey], paired⟩]

set_option maxRecDepth 12000
set_option maxHeartbeats 12000000
theorem fiveWithDefault : complete (run plan) = true := by decide
theorem manualNeedsNoAxon : (run manual).missing = [] ∧
    (run manual).known.contains paired ∧ (run manual).known.contains axon = false := by decide
theorem agentNeedsAxon : (skip axon).missing.contains axon ∧
    (skip axon).known.contains (registered 1) = false := by decide
theorem noImplicitGrant : (skip (write 4)).known.contains (reachable 4) ∧
    (skip (write 4)).known.contains (reply 4) = false := by decide
theorem missingApproval : (skip approved).known.contains (registered 1) ∧
    (skip approved).known.contains (channel 1) = false := by decide
theorem missingProject : (skip (project 5)).known.contains (registered 5) ∧
    (skip (project 5)).known.contains (reply 5) = false := by decide

-- The browser rechecks live authority whenever it opens a saved choice.
-- Merely selecting a default cannot cause a message to be delivered.
theorem idle (a b : LiveAccess.Choice) (q : LiveAccess.Session)
    (s : LiveAccess.Store) (r : Migration.Request)
    (id : RoutePolicy.Binding) (path : List RoutePolicy.Leg) :
    ¬ LiveAccess.deliver a b q s r false id path := by
  intro ok
  exact Bool.noConfusion ok.1

#eval (run plan).missing
#eval complete (run plan)
#eval (run [⟨[tools], axon⟩]).missing
end Onboarding
#print axioms Onboarding.fiveWithDefault
#print axioms Onboarding.manualNeedsNoAxon
#print axioms Onboarding.agentNeedsAxon
#print axioms Onboarding.noImplicitGrant
#print axioms Onboarding.missingApproval
#print axioms Onboarding.missingProject
#print axioms Onboarding.idle
