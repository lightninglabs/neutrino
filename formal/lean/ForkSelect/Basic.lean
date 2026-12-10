/-
The chain geometry of the fork-select model.

A block is a branch and a height. The honest chain is the one every honest
peer serves. The orphaned branch is the one a node followed before it went
offline, and the bogus branch is one that only a byzantine peer names. Each of
the other two branches shares the honest chain up to its fork height, so a
block at or below that height is the honest block there.
-/

namespace ForkSelect

/-- Branch is one of the three chains the model knows. -/
inductive Branch where
  | honest
  | orphan
  | bogus
  deriving DecidableEq, Repr, Inhabited

/-- Block is a header, named by the branch it is on and its height. Two names
can denote the same header: see `World.same`. -/
structure Block where
  br : Branch
  h : Nat
  deriving DecidableEq, Repr, Inhabited

/-- World fixes where the orphaned and bogus branches leave the honest chain:
each holds the honest block at every height up to its fork height. -/
structure World where
  forkO : Nat
  forkB : Nat
  deriving DecidableEq, Repr, Inhabited

namespace World

/-- forkOf is the last height a branch shares with the honest chain. The
honest chain shares every height with itself, so it has none. -/
def forkOf (w : World) : Branch → Option Nat
  | .honest => none
  | .orphan => some w.forkO
  | .bogus => some w.forkB

/-- canon names a block by the branch it first appears on: the honest chain
when the block sits at or below its branch's fork height. -/
def canon (w : World) (b : Block) : Block :=
  match w.forkOf b.br with
  | none => b
  | some f => if b.h ≤ f then ⟨.honest, b.h⟩ else b

/-- same holds when two names denote the same header. -/
def same (w : World) (a b : Block) : Bool :=
  w.canon a == w.canon b

/-- onHonest holds when a block is on the honest chain. -/
def onHonest (w : World) (b : Block) : Prop :=
  w.canon b = ⟨.honest, b.h⟩

instance (w : World) (b : Block) : Decidable (w.onHonest b) := by
  unfold onHonest; exact inferInstance

theorem canon_h (w : World) (b : Block) : (w.canon b).h = b.h := by
  unfold canon
  cases hf : w.forkOf b.br with
  | none => rfl
  | some f => by_cases hb : b.h ≤ f <;> simp [hb]

theorem canon_honest (w : World) (h : Nat) :
    w.canon ⟨.honest, h⟩ = ⟨.honest, h⟩ := by
  simp [canon, forkOf]

theorem onHonest_honest (w : World) (h : Nat) : w.onHonest ⟨.honest, h⟩ :=
  canon_honest w h

/-- A block that is not the honest block at its height is on a branch above
that branch's fork height. -/
theorem not_onHonest (w : World) (b : Block) (hb : ¬ w.onHonest b) :
    ∃ f, w.forkOf b.br = some f ∧ f < b.h := by
  unfold onHonest canon at hb
  cases hf : w.forkOf b.br with
  | none =>
    rw [hf] at hb
    cases b with
    | mk br h =>
      cases br <;> simp [forkOf] at hf hb
  | some f =>
    rw [hf] at hb
    refine ⟨f, rfl, ?_⟩
    by_cases hle : b.h ≤ f
    · simp [hle] at hb
    · omega

/-- A branch that has left the honest chain stays off it: the blocks above a
block that is off the honest chain are off it too. -/
theorem off_above (w : World) (br : Branch) (h h' : Nat) (hle : h ≤ h')
    (hoff : ¬ w.onHonest ⟨br, h⟩) : ¬ w.onHonest ⟨br, h'⟩ := by
  obtain ⟨f, hf, hlt⟩ := not_onHonest w ⟨br, h⟩ hoff
  simp only at hf hlt
  unfold onHonest canon
  simp only [hf]
  have : ¬ h' ≤ f := by omega
  simp only [this, ite_false]
  intro heq
  cases br <;> simp [forkOf] at hf heq

/-- Two names for blocks at the same height denote the same header exactly
when both are on the honest chain or both are the same off-chain block. -/
theorem same_honest_iff (w : World) (b : Block) :
    w.same b ⟨.honest, b.h⟩ = true ↔ w.onHonest b := by
  simp [same, onHonest, canon_honest]

end World

end ForkSelect
