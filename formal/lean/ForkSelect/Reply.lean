/-
How the driver reads a reply that does not start at its request's start.

This mirrors three Go functions in headersync/driver_anchor.go:

* `knownBlock` is `Driver.knownHeight`: a stored header, or an anchor that
  has not been rejected.
* `relation` is `Driver.replyAgainstStore`.
* `contradicted` is `Driver.contradictedAnchor`.

`readReply` puts them together the way `handleUnmatchedAnchor` does, and
returns a `Verdict` whose fork and dispute cases carry the evidence that
justifies them. A dispute against an anchor the reply does not contradict, or
a fork without a stored header the reply differs from, cannot be built.
-/
import ForkSelect.Basic

namespace ForkSelect

/-- Store is the stored header chain: a branch from genesis up to its tip. -/
structure Store where
  br : Branch
  tip : Nat
  deriving DecidableEq, Repr, Inhabited

/-- block is the stored header at a height at or below the tip. -/
def Store.block (s : Store) (h : Nat) : Block := ⟨s.br, h⟩

/-- Anchor is a recorded boundary. Checkpoints and committed tips are
trusted. A rejected anchor stays recorded but no longer counts. -/
structure Anchor where
  blk : Block
  trusted : Bool
  rejected : Bool
  deriving DecidableEq, Repr, Inhabited

/-- Reply is a well formed headers message: `count` headers on branch `br`
after the block at height `prev` on that branch. -/
structure Reply where
  br : Branch
  prev : Nat
  count : Nat
  deriving DecidableEq, Repr, Inhabited

def Reply.prevBlock (r : Reply) : Block := ⟨r.br, r.prev⟩

def Reply.block (r : Reply) (h : Nat) : Block := ⟨r.br, h⟩

/-- live holds for an anchor that has not been rejected. -/
def Anchor.live (a : Anchor) : Bool := !a.rejected

/-- knownBlock is `knownHeight`: whether a block is stored or is a live
anchor. -/
def knownBlock (w : World) (s : Store) (as : List Anchor) (b : Block) : Bool :=
  (decide (b.h ≤ s.tip) && w.same (s.block b.h) b) ||
    as.any (fun a => a.live && w.same a.blk b)

/-- anchorAt is the live anchor recorded at a height. The FSM keys anchors by
height, so there is at most one. -/
def anchorAt (as : List Anchor) (h : Nat) : Option Anchor :=
  as.find? (fun a => a.live && a.blk.h == h)

theorem anchorAt_spec {as : List Anchor} {h : Nat} {a : Anchor}
    (ha : anchorAt as h = some a) :
    a ∈ as ∧ a.rejected = false ∧ a.blk.h = h := by
  have hm := List.mem_of_find?_eq_some ha
  have hp := List.find?_some ha
  simp [Anchor.live] at hp
  exact ⟨hm, hp.1, hp.2⟩

/-- firstSome finds the lowest height in `[lo, lo + n)` where `f` has a value,
with the evidence that it lies in the range. -/
def firstSome {α : Type} (f : Nat → Option α) :
    (lo n : Nat) → Option {x : Nat × α // lo ≤ x.1 ∧ x.1 < lo + n ∧ f x.1 = some x.2}
  | _, 0 => none
  | lo, n + 1 =>
    match hf : f lo with
    | some a => some ⟨(lo, a), by omega, by omega, hf⟩
    | none =>
      match firstSome f (lo + 1) n with
      | none => none
      | some ⟨x, h1, h2, h3⟩ => some ⟨x, by omega, by omega, h3⟩

theorem firstSome_none {α : Type} (f : Nat → Option α) :
    ∀ (lo n : Nat), firstSome f lo n = none →
      ∀ x, lo ≤ x → x < lo + n → f x = none := by
  intro lo n
  induction n generalizing lo with
  | zero => intro _ x h1 h2; omega
  | succ n ih =>
    intro hn x h1 h2
    unfold firstSome at hn
    split at hn
    · simp at hn
    · rename_i hf
      split at hn
      · rename_i hrest
        by_cases hx : x = lo
        · subst hx; exact hf
        · exact ih (lo + 1) hrest x (by omega) (by omega)
      · simp at hn

/-- forkAt marks a stored height that holds a different header than the
reply. -/
def forkAt (w : World) (s : Store) (r : Reply) (h : Nat) : Option Unit :=
  if w.same (s.block h) (r.block h) then none else some ()

/-- contraAt is the live anchor above the tip that holds a different header
than the reply at a height. -/
def contraAt (w : World) (s : Store) (as : List Anchor) (r : Reply) (h : Nat) :
    Option Anchor :=
  if s.tip < h then
    match anchorAt as h with
    | some a => if w.same a.blk (r.block h) then none else some a
    | none => none
  else none

/-- forkSpan is the number of reply heights at or below the tip. -/
def forkSpan (s : Store) (r : Reply) : Nat := min (r.prev + r.count) s.tip - r.prev

/-- Relation is `storeRelation`: where a reply lands against the store. -/
structure Relation where
  connects : Bool
  prevHeight : Nat
  forks : Bool
  forkHeight : Nat
  tipHeight : Nat
  deriving DecidableEq, Repr, Inhabited

/-- relation is `replyAgainstStore`. -/
def relation (w : World) (s : Store) (as : List Anchor) (r : Reply) : Relation :=
  if r.count = 0 then default
  else if !knownBlock w s as r.prevBlock then default
  else
    match firstSome (forkAt w s r) (r.prev + 1) (forkSpan s r) with
    | some x => ⟨true, r.prev, true, x.1.1, s.tip⟩
    | none => ⟨true, r.prev, false, 0, s.tip⟩

/-- contradicted is `contradictedAnchor`: the lowest live anchor above the tip
that the reply holds a different header than. -/
def contradicted (w : World) (s : Store) (as : List Anchor) (r : Reply) :
    Option Anchor :=
  if r.count = 0 || !knownBlock w s as r.prevBlock then none
  else (firstSome (contraAt w s as r) (r.prev + 1) r.count).map (·.1.2)

/-- Verdict is the driver's reading of a reply to a request from `start`.
Each case that acts carries its justification, so a verdict that punishes a
peer or rejects an anchor without evidence cannot be represented. -/
inductive Verdict (w : World) (s : Store) (as : List Anchor) (r : Reply)
    (start : Block) : Type where
  /-- The reply starts at the start block. -/
  | matched (hm : w.same r.prevBlock start = true) (hc : 0 < r.count)
  /-- The reply leaves the stored chain at height `h`, at or below the tip. -/
  | fork (h : Nat) (conn : knownBlock w s as r.prevBlock = true)
      (lo : r.prev < h) (hi : h ≤ r.prev + r.count) (le : h ≤ s.tip)
      (diff : w.same (s.block h) (r.block h) = false)
  /-- The reply holds a different header than the untrusted anchor `a`,
  which sits above the tip: the anchor and those above it are rejected. -/
  | dispute (a : Anchor) (mem : a ∈ as) (live : a.rejected = false)
      (untrusted : a.trusted = false)
      (conn : knownBlock w s as r.prevBlock = true)
      (lo : r.prev < a.blk.h) (hi : a.blk.h ≤ r.prev + r.count)
      (above : s.tip < a.blk.h)
      (contra : w.same a.blk (r.block a.blk.h) = false)
  /-- The reply contradicts a trusted anchor above the tip: the peer lied. -/
  | rejectPeer (a : Anchor) (mem : a ∈ as) (live : a.rejected = false)
      (isTrusted : a.trusted = true)
      (conn : knownBlock w s as r.prevBlock = true)
      (lo : r.prev < a.blk.h) (hi : a.blk.h ≤ r.prev + r.count)
      (above : s.tip < a.blk.h)
      (contra : w.same a.blk (r.block a.blk.h) = false)
  /-- The reply proves nothing; the request stays in flight. -/
  | drop

namespace Verdict

variable {w : World} {s : Store} {as : List Anchor} {r : Reply} {start : Block}

/-- kind names the verdict for the test vectors. -/
def kind : Verdict w s as r start → String
  | .matched .. => "match"
  | .fork .. => "fork"
  | .dispute .. => "dispute"
  | .rejectPeer .. => "reject_peer"
  | .drop => "drop"

/-- disputed is the anchor a dispute rejects first. -/
def disputed : Verdict w s as r start → Option Anchor
  | .dispute a .. => some a
  | _ => none

/-- blamed is the trusted anchor a reply was caught contradicting. -/
def blamed : Verdict w s as r start → Option Anchor
  | .rejectPeer a .. => some a
  | _ => none

/-- forkHeight is the stored height a fork verdict leaves the store at. -/
def forkHeight : Verdict w s as r start → Option Nat
  | .fork h .. => some h
  | _ => none

def isDrop : Verdict w s as r start → Bool
  | .drop => true
  | _ => false

end Verdict

/-- readReply is `handleUnmatchedAnchor`, preceded by the match check
`FinishAnchorHeaders` makes: a match, then a fork of the store, then the
lowest contradicted anchor, else a drop. -/
def readReply (w : World) (s : Store) (as : List Anchor) (r : Reply)
    (start : Block) : Verdict w s as r start :=
  if hc : 0 < r.count then
    if hm : w.same r.prevBlock start = true then .matched hm hc
    else if hk : knownBlock w s as r.prevBlock = true then
      match firstSome (forkAt w s r) (r.prev + 1) (forkSpan s r) with
      | some ⟨(h, _), h1, h2, h3⟩ =>
        have hd : w.same (s.block h) (r.block h) = false := by
          unfold forkAt at h3
          split at h3
          · simp at h3
          · rename_i hne
            simpa using hne
        .fork h hk (by omega) (by unfold forkSpan at h2; omega)
          (by unfold forkSpan at h2; omega) hd
      | none =>
        match firstSome (contraAt w s as r) (r.prev + 1) r.count with
        | some ⟨(h, a), h1, h2, h3⟩ =>
          have spec : s.tip < h ∧ anchorAt as h = some a ∧
              w.same a.blk (r.block h) = false := by
            unfold contraAt at h3
            split at h3
            · split at h3
              · rename_i a' ha'
                split at h3
                · simp at h3
                · rename_i hs
                  simp at h3
                  subst h3
                  exact ⟨‹_›, ha', by simpa using hs⟩
              · simp at h3
            · simp at h3
          have ha := anchorAt_spec spec.2.1
          have hh : a.blk.h = h := ha.2.2
          if ht : a.trusted = true then
            .rejectPeer a ha.1 ha.2.1 ht hk (by omega) (by omega)
              (by omega) (by rw [hh]; exact spec.2.2)
          else
            .dispute a ha.1 ha.2.1 (by simpa using ht) hk (by omega)
              (by omega) (by omega) (by rw [hh]; exact spec.2.2)
        | none => .drop
    else .drop
  else .drop

end ForkSelect
