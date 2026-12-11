/-
The properties the fork-select design rests on.

The first three hold for any reply read against any request, so they cover a
late reply to an earlier request, a reply from before a reorg, and a reply to
a request whose anchor was rejected while it was in flight: none of them
depends on which request the reply answers.
-/
import ForkSelect.Locator

namespace ForkSelect

variable {w : World} {s : Store} {as : List Anchor} {r : Reply} {start : Block}

/-- An honest reply never disputes an honest anchor: the anchor a dispute
rejects first is off the honest chain. -/
theorem honest_reply_never_disputes_honest_anchor
    (v : Verdict w s as r start) (hr : r.br = .honest) {a : Anchor}
    (hv : v.disputed = some a) : ¬ w.onHonest a.blk := by
  cases v with
  | dispute a' _ _ _ _ _ _ _ contra =>
    simp only [Verdict.disputed, Option.some.injEq] at hv
    subst hv
    intro hon
    have := (World.same_honest_iff w a'.blk).2 hon
    simp only [Reply.block, hr] at contra
    rw [this] at contra
    exact Bool.noConfusion contra
  | _ => simp [Verdict.disputed] at hv

/-- An honest reply never gets its sender rejected for contradicting a trusted
anchor, as long as the trusted anchors are on the honest chain. -/
theorem honest_reply_never_blamed (v : Verdict w s as r start)
    (hr : r.br = .honest)
    (htrust : ∀ a ∈ as, a.trusted = true → w.onHonest a.blk) :
    v.blamed = none := by
  cases v with
  | rejectPeer a mem _ ht _ _ _ _ contra =>
    exfalso
    have hon := htrust a mem ht
    have := (World.same_honest_iff w a.blk).2 hon
    simp only [Reply.block, hr] at contra
    rw [this] at contra
    exact Bool.noConfusion contra
  | _ => rfl

/-- A fork verdict on an honest reply means the stored tip is off the honest
chain, so the reorg it asks for never replaces honest headers. -/
theorem fork_implies_tip_off_honest (v : Verdict w s as r start)
    (hr : r.br = .honest) {h : Nat} (hv : v.forkHeight = some h) :
    ¬ w.onHonest (s.block s.tip) := by
  cases v with
  | fork h' _ _ _ le diff =>
    simp only [Verdict.forkHeight, Option.some.injEq] at hv
    subst hv
    have hoff : ¬ w.onHonest (s.block h') := by
      intro hon
      have := (World.same_honest_iff w (s.block h')).2 hon
      simp only [Reply.block, hr, Store.block] at diff this
      rw [this] at diff
      exact Bool.noConfusion diff
    exact World.off_above w s.br h' s.tip le hoff
  | _ => simp [Verdict.forkHeight] at hv

/-- A dispute only ever names an anchor above the stored tip, so a reorg that
leaves the old branch's boundaries at or below the new tip cannot make a late
honest reply dispute them. -/
theorem dispute_above_tip (v : Verdict w s as r start) {a : Anchor}
    (hv : v.disputed = some a) : s.tip < a.blk.h := by
  cases v with
  | dispute a' _ _ _ _ _ _ above _ =>
    simp only [Verdict.disputed, Option.some.injEq] at hv
    subst hv; exact above
  | _ => simp [Verdict.disputed] at hv

/-- The locator invariant: every anchor a request names after its start is
live and lies strictly between the stored tip and the start. -/
theorem locator_between (hb : b ∈ (buildLocator as tip start').anchors) :
    tip < b.h ∧ b.h < start' ∧ ∃ a ∈ as, a.rejected = false ∧ a.blk = b :=
  ⟨((buildLocator as tip start').between b hb).1,
   ((buildLocator as tip start').between b hb).2, buildLocator_live hb⟩

/-- The locator never names an anchor at or below the stored tip, such as a
checkpoint: that would draw an answer from below an orphaned tip's fork. -/
theorem locator_skips_tip_and_below (hb : b ∈ (buildLocator as tip start').anchors) :
    ¬ b.h ≤ tip := by
  have := ((buildLocator as tip start').between b hb).1
  omega

end ForkSelect
