/-
The liveness core: an honest answer to the shipped locator is never dropped.

A dropped reply leaves its request in flight until it times out, which costs
an honest peer its connection and, if every reply is dropped, stalls sync.
This file proves that an honest peer's answer to the request the shipped
design sends always moves sync: it matches the start, shows a fork of the
store, or contradicts an anchor above the tip.

The hypotheses are the ones discovery keeps:

* the start is the stored tip or the highest live anchor above it;
* every live anchor above the tip lies within `cap` of the boundary below
  it, the tip or another live anchor, since each was named by a reply of at
  most `cap` headers from there;
* the live anchors have distinct heights, since the FSM keys them by height;
* the locator names every live anchor between the tip and the start, which
  holds while there are at most eight;
* the stored locator runs one block apart from the tip down, which the store
  does near its tip (see `FindingLongOrphan` in the TLA+ model for what
  happens below that);
* the honest peer's tip is above the start.
-/
import ForkSelect.Theorems

namespace ForkSelect

open World

/-- isHonestTo is the honest peer's test of a locator block: on its chain and
no higher than its tip. -/
def isHonestTo (w : World) (n : Nat) (b : Block) : Bool :=
  decide (w.onHonest b) && decide (b.h ≤ n)

/-- On a list that runs from the highest block down, `find?` returns the
highest block that passes. -/
theorem find?_max {p : Block → Bool} :
    ∀ {l : List Block} {b : Block}, l.Pairwise (fun x y => y.h ≤ x.h) →
      l.find? p = some b → ∀ x ∈ l, p x = true → x.h ≤ b.h := by
  intro l
  induction l with
  | nil => intro b _ h; simp at h
  | cons y ys ih =>
    intro b hpw hf x hx hp
    rw [List.pairwise_cons] at hpw
    rw [List.find?_cons] at hf
    cases hpy : p y with
    | true =>
      rw [hpy] at hf
      simp only [Option.some.injEq] at hf
      subst hf
      rcases List.mem_cons.1 hx with rfl | hx
      · exact Nat.le_refl _
      · exact hpw.1 x hx
    | false =>
      rw [hpy] at hf
      rcases List.mem_cons.1 hx with rfl | hx
      · rw [hp] at hpy; exact Bool.noConfusion hpy
      · exact ih hpw.2 hf x hx hp

/-- A finite set of anchors that passes a test has one of lowest height. -/
theorem exists_lowest (q : Anchor → Prop) :
    ∀ (as : List Anchor), (∃ a ∈ as, q a) →
      ∃ c ∈ as, q c ∧ ∀ d ∈ as, q d → c.blk.h ≤ d.blk.h := by
  intro as
  induction as with
  | nil => intro ⟨a, ha, _⟩; simp at ha
  | cons x xs ih =>
    intro ⟨a, ha, hq⟩
    by_cases hrest : ∃ a ∈ xs, q a
    · obtain ⟨c, hc, hqc, hmin⟩ := ih hrest
      by_cases hx : q x ∧ x.blk.h < c.blk.h
      · refine ⟨x, List.mem_cons_self .., hx.1, ?_⟩
        intro d hd hqd
        rcases List.mem_cons.1 hd with rfl | hd
        · exact Nat.le_refl _
        · have := hmin d hd hqd; omega
      · refine ⟨c, List.mem_cons_of_mem _ hc, hqc, ?_⟩
        intro d hd hqd
        rcases List.mem_cons.1 hd with rfl | hd
        · by_cases hlt : d.blk.h < c.blk.h
          · exact absurd ⟨hqd, hlt⟩ hx
          · omega
        · exact hmin d hd hqd
    · have hax : a = x := by
        rcases List.mem_cons.1 ha with h | h
        · exact h
        · exact absurd ⟨a, h, hq⟩ hrest
      subst hax
      refine ⟨a, List.mem_cons_self .., hq, ?_⟩
      intro d hd hqd
      rcases List.mem_cons.1 hd with rfl | hd
      · exact Nat.le_refl _
      · exact absurd ⟨d, hd, hqd⟩ hrest

/-- The dense stored locator runs from the tip down. -/
theorem dense_pairwise (s : Store) (start : Block) :
    (((denseHeights s.tip).map s.block).filter (· ≠ start)).Pairwise
      (fun x y => y.h ≤ x.h) := by
  apply List.Pairwise.filter
  rw [List.pairwise_map]
  unfold denseHeights
  rw [List.pairwise_reverse]
  exact List.pairwise_lt_range.imp (fun h => by simp [Store.block]; omega)

theorem mem_dense {s : Store} {start : Block} {b : Block} :
    b ∈ ((denseHeights s.tip).map s.block).filter (· ≠ start) ↔
      b.h ≤ s.tip ∧ b = s.block b.h ∧ b ≠ start := by
  unfold denseHeights
  simp only [List.mem_filter, List.mem_map, List.mem_reverse, List.mem_range,
    ne_eq, decide_eq_true_eq]
  constructor
  · rintro ⟨⟨h, hh, rfl⟩, hne⟩
    exact ⟨by simp [Store.block]; omega, rfl, hne⟩
  · rintro ⟨hle, hb, hne⟩
    exact ⟨⟨b.h, by omega, hb.symm⟩, hne⟩

/-- The whole request locator runs from the highest block down, when the
start is at or above the tip. -/
theorem locator_pairwise (s : Store) (as : List Anchor) (start : Block)
    (hst : s.tip ≤ start.h) :
    (requestLocator s as start (denseHeights s.tip)).Pairwise
      (fun x y => y.h ≤ x.h) := by
  unfold requestLocator
  have hb := (buildLocator as s.tip start.h).between
  rw [List.pairwise_append, List.pairwise_cons]
  refine ⟨⟨?_, (buildLocator as s.tip start.h).newestFirst⟩,
    dense_pairwise s start, ?_⟩
  · intro x hx
    have := hb x hx; omega
  · intro x hx y hy
    have := (mem_dense.1 hy).1
    rcases List.mem_cons.1 hx with rfl | hx
    · omega
    · have := hb x hx; omega

/-- A reply with headers, a known first parent, and either a stored height it
differs at or an anchor it contradicts is not dropped. -/
theorem readReply_not_drop {w : World} {s : Store} {as : List Anchor}
    {r : Reply} {start : Block} (hc : 0 < r.count)
    (hk : knownBlock w s as r.prevBlock = true)
    (hev : (∃ h, r.prev + 1 ≤ h ∧ h < r.prev + 1 + forkSpan s r ∧
              forkAt w s r h = some ()) ∨
           (∃ h a, r.prev + 1 ≤ h ∧ h < r.prev + 1 + r.count ∧
              contraAt w s as r h = some a)) :
    (readReply w s as r start).isDrop = false := by
  unfold readReply
  by_cases hm : w.same r.prevBlock start = true
  · simp only [hc, hm, ↓reduceDIte]; rfl
  · simp only [hc, hm, hk, ↓reduceDIte, Bool.false_eq_true]
    split
    · rfl
    · rename_i hfork
      split
      · split <;> rfl
      · rename_i hcontra
        exfalso
        rcases hev with ⟨h, h1, h2, hf⟩ | ⟨h, a, h1, h2, ha⟩
        · have := firstSome_none _ _ _ hfork h h1 h2
          rw [hf] at this; cases this
        · have := firstSome_none _ _ _ hcontra h h1 h2
          rw [ha] at this; cases this

/-- A reply that starts at the start is not dropped. -/
theorem readReply_match_not_drop {w : World} {s : Store} {as : List Anchor}
    {r : Reply} {start : Block} (hc : 0 < r.count)
    (hm : w.same r.prevBlock start = true) :
    (readReply w s as r start).isDrop = false := by
  unfold readReply
  simp only [hc, hm, ↓reduceDIte]; rfl

theorem honest_same_iff (w : World) (b : Block) :
    w.same ⟨.honest, b.h⟩ b = true ↔ w.onHonest b := by
  unfold World.same World.onHonest
  rw [World.canon_honest, beq_iff_eq]
  exact ⟨Eq.symm, Eq.symm⟩

theorem onHonest_zero (w : World) (br : Branch) : w.onHonest ⟨br, 0⟩ := by
  unfold World.onHonest World.canon
  cases hf : w.forkOf br with
  | none => cases br <;> simp [World.forkOf] at hf ⊢
  | some f => simp

/-- With distinct heights, the anchor recorded at a live anchor's height is
that anchor. -/
theorem anchorAt_unique {as : List Anchor} {c : Anchor} (hc : c ∈ as)
    (hl : c.rejected = false)
    (huniq : ∀ a ∈ as, ∀ b ∈ as, a.rejected = false → b.rejected = false →
      a.blk.h = b.blk.h → a = b) :
    anchorAt as c.blk.h = some c := by
  unfold anchorAt
  cases hf : as.find? (fun a => a.live && a.blk.h == c.blk.h) with
  | none =>
    rw [List.find?_eq_none] at hf
    have := hf c hc
    simp [Anchor.live, hl] at this
  | some x =>
    have hx := List.find?_some hf
    have hm := List.mem_of_find?_eq_some hf
    simp [Anchor.live] at hx
    rw [huniq x hm c hc hx.1 hl hx.2]

theorem reach_lt (b c cap n : Nat) (h1 : c ≤ b + cap) (h2 : c < n) :
    c < b + 1 + min cap (n - b) := by
  rcases Nat.le_total cap (n - b) with h | h
  · rw [Nat.min_eq_left h]; omega
  · rw [Nat.min_eq_right h]; omega

/-- An honest peer's answer to the shipped request is never dropped. -/
theorem honest_answer_never_dropped
    (w : World) (s : Store) (as : List Anchor) (start : Block) (n cap : Nat)
    (hcap : 0 < cap)
    (hstart : start = s.block s.tip ∨
      ∃ a ∈ as, a.rejected = false ∧ a.blk = start ∧ s.tip < start.h)
    (htop : ∀ a ∈ as, a.rejected = false → s.tip < a.blk.h →
      a.blk.h ≤ start.h)
    (hspace : ∀ a ∈ as, a.rejected = false → s.tip < a.blk.h →
      a.blk.h ≤ s.tip + cap ∨
      ∃ d ∈ as, d.rejected = false ∧ s.tip < d.blk.h ∧ d.blk.h < a.blk.h ∧
        a.blk.h ≤ d.blk.h + cap)
    (huniq : ∀ a ∈ as, ∀ b ∈ as, a.rejected = false → b.rejected = false →
      a.blk.h = b.blk.h → a = b)
    (hfew : (candidates as s.tip start.h).length ≤ maxLocatorAnchors)
    (hn : start.h < n) :
    (readReply w s as
      (honestReply w n cap (requestLocator s as start (denseHeights s.tip)))
      start).isDrop = false := by
  -- The locator and the honest peer's test of its blocks.
  have hst : s.tip ≤ start.h := by
    rcases hstart with rfl | ⟨_, _, _, _, h⟩
    · simp [Store.block]
    · omega
  generalize hloc : requestLocator s as start (denseHeights s.tip) = loc
  have hpw : loc.Pairwise (fun x y => y.h ≤ x.h) :=
    hloc ▸ locator_pairwise s as start hst
  have hmemL : ∀ x ∈ (buildLocator as s.tip start.h).anchors, x ∈ loc := by
    intro x hx; rw [← hloc]; unfold requestLocator; simp [hx]
  have hmemS : ∀ x, x.h ≤ s.tip → x = s.block x.h → x ≠ start → x ∈ loc := by
    intro x h1 h2 h3
    rw [← hloc]; unfold requestLocator
    apply List.mem_append_right
    exact mem_dense.2 ⟨h1, h2, h3⟩
  have hstartmem : start ∈ loc := by
    rw [← hloc]; unfold requestLocator; simp
  have hcases : ∀ x ∈ loc, x = start ∨
      x ∈ (buildLocator as s.tip start.h).anchors ∨
      (x.h ≤ s.tip ∧ x = s.block x.h ∧ x ≠ start) := by
    intro x hx
    rw [← hloc] at hx; unfold requestLocator at hx
    rcases List.mem_append.1 hx with hx | hx
    · rcases List.mem_cons.1 hx with h | h
      · exact Or.inl h
      · exact Or.inr (Or.inl h)
    · exact Or.inr (Or.inr (mem_dense.1 hx))
  -- Some block of the locator is on the honest chain: genesis.
  have hsome : ∃ x ∈ loc, isHonestTo w n x = true := by
    by_cases hg : s.block 0 = start
    · refine ⟨start, hstartmem, ?_⟩
      rw [← hg]; simp [isHonestTo, Store.block, onHonest_zero]
    · refine ⟨s.block 0, hmemS _ (by simp [Store.block]) rfl hg, ?_⟩
      simp [isHonestTo, Store.block, onHonest_zero]
  obtain ⟨b, hfind⟩ : ∃ b, loc.find? (isHonestTo w n) = some b := by
    cases hf : loc.find? (isHonestTo w n) with
    | some b => exact ⟨b, rfl⟩
    | none =>
      rw [List.find?_eq_none] at hf
      obtain ⟨x, hx, hp⟩ := hsome
      exact absurd hp (hf x hx)
  have hpb : isHonestTo w n b = true := List.find?_some hfind
  have hbmem : b ∈ loc := List.mem_of_find?_eq_some hfind
  have hmax := find?_max hpw hfind
  simp only [isHonestTo, Bool.and_eq_true, decide_eq_true_eq] at hpb
  have hbstart : b.h ≤ start.h := by
    rcases hcases b hbmem with rfl | hb | hb
    · exact Nat.le_refl _
    · have := (buildLocator as s.tip start.h).between b hb; omega
    · omega
  -- The honest answer: from b, as many headers as the cap and its tip allow.
  have hreply : honestReply w n cap loc = ⟨.honest, b.h, min cap (n - b.h)⟩ := by
    unfold honestReply
    have e : (loc.find? fun b => decide (w.onHonest b) && decide (b.h ≤ n)) =
        some b := hfind
    rw [e]
  rw [hreply]
  have hbn : b.h < n := by omega
  have hcount : 0 < min cap (n - b.h) :=
    Nat.lt_min.2 ⟨hcap, Nat.sub_pos_of_lt hbn⟩
  by_cases hsh : w.onHonest start
  · -- The start is honest, so the answer starts at it.
    have hbs : b = start := by
      rw [← hloc] at hfind; unfold requestLocator at hfind
      rw [List.cons_append, List.find?_cons] at hfind
      have : isHonestTo w n start = true := by
        simp only [isHonestTo, Bool.and_eq_true, decide_eq_true_eq]
        exact ⟨hsh, by omega⟩
      rw [this] at hfind
      simp only [Option.some.injEq] at hfind
      exact hfind.symm
    subst hbs
    exact readReply_match_not_drop hcount ((honest_same_iff w b).2 hsh)
  · have hbne : b ≠ start := by intro h; subst h; exact hsh hpb.1
    -- The answer starts at a block we know.
    have hk : knownBlock w s as (Reply.prevBlock ⟨.honest, b.h, min cap (n - b.h)⟩)
        = true := by
      unfold knownBlock Reply.prevBlock
      rcases hcases b hbmem with h | hb | hb
      · exact absurd h hbne
      · obtain ⟨a, ha, hl, hab⟩ := buildLocator_live hb
        apply Bool.or_eq_true_iff.2; right
        apply List.any_eq_true.2
        refine ⟨a, ha, ?_⟩
        simp only [Anchor.live, hl, Bool.not_false, Bool.true_and]
        rw [hab]
        have := (World.same_honest_iff w b).2 hpb.1
        simpa only [Reply.prevBlock] using this
      · apply Bool.or_eq_true_iff.2; left
        simp only [Bool.and_eq_true, decide_eq_true_eq]
        refine ⟨hb.1, ?_⟩
        rw [← hb.2.1]
        exact (World.same_honest_iff w b).2 hpb.1
    apply readReply_not_drop hcount hk
    by_cases hlow : b.h < s.tip
    · -- The store leaves the honest chain right above b: a fork.
      left
      refine ⟨b.h + 1, by simp, ?_, ?_⟩
      · have := hcount
        simp only [forkSpan]
        generalize min cap (n - b.h) = m at *
        omega
      · have hoff : ¬ w.onHonest (s.block (b.h + 1)) := by
          intro hon
          by_cases heq : s.block (b.h + 1) = start
          · rw [heq] at hon; exact hsh hon
          · have hm := hmemS (s.block (b.h + 1)) (by simp [Store.block]; omega)
              rfl heq
            have := hmax _ hm (by
              simp only [isHonestTo, Bool.and_eq_true, decide_eq_true_eq]
              exact ⟨hon, show b.h + 1 ≤ n by omega⟩)
            have : b.h + 1 ≤ b.h := this
            omega
        unfold forkAt
        have : w.same (s.block (b.h + 1)) (Reply.block ⟨.honest, b.h, min cap (n - b.h)⟩ (b.h + 1)) = false := by
          cases hs : w.same (s.block (b.h + 1)) ⟨.honest, b.h + 1⟩ with
          | false => simpa [Reply.block] using hs
          | true =>
            exact absurd ((World.same_honest_iff w (s.block (b.h + 1))).1
              (by simpa [Store.block] using hs)) hoff
        simp [this]
    · -- b is at or above the tip: the lowest anchor above it is off the
      -- honest chain and within the answer.
      right
      have hstartA : ∃ a0 ∈ as, a0.rejected = false ∧ a0.blk = start ∧
          s.tip < start.h := by
        rcases hstart with h | h
        · exfalso
          rcases hcases b hbmem with h' | hb | hb
          · exact hbne h'
          · have := (buildLocator as s.tip start.h).between b hb
            rw [h] at this; simp [Store.block] at this; omega
          · apply hb.2.2; rw [hb.2.1, h]; simp [Store.block]; omega
        · exact h
      obtain ⟨a0, ha0, hl0, hab0, hup⟩ := hstartA
      have hblt : b.h < start.h := by
        rcases hcases b hbmem with h' | hb | hb
        · exact absurd h' hbne
        · exact ((buildLocator as s.tip start.h).between b hb).2
        · omega
      obtain ⟨c, hc, ⟨hlc, hcb⟩, hmin⟩ := exists_lowest
        (fun a => a.rejected = false ∧ b.h < a.blk.h) as
        ⟨a0, ha0, hl0, by rw [hab0]; exact hblt⟩
      have hctop := htop c hc hlc (by omega)
      have hcoff : ¬ w.onHonest c.blk := by
        intro hon
        by_cases hcs : c.blk.h = start.h
        · have := huniq c hc a0 ha0 hlc hl0 (by rw [hab0]; exact hcs)
          subst this
          rw [hab0] at hon; exact hsh hon
        · have hcl := buildLocator_complete hfew hc hlc (by omega) (by omega)
          have := hmax c.blk (hmemL _ hcl)
            (by
              simp only [isHonestTo, Bool.and_eq_true, decide_eq_true_eq]
              exact ⟨hon, by omega⟩)
          omega
      have hreach : c.blk.h ≤ b.h + cap := by
        rcases hspace c hc hlc (by omega) with h | ⟨d, hd, hld, _, hdc, hcd⟩
        · omega
        · by_cases hdb : b.h < d.blk.h
          · have := hmin d hd ⟨hld, hdb⟩; omega
          · omega
      refine ⟨c.blk.h, c, show b.h + 1 ≤ c.blk.h by omega,
        show c.blk.h < b.h + 1 + min cap (n - b.h) from
          reach_lt b.h c.blk.h cap n hreach (by omega), ?_⟩
      unfold contraAt
      have htc : s.tip < c.blk.h := by omega
      simp only [htc, ↓reduceIte]
      rw [anchorAt_unique hc hlc huniq]
      have : w.same c.blk (Reply.block ⟨.honest, b.h, min cap (n - b.h)⟩ c.blk.h) = false := by
        cases hs : w.same c.blk ⟨.honest, c.blk.h⟩ with
        | false => simpa [Reply.block] using hs
        | true => exact absurd ((World.same_honest_iff w c.blk).1 hs) hcoff
      simp [this]

end ForkSelect
