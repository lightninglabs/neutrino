/-
The locator of a discovery or range request.

`buildLocator` is `Driver.anchorLocator` in headersync/driver_discovery.go:
the live anchors strictly between the stored tip and the start, newest first,
at most `maxLocatorAnchors` of them. Its result is an `AnchorLocator`, a type
whose values carry the proof of that invariant, so code that holds one cannot
name a checkpoint at or below the tip, or the start itself.

`requestLocator` is `blockManager.headerRequestLocator`: the start, then those
anchors, then the stored chain's block locator without the start.
-/
import ForkSelect.Reply

namespace ForkSelect

/-- maxLocatorAnchors is Go's `maxLocatorAnchors`. -/
def maxLocatorAnchors : Nat := 8

/-- AnchorLocator holds the anchors a request names after its start, with the
proof that each lies strictly between the stored tip and the start, that they
run newest first, and that there are at most `maxLocatorAnchors`. -/
structure AnchorLocator (tip start : Nat) where
  anchors : List Block
  between : ∀ b ∈ anchors, tip < b.h ∧ b.h < start
  newestFirst : anchors.Pairwise (fun a b => b.h ≤ a.h)
  bounded : anchors.length ≤ maxLocatorAnchors

/-- candidates are the live anchors strictly between the tip and the start. -/
def candidates (as : List Anchor) (tip start : Nat) : List Block :=
  (as.filter (fun a => a.live && decide (tip < a.blk.h) &&
    decide (a.blk.h < start))).map (·.blk)

theorem mem_candidates {as : List Anchor} {tip start : Nat} {b : Block}
    (hb : b ∈ candidates as tip start) :
    ∃ a ∈ as, a.rejected = false ∧ a.blk = b ∧ tip < b.h ∧ b.h < start := by
  unfold candidates at hb
  simp only [List.mem_map, List.mem_filter] at hb
  obtain ⟨a, ⟨ha, hp⟩, rfl⟩ := hb
  simp [Anchor.live] at hp
  exact ⟨a, ha, hp.1.1, rfl, hp.1.2, hp.2⟩

/-- newer orders blocks by height, highest first. -/
def newer (a b : Block) : Bool := decide (b.h ≤ a.h)

/-- buildLocator is `anchorLocator`. -/
def buildLocator (as : List Anchor) (tip start : Nat) : AnchorLocator tip start :=
  let sorted := (candidates as tip start).mergeSort newer
  { anchors := sorted.take maxLocatorAnchors
    between := by
      intro b hb
      have hs : b ∈ sorted := List.mem_of_mem_take hb
      have hc : b ∈ candidates as tip start := (List.mem_mergeSort).1 hs
      obtain ⟨_, _, _, _, h1, h2⟩ := mem_candidates hc
      exact ⟨h1, h2⟩
    newestFirst := by
      have hsort : sorted.Pairwise (fun a b => newer a b = true) :=
        List.pairwise_mergeSort
          (by intro a b c h1 h2; simp [newer] at *; omega)
          (by intro a b; simp only [newer, Bool.or_eq_true, decide_eq_true_eq]; omega) _
      have := hsort.sublist (List.take_sublist maxLocatorAnchors sorted)
      exact this.imp (by intro a b h; simpa [newer] using h)
    bounded := List.length_take_le _ _ }

/-- The locator names only live anchors. -/
theorem buildLocator_live {as : List Anchor} {tip start : Nat} {b : Block}
    (hb : b ∈ (buildLocator as tip start).anchors) :
    ∃ a ∈ as, a.rejected = false ∧ a.blk = b := by
  have hs := List.mem_of_mem_take hb
  obtain ⟨a, ha, hr, hab, _, _⟩ := mem_candidates ((List.mem_mergeSort).1 hs)
  exact ⟨a, ha, hr, hab⟩

/-- When there are at most `maxLocatorAnchors` candidates, the locator names
every live anchor strictly between the tip and the start. -/
theorem buildLocator_complete {as : List Anchor} {tip start : Nat} {a : Anchor}
    (hlen : (candidates as tip start).length ≤ maxLocatorAnchors)
    (ha : a ∈ as) (hl : a.rejected = false) (h1 : tip < a.blk.h)
    (h2 : a.blk.h < start) :
    a.blk ∈ (buildLocator as tip start).anchors := by
  show a.blk ∈ ((candidates as tip start).mergeSort newer).take maxLocatorAnchors
  rw [List.take_of_length_le (by rw [List.length_mergeSort]; exact hlen)]
  apply (List.mem_mergeSort).2
  unfold candidates
  simp only [List.mem_map, List.mem_filter]
  exact ⟨a, ⟨ha, by simp [Anchor.live, hl, h1, h2]⟩, rfl⟩

/-- storedHeights is the block locator the header store builds from its tip
(`blockLocatorFromHash`): the tip, then one block apart for the first
`dense` steps, then twice as far each step, down to genesis. -/
def storedHeights (dense : Nat) (tip : Nat) : List Nat :=
  tip :: go tip 1 1 (tip + 1)
where
  go (h dec len : Nat) : Nat → List Nat
    | 0 => []
    | fuel + 1 =>
      if h = 0 then []
      else
        let d := if len > dense then dec * 2 else dec
        let nh := if d > h then 0 else h - d
        nh :: go nh d (len + 1) fuel

/-- goDense is the store's locator in the model's small chains, where it never
leaves its dense stretch: every height from the tip down. -/
def denseHeights (tip : Nat) : List Nat := (List.range (tip + 1)).reverse

/-- requestLocator is `headerRequestLocator`: the start, the anchors between
the tip and the start, then the stored locator without the start. -/
def requestLocator (s : Store) (as : List Anchor) (start : Block)
    (stored : List Nat) : List Block :=
  start :: (buildLocator as s.tip start.h).anchors ++
    ((stored.map s.block).filter (· ≠ start))

/-- honestReply is what btcd and Bitcoin Core send for a getheaders: the
headers after the first locator block on their chain, or after genesis, up to
`cap` of them and no further than their tip `n`. -/
def honestReply (w : World) (n cap : Nat) (loc : List Block) : Reply :=
  let prev := match loc.find? (fun b => decide (w.onHonest b) && decide (b.h ≤ n)) with
    | some b => b.h
    | none => 0
  ⟨.honest, prev, min cap (n - prev)⟩

end ForkSelect
