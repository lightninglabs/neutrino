/-
forkselect-vectors prints the test vectors that headersync's Go tests replay
against `replyAgainstStore`, `contradictedAnchor` and `anchorLocator`.

Each vector gives a chain geometry, a stored chain, the recorded anchors, a
reply and the start of the request it is read against, and what the Lean
model computes for them: the relation to the store, the contradicted anchor,
the verdict, and the anchors the locator names for the start.
-/
import ForkSelect

open ForkSelect

def branchName : Branch → String
  | .honest => "honest"
  | .orphan => "orphan"
  | .bogus => "bogus"

def jsonBool (b : Bool) : String := if b then "true" else "false"

def jsonBlock (b : Block) : String :=
  s!"\{\"branch\": \"{branchName b.br}\", \"height\": {b.h}}"

def jsonList (xs : List String) : String :=
  "[" ++ ", ".intercalate xs ++ "]"

def jsonAnchor (a : Anchor) : String :=
  s!"\{\"branch\": \"{branchName a.blk.br}\", \"height\": {a.blk.h}, " ++
    s!"\"trusted\": {jsonBool a.trusted}, \"rejected\": {jsonBool a.rejected}}"

def jsonRelation (rel : Relation) : String :=
  s!"\{\"connects\": {jsonBool rel.connects}, " ++
    s!"\"prev_height\": {rel.prevHeight}, \"forks\": {jsonBool rel.forks}, " ++
    s!"\"fork_height\": {rel.forkHeight}, \"tip_height\": {rel.tipHeight}}"

def jsonOptHeight : Option Anchor → String
  | some a => toString a.blk.h
  | none => "null"

/-- Scenario is one stored chain with its anchors. -/
structure Scenario where
  name : String
  world : World
  store : Store
  anchors : List Anchor

def anc (br : Branch) (h : Nat) (trusted := false) (rejected := false) : Anchor :=
  ⟨⟨br, h⟩, trusted, rejected⟩

/-- scenarios are the stored chains and anchors the vectors cover: an honest
tip with honest, bogus and stacked bogus anchors above it, an orphaned tip
with a checkpoint below the fork and anchors above it, a tip a reorg moved
to the honest chain, and rejected and trusted anchors.

Every scenario is a state the shipped driver can reach.  A contradicted range
stop rejects the anchors stacked on it too (rejectAnchorAndAbove), so a
rejected anchor never sits below a live untrusted one.  A winning reorg
rewinds to the fork first, which deletes the anchors above it and re-adds the
fork as a trusted anchor, so no orphan anchor survives it. -/
def scenarios : List Scenario :=
  let w : World := ⟨3, 5⟩
  let wLow : World := ⟨3, 2⟩
  [ ⟨"honest tip, no anchors", w, ⟨.honest, 4⟩, [anc .honest 1 true]⟩,
    ⟨"honest tip, honest anchors", w, ⟨.honest, 4⟩,
      [anc .honest 1 true, anc .honest 6, anc .honest 8]⟩,
    ⟨"honest tip, bogus anchor", w, ⟨.honest, 4⟩,
      [anc .honest 1 true, anc .bogus 6]⟩,
    ⟨"honest tip, honest then bogus anchor", w, ⟨.honest, 4⟩,
      [anc .honest 6, anc .bogus 8]⟩,
    ⟨"honest tip, stacked bogus anchors", wLow, ⟨.honest, 4⟩,
      [anc .bogus 6, anc .bogus 8]⟩,
    ⟨"honest tip, stacked bogus anchors after a stop rejection", wLow,
      ⟨.honest, 4⟩,
      [anc .bogus 6 (rejected := true), anc .bogus 8 (rejected := true)]⟩,
    ⟨"honest tip, trusted bogus anchor", w, ⟨.honest, 4⟩,
      [anc .bogus 6 true]⟩,
    ⟨"orphaned tip, checkpoint below the fork", w, ⟨.orphan, 5⟩,
      [anc .honest 1 true, anc .orphan 5 true]⟩,
    ⟨"orphaned tip, orphan anchor above", w, ⟨.orphan, 5⟩,
      [anc .honest 1 true, anc .orphan 7]⟩,
    ⟨"orphaned tip, bogus anchor above", wLow, ⟨.orphan, 4⟩,
      [anc .bogus 6]⟩,
    ⟨"reorged tip, rewound to the fork", w, ⟨.honest, 6⟩,
      [anc .honest 1 true, anc .honest 3 true]⟩,
    ⟨"reorged tip, honest anchor above it", w, ⟨.honest, 5⟩,
      [anc .honest 1 true, anc .honest 3 true, anc .honest 7]⟩ ]

/-- starts are the request starts a scenario's requests can have: the stored
tip and each live anchor above it. -/
def starts (sc : Scenario) : List Block :=
  sc.store.block sc.store.tip ::
    (sc.anchors.filter (fun a => a.live && decide (sc.store.tip < a.blk.h))).map (·.blk)

/-- replies are the replies each start is read against: honest ones from every
height near the store, and orphan and bogus ones around their forks. -/
def replies (sc : Scenario) : List Reply :=
  let top := sc.store.tip + 5
  let honest := (List.range (top + 1)).flatMap fun p =>
    [1, 2, 4].map fun c => (⟨.honest, p, c⟩ : Reply)
  let empty : List Reply := [⟨.honest, sc.store.tip, 0⟩]
  let others := [Branch.orphan, Branch.bogus].flatMap fun br =>
    (List.range (top + 1)).filterMap fun p =>
      if p + 2 ≤ top then some (⟨br, p, 2⟩ : Reply) else none
  empty ++ honest ++ others

def case (sc : Scenario) (start : Block) (r : Reply) : String :=
  let w := sc.world
  let s := sc.store
  let as := sc.anchors
  let v := readReply w s as r start
  "{" ++ ", ".intercalate [
    s!"\"reply\": \{\"branch\": \"{branchName r.br}\", \"prev\": {r.prev}, \"count\": {r.count}}",
    s!"\"start\": {jsonBlock start}",
    s!"\"relation\": {jsonRelation (relation w s as r)}",
    s!"\"contradicted\": {jsonOptHeight (contradicted w s as r)}",
    s!"\"verdict\": \"{v.kind}\""
  ] ++ "}"

/-- locatorCase is the locator a request from a start at `height` names. The
locator depends on the start's height alone, so every height up to past the
highest anchor gets one. -/
def locatorCase (sc : Scenario) (height : Nat) : String :=
  let loc := (buildLocator sc.anchors sc.store.tip height).anchors
  s!"\{\"start_height\": {height}, \"anchors\": {jsonList (loc.map jsonBlock)}}"

def locatorHeights (sc : Scenario) : List Nat :=
  List.range (sc.store.tip + 7)

def scenarioJson (sc : Scenario) : String :=
  let cases := (starts sc).flatMap fun st => (replies sc).map fun r => case sc st r
  "    {" ++ ", ".intercalate [
    s!"\"name\": \"{sc.name}\"",
    s!"\"fork_orphan\": {sc.world.forkO}",
    s!"\"fork_bogus\": {sc.world.forkB}",
    s!"\"store\": {jsonBlock (sc.store.block sc.store.tip)}",
    s!"\"anchors\": {jsonList (sc.anchors.map jsonAnchor)}",
    s!"\"locators\": {jsonList ((locatorHeights sc).map (locatorCase sc))}",
    "\"cases\": [\n      " ++ ",\n      ".intercalate cases ++ "\n    ]"
  ] ++ "}"

def main : IO Unit := do
  IO.println "{\"scenarios\": ["
  IO.println (",\n".intercalate (scenarios.map scenarioJson))
  IO.println "]}"
