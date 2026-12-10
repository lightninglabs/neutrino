# Formal models of header sync fork selection

This directory holds two models of how `headersync` reads a discovery or range
reply that does not start at its request's start hash. They follow the P model
in `p-models/neutrinoforkselect`, which runs a bounded random search, and aim
for stronger guarantees:

- `tla/` is a PlusCal model that TLC checks exhaustively for a small chain.
  The peers and the driver run as concurrent processes over FIFO connections,
  so every interleaving of late replies, reorgs, commits, timeouts and
  byzantine plants is covered, not a sample of them.
- `lean/` is a Lean 4 model whose verdict type cannot represent a dispute or a
  fork without its evidence, with proofs of the properties the design rests
  on. It also emits the test vectors that `headersync`'s
  `TestForkSelectVectors` replays against the Go code.

Run both with `formal/check.sh`, or `p-models/scripts/check-formal.sh`.

## What is modeled

A block is a branch and a height. The honest branch is the chain every honest
peer serves. The stored tip can start on an orphaned branch, and a byzantine
peer can name anchors on a bogus branch. Each model mirrors these Go functions:

| Model | Go |
| --- | --- |
| `Locator`, `buildLocator`, `requestLocator` | `Driver.anchorLocator`, `blockManager.headerRequestLocator` |
| `MkReq`, `honestReply` | what btcd and Bitcoin Core send for a `getheaders` |
| `Known`, `knownBlock` | `Driver.knownHeight` |
| `Forks`, `relation` | `Driver.replyAgainstStore` |
| `Contradicted`, `contradicted` | `Driver.contradictedAnchor` |
| `Verdict`, `readReply` | `Driver.handleUnmatchedAnchor`, `Driver.handleUnmatchedRange` |
| `RejectFrom` | `Driver.rejectAnchorsFrom`, `Session.discardInvalidated` |
| `ChainStore` reorg step | `Driver.handleReorgCommitted`, `Session.DropAnchorsFrom` |

Real peers answer `getheaders` from the first locator hash on their active
chain, or from genesis, with at most `Cap` headers. Production's cap is 2,000;
the models use 2.

## The TLA+ model

`tla/ForkSelect.tla` has these processes:

- `HonestPeer`: answers each request with the honest headers after the first
  locator block on the honest chain.
- `ByzPeer`: stays silent, answers honestly, or, up to `MaxPlants` times,
  names a bogus anchor `Cap` blocks above a discovery start, which can stack
  one bogus anchor on another.
- `Driver`, one per peer: sends the peer a request when it has none, and reads
  each reply against the peer's tracked request. A reply to an earlier request
  that the driver dropped, by a commit, a rejection or a reorg, is read against
  the current one, or absorbed when it was marked stale, or else goes to the
  tip path, which punishes a peer whose headers do not connect to the store.
- `Timer`: times out a request whose answer is no longer on the wire, which
  for an honest peer means its answer was read and dropped.
- `ChainStore`: commits staged ranges up to the lowest honest anchor, and
  judges fork replies by work, reorging when the branch has more.

Properties:

- `NoHonestPunished`: no honest peer is quarantined, disconnected or dropped
  by the serial path. This covers a late honest reply to an earlier request, a
  reply from before a reorg, and a reply to a request whose anchor was
  rejected while it was in flight.
- `NoHonestAnchorRejected`: no honest anchor is ever rejected.
- `ForkOnlyOffHonest`: a fork verdict only happens while the stored tip is off
  the honest chain.
- `Liveness`: `<>Synced`, the store reaches the honest tip, under fairness for
  the honest side only (`LiveSpec`): the byzantine peer and the timers may
  stall forever.

`Rule` selects the design. `tla/check.sh` translates the PlusCal, fails if the
committed translation is stale, and runs TLC on each config:

| Config | Design | Expected |
| --- | --- | --- |
| `Fixed` | shipped, honest or orphaned tip, checkpoint below the fork, two stacked bogus plants | no violation |
| `FixedLive` | the same, liveness | no violation |
| `FixedLate` | shipped, two honest peers, late replies from commits and reorgs | no violation |
| `FixedRanges` | shipped, range leases from any boundary as well as discovery | no violation |
| `Master` | faf5718, orphaned tip | stalls (liveness) |
| `FullLocatorDrop` | full locator, unmatched replies dropped | stalls (liveness) |
| `MasterBogus` | faf5718, bogus anchor | stalls (liveness) |
| `NoAnchorLocator` | no anchors in the locator | stalls (liveness) |
| `StartOnlyDispute` | checks only the header at the start height | stalls (liveness) |
| `NoDisputeCheck` | any reply from below the start counts against it | rejects an honest anchor |
| `AllAnchorLocator` | names anchors at or below the tip (checkpoints) | stalls (liveness) |
| `NoStaleOnReject` | before 45a8843: rejection drops requests without a stale mark | punishes an honest peer |
| `FindingOrphanExtension` | shipped; a peer extends the orphaned tip | punishes an honest peer |
| `FindingOrphanAnchor` | shipped; an orphan-branch anchor above the stored tip | punishes an honest peer |
| `FindingStaleSlot` | shipped; two late replies to dropped requests | punishes an honest peer |
| `FindingLongOrphan` | shipped; orphaned branch at least `Cap` long | stalls (liveness) |
| `FindingStopReject` | shipped; ranges with two stacked bogus anchors | punishes an honest peer |
| `StopRejectsFrom` | the same, with finding 4's fix | no violation |

The first six broken designs are the P model's test cases, and fail the same
way. `AllAnchorLocator` and `NoStaleOnReject` cover two more claims of the PR.
`StopRejectsFrom` is a candidate fix for finding 4.
The `Finding` configs are places where the shipped Go code and the model's
properties disagree; see the findings below. The `Fixed` configs scope them
out with `ByzOnOrphan = FALSE`, no `OrphanAnchors`, `DispatchWhileStale =
FALSE`, an orphaned branch shorter than `Cap`, and, in `FixedRanges`, one
bogus anchor rather than two stacked.

A run on an 8-core laptop, with TLC 2.19 (the counts for a violation are the
states found when TLC stopped, and vary with the worker count):

```
ok    Fixed                         51655 states     8s  no violation
ok    FixedLive                     51655 states   290s  no violation
ok    FixedLate                      1207 states    32s  no violation
ok    FixedRanges                  182823 states   869s  no violation
ok    Master                            8 states     3s  found: Temporal properties were violated
ok    FullLocatorDrop                   8 states     4s  found: Temporal properties were violated
ok    MasterBogus                    3212 states     7s  found: Temporal properties were violated
ok    NoAnchorLocator               13977 states    69s  found: Temporal properties were violated
ok    StartOnlyDispute               7976 states    68s  found: Temporal properties were violated
ok    NoDisputeCheck                  381 states     4s  found: Invariant NoHonestAnchorRejected is violated
ok    AllAnchorLocator                  8 states     5s  found: Temporal properties were violated
ok    NoStaleOnReject                9833 states     6s  found: Invariant NoHonestPunished is violated
ok    FindingOrphanExtension         5171 states     6s  found: Invariant NoHonestPunished is violated
ok    FindingOrphanAnchor             220 states     4s  found: Invariant NoHonestPunished is violated
ok    FindingStaleSlot              40978 states     7s  found: Invariant NoHonestPunished is violated
ok    FindingLongOrphan                12 states     5s  found: Temporal properties were violated
ok    FindingStopReject             37628 states     7s  found: Invariant NoHonestPunished is violated
ok    StopRejectsFrom              380300 states    15s  no violation
```

The two liveness checks of the shipped design take most of the time. Pass
config names to `check.sh` to run a subset, for example
`formal/tla/check.sh Fixed NoDisputeCheck`.

### Abstractions

- Commits are abstract: the stored chain extends to the lowest honest anchor
  above it. A bogus anchor's range never commits and is never rejected at
  commit, which is the strongest byzantine peer: one whose headers pass
  validation, or whose staged range sits behind a slow commit.
- A byzantine peer names bogus anchors only at heights with no anchor, and
  does not send replies crafted to contradict honest anchors. Go rejects an
  anchor any reply contradicts, and rejects the recorded anchor on a conflict,
  without punishing either side, by design (`conflictAnchor`); that is a
  bounded liveness cost outside this model.
- An honest discovery match that names a height holding another untrusted
  anchor replaces it, standing for Go's conflict rejection followed by the
  replanned span's honest answer.
- Work is height: every block has the same difficulty.
- The stored locator is Go's `blockLocatorFromHash`, dense for its first ten
  steps. The model's chains never leave the dense stretch.

## The Lean model

`lean/` is a Lake project with no dependencies beyond Lean's core library.

- `ForkSelect/Basic.lean`: blocks, branches and the chain geometry.
- `ForkSelect/Reply.lean`: `knownBlock`, `relation` and `contradicted`, and
  `Verdict`, whose `fork` case carries a stored height at or below the tip
  that the reply differs at, and whose `dispute` case carries a live,
  untrusted anchor above the tip, inside the reply's span, that the reply
  holds a different header than. `readReply` builds one.
- `ForkSelect/Locator.lean`: `AnchorLocator tip start`, a list of anchors
  with the proof that each lies strictly between the tip and the start, that
  they run newest first, and that there are at most eight. `buildLocator`
  builds one.
- `ForkSelect/Theorems.lean` and `ForkSelect/Liveness.lean`: the proofs.

Theorems:

- `honest_reply_never_disputes_honest_anchor`: the anchor a dispute on an
  honest reply rejects is off the honest chain. It holds for any request the
  reply is read against, so it covers late replies.
- `honest_reply_never_blamed`: an honest reply never gets its sender rejected
  for contradicting a trusted anchor, while trusted anchors are honest.
- `fork_implies_tip_off_honest`: a fork verdict on an honest reply means the
  stored tip is off the honest chain.
- `dispute_above_tip`: a dispute only names an anchor above the stored tip.
- `locator_between`, `locator_skips_tip_and_below`, `buildLocator_live`,
  `buildLocator_complete`: the locator invariant, and that it names every live
  anchor in range while there are at most eight.
- `honest_answer_never_dropped`: an honest peer's answer to the shipped
  request is never dropped. It matches the start, forks the store, or
  contradicts an anchor above the tip, whenever the start is the stored tip
  or the highest live anchor, the anchors lie within `Cap` of the boundary
  below them, the live anchors have distinct heights, there are at most eight
  of them, and the peer's tip is above the start. This is the step that makes
  every earlier design stall, proved for all chain lengths and caps.

`lake exe forkselect-vectors` prints the vectors: for each of twelve stored
chains and anchor sets, every reply on each branch around the store read
against each request start, with the relation, the contradicted anchor and
the verdict the model computes, and the locator for every start height.
`formal/gen-vectors.sh` writes them to
`headersync/testdata/fork_select_vectors.json`, and `TestForkSelectVectors`
checks the real `replyAgainstStore`, `contradictedAnchor` and `anchorLocator`
against each one.

## Findings

Each finding is a TLC counterexample against the shipped design. The first
two and the fourth punish an honest peer; the third stops sync.

1. **An anchor above an orphaned tip outlives the reorg, and the honest
   answer to its request is dropped** (`FindingOrphanExtension`,
   `FindingOrphanAnchor`). The stored tip is orphan 4 of a fork at 3. A peer
   names an anchor above it, either a byzantine peer extending the orphaned
   branch or an honest peer still on it, or a node that was mid-sync on that
   branch. Discovery from that anchor goes to an honest peer, whose answer
   starts at the fork point: honest 4 and 5. Before it lands, the store
   reorgs to honest 5. `AdvanceCommittedTip` keeps every anchor when the tip
   rises, and `DropAnchorsFrom` only drops requests that start at the old
   tip's hash, so the request stays tracked. The answer now lies wholly at or
   below the new tip: `replyAgainstStore` finds no fork and
   `contradictedAnchor` skips heights at or below the tip, so
   `handleUnmatchedAnchor` drops it. The request then times out and the
   honest peer is quarantined and disconnected. A Go test of this exact case
   (store honest 5, anchor orphan 6, request tracked from it, reply of honest
   4 and 5) shows `handleAnchorHeaders` returning no effects and the request
   still active. One fix: on a reorg, discard the anchors and requests above
   the fork point that the new tip does not connect to.

2. **One stale slot per peer** (`FindingStaleSlot`). `Session` holds one
   `StaleRequest` per peer. If two requests to the same peer are dropped
   before either answer lands (say a rejection, then a commit that prunes the
   replacement), the first late answer clears the slot and the second goes to
   the tip path, where headers from an anchor above the tip do not connect.
   In Go this punishes the peer only if it holds the serial lease or sync is current, so the
   harm is smaller than in the model, which assumes the worst case. The
   `Fixed` configs scope this out by not dispatching to a peer while its
   stale slot is full.

3. **An orphaned branch at least as long as the header cap never reorgs**
   (`FindingLongOrphan`). An honest answer from the fork point carries at
   most `Cap` headers, so when the orphaned branch is `Cap` or more blocks
   past the fork, the honest branch in the reply never has more work.
   `handleReorgCommitted` disconnects the honest peer on `ReorgLessWork` and
   does nothing on a tie, and the next request asks the same question. With
   production's cap of 2,000 this needs an orphaned branch of 2,000 blocks,
   which is out of reach in practice. The serial path before this series
   likely has the same limit; that was not checked. A related gap: past the store locator's first ten
   steps, its spacing doubles and exceeds 2,000 at depths of about 2,057 to
   2,104 and 4,105 to 6,200 blocks below the tip, so an honest answer may not
   reach the fork point at all there.

4. **A contradicted range stop rejects only that anchor, and the bogus
   anchor stacked on it is stranded** (`FindingStopReject`). With the stored
   tip at honest 3, a byzantine peer names bogus 5, then bogus 7 from it. A
   range from 3 to bogus 5 goes to an honest peer, whose headers end at
   honest 5. `handleRangeHeaders` sees the stop contradicted and calls
   `rejectUntrustedAnchor`, which rejects bogus 5 alone (`RejectAnchor`).
   Bogus 7 stays live, now more than `Cap` above the tip with nothing in
   between. Discovery from it gets an honest answer of 4 and 5, which reaches
   no live anchor above the tip, so it is dropped and the request times out
   on the honest peer. The vector case "stacked bogus anchors with a rejected
   one", start bogus 8, honest reply from 4 with two headers, shows Go's
   `handleUnmatchedAnchor` dropping it. The discovery path already rejects
   through `rejectAnchorsFrom`; doing the same for a contradicted stop
   (`Rule = "StopRejectsFrom"`) passes every invariant over 380,300 states.
