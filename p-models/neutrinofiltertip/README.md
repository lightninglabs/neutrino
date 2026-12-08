# Uncheckpointed Filter Header Model

This model covers how `getUncheckpointedCFHeaders` in `filter_sync.go` decides
to write filter headers above the last checkpoint. Nothing checks those headers
after they're written, so the decision is the only thing standing between a
reply and the filter tip.

`src/filter_tip.p` holds the rule as pure functions that mirror the Go code:
`TipQuorum` is `cfHeaderQuorum` with the peers it carries across rounds, and
`ResolveTip` stands in for `resolveCFHeaderMismatches`, where the block decides
between replies that disagree. `test/filter_tip_explore.p` runs rounds for one
new block and lets the checker choose what each peer does in each round:
answer, stay silent, disconnect, reconnect on a new connection within the
round, or connect late and answer. Honest peers serve the honest header and
their faults draw on a budget, while byzantine peers can do any of those
things in every round.

The `FilterTipSafety` monitor fails if a written header isn't the honest one or
an honest peer is banned. The explorer fails a schedule that hasn't written
after `ExploreMaxRounds`, which is liveness while the honest peers are a
majority.

## Test cases

| Test case | Rule | Expected |
|-----------|------|----------|
| `tcFilterTipQuorum2v1` | shipped rule, two honest peers and one byzantine | no bug |
| `tcFilterTipQuorum3v2` | shipped rule, three honest and two byzantine | no bug |
| `tcFilterTipAnyReply` | write whatever the replies agree on | forged write |
| `tcFilterTipNoHold` | quorum per round, peers that left forgotten | forged write |
| `tcFilterTipForgetDropped` | shipped rule, peers dropped during mismatch resolution forgotten | forged write |
| `tcFilterTipNoRenew` | shipped rule, a peer that leaves again keeps its first deadline | forged write |
| `tcFilterTipLag` | shipped rule, honest peers may lack the block | forged write |

The last five run rules we know fall short, so the suite shows the model can
tell each part of the shipped rule apart from its absence. `tcFilterTipLag` is
the limit the quorum doesn't close: if no honest peer has the block yet when we
ask, the only peers able to answer are the ones that aren't honest.

## Assumption

An honest peer that disconnects is back and answering within
`ExploreMaxDown` rounds, which is below `ExploreHoldRounds`, the model's
`cfHeaderQuorumHold`. In production that holds while honest peers that drop are
redialed or replaced within 30 seconds.

Two earlier versions of the rule failed here before the Go code changed. One
held the number a failed round needed rather than the peers that left, which
let quiet peers meet a quorum sized without them. The other also measured the
hold from the round that set it, which let honest peers that left in turns all
be gone when it lapsed.

## Run

```shell
./p-models/scripts/check.sh
```
