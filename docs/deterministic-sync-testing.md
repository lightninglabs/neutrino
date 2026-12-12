# Deterministic Sync Testing

Header sync is tested at four layers. Each catches a different class of bug,
and a pass at one layer does not imply a pass at another. This document
describes the header-sync deterministic simulation test (DST) in detail, and
the layers around it briefly. It reflects the harness at PR #415. For the
production code under test, see
[sync-architecture.md](sync-architecture.md).

| Layer | What runs for real | What is abstract | Entry point |
| --- | --- | --- | --- |
| P models | Nothing from Go; a model of the scheduler | Header contents, validation, storage | `p-models/scripts/check.sh` |
| FSM property test | `headersync.HeaderSyncFSM` | Actors, peers, blockManager, stores | `TestHeaderSyncFSMProperties` |
| Header-sync DST | blockManager message handling, headersync manager and peers, the querysync dispatch actor, production timers, contextual validation | Network (scripted peers), stores (in memory), time (virtual) | `TestHeaderTransportDST`, `TestHeaderTransportDSTSwarm` |
| Store tests | The SQL and flat-file stores | Everything above the store interface | `go test ./headerfs/... ./sqldb/...` |

## Run and replay

```sh
# Fixed corpus and every regression seed, each run twice for determinism.
go test . -run '^TestHeaderTransportDST$' -count=1

# A reproducible swarm campaign. -dst.seed picks the generator, -dst.swarm
# the number of seeds. A failure prints the seed and the run count.
go test . -run '^TestHeaderTransportDSTSwarm$' -dst.swarm=50000 -dst.seed=7

# Replay one seed, with block manager logs.
go test . -run '^TestHeaderTransportDSTReplay$' -dst.replay=<hex> -dst.log

# Coverage-guided fuzzing over the same runner.
go test . -run '^$' -fuzz '^FuzzHeaderTransportDST$' -fuzztime=10m

# Fixed scenarios, the exhaustive story test, and the FSM property test.
go test . -run '^TestHeaderTransport|^TestHeaderSyncDSTExhaustive$'
go test ./headersync/... ./querysync/... -count=1
```

`FuzzHeaderTransportDST` writes a failing input under
`testdata/fuzz/FuzzHeaderTransportDST`; replay it with
`go test . -run 'FuzzHeaderTransportDST/<file>'`. The fuzz body runs every
input once, and runs one input in sixteen a second time to compare the two
runs. `TestHeaderTransportDST` always runs each seed twice.

The `dst-nightly` workflow fuzzes for 20 minutes with a cached corpus, and
runs four swarm campaigns of 200,000 seeds each under a 40-minute timeout.
Each campaign's generator seed is `run_number * 16 + n` for `n` in 1 to 4, so
consecutive nights explore different seeds and any failure is reproducible
from the run number. The same workflow runs the P checker.

## Chain-store DST

`chain_store_dst_test.go` runs the real chain-store actor, the block handler actor and
the `cfHeaderSync` loop through `blockManager.Start` in a synctest bubble.
Unlike the header-sync DST, no handler is driven by the runner. The harness
supplies a scripted header peer, a scripted cfheaders responder, a notification consumer
that can stall, and fault wrappers on both stores. Every store operation takes
virtual time, so a rollback and a filter batch commit can overlap.

After every event the oracle checks, against the durable stores, that the
block chain links, that each stored filter header is bound to the block the
block header store holds at that height, and that the delivered notifications
replay into a consistent chain. Where no actor turn can be in progress, it also
checks the published filter tip. The heal phase clears every fault, resumes the
consumer, and redelivers the heaviest chain until block tip, filter tip,
published tip and notified tip agree.

```sh
go test . -run '^TestChainStoreDST$' -count=1
go test . -run '^TestChainStoreDSTSwarm$' -dst.swarm=2000 -dst.seed=3
go test . -run '^TestChainStoreDSTReplay$' -dst.replay=<hex>
go test . -run '^$' -fuzz '^FuzzChainStoreDST$' -fuzztime=5m
```

## Harness components

The DST runs inside one `testing/synctest` bubble. Production code that
normally runs on its own goroutines runs there for real, and the harness
replaces only the network, the stores and the clock. The runner goroutine
also takes the place of the block handler actor: `blockManager.Start` is
never called, the harness points `blockManager.post` at a test inbox
(`collectInbox` in `blockmanager_inbox_test.go`) instead of the actor's
mailbox, and the runner calls `handlePeerMessage` itself. The driver's
`Inbound` and `Deliver` step is therefore not on the path the DST runs.

```mermaid
flowchart TB
    subgraph BUBBLE["synctest bubble"]
        direction TB
        run["dstRun runner goroutine<br/>(blockmanager_transport_dst_test.go)<br/>plays the block handler"]
        subgraph PROD["production code"]
            direction TB
            bm["blockManager<br/>handlePeerMessage, commit paths"]
            hs["headersync.Runtime<br/>Controller, Manager, Peers"]
            qs["querysync Manager<br/>range dispatch"]
            timers["production timers<br/>request timeout, commit retry,<br/>cooldown, bootstrap"]
        end
        drain["blockNtfnChan drain goroutine"]
    end

    fixture["dstChains()<br/>dst_fixture_test.go<br/>mined once per process"]
    store["dstHeaderStore over memBlockHeaderStore<br/>dst_store_test.go"]
    transport["dstHeaderTransport<br/>records getheaders"]
    inv["dstInvariants<br/>dst_invariants_test.go"]

    run -- "newPeerMsg, donePeerMsg,<br/>handlePeerMessage" --> bm
    bm --> hs
    hs --> qs
    bm -- "SendGetHeaders" --> transport
    run -- "answer: QueueHeaders" --> bm
    timers -- "messages in the test inbox" --> run
    bm -- "WriteHeaders" --> store
    bm -- "BlockConnected, BlockDisconnected" --> drain
    fixture -- "honest, reorg, fork,<br/>badTime, badBits chains" --> run
    run -- "check(event)" --> inv
    inv -- "reads tips, FSM snapshots,<br/>session, write log" --> bm
```

Requests and replies take different routes on purpose. Production sends each
`getheaders` through the unexported `headerTransport` seam, where
`dstHeaderTransport` records it and returns. The runner later builds a reply,
encodes and decodes it as a wire message, and queues it through the
production `QueueHeaders` entry point. Production timers post their messages
through `blockManager.post` as usual, and the test inbox queues them. The
runner drains the inbox and handles the messages one at a time, so all of
blockManager's handler state stays on one goroutine.

| Component | Runs for real | Simulated by the harness |
| --- | --- | --- |
| `blockManager` | `handlePeerMessage`, header validation, ordered commit, the serial path, reorg rollback, timers | Its mailbox and actor; the runner plays the block handler |
| headersync manager and peers, querysync actor | All of them, with production planning, leases, stealing and commit | Configuration: range cap and confirmation policy per mode |
| Peers | `ServerPeer` records, the new-peer and done-peer handlers | Three peer slots that reply from mined chains, honestly or not |
| Network | Wire encoding and decoding of every reply | Delivery: no sockets; replies go through `QueueHeaders` |
| Block header store | The `headerfs.BlockHeaderStore` contract, including contiguous writes and rollback | Storage: `memBlockHeaderStore` in memory, wrapped by `dstHeaderStore` for faults |
| Filter header store | The `headerfs.FilterHeaderStore` contract | Storage: `memFilterHeaderStore` in memory, with no faults |
| Time | Every production timer | The clock: virtual time inside the bubble |

### The chain fixture

`dstChains()` mines every chain once per process behind a `sync.Once`,
starting from the SimNet genesis header. The honest chain has 15 headers
above genesis at one-second spacing: `dstChainHeight` (12) is the sync target
and `dstTipExtra` (3) more are announced in the tip phase. The reorg chain
shares heights 0 to `dstReorgFork` (10) and then mines 6 headers at
three-second spacing, so it is heavier than the honest tip.

For every start height below 12 the fixture also mines three faulty chains:
a proof-of-work-valid fork, a chain whose first header carries the genesis
timestamp (not after median time past), and a chain whose first header uses
the harder difficulty `0x200fffff`. The fixture panics if any two mined
headers share a hash, because a collision would make a faulty reply look
honest. One run costs well under a millisecond of CPU.

## From seed to verdict

A seed is a byte string. The first three bytes configure the run and every
later byte is one operation. The same seed always produces the same run.

```mermaid
flowchart TB
    seed["seed bytes"]
    decode["decodeDSTScript<br/>mode, fault mask, order, ops"]
    setup["newDSTRun<br/>build blockManager, connect 3 slots"]
    step["step(op)<br/>at most dstMaxSteps = 32 ops"]
    pump["pump: synctest.Wait,<br/>drain the inbox, sort, shuffle"]
    handle["handle: handlePeerMessage,<br/>reapRemoved"]
    check{"dstInvariants.check"}
    heal["heal(): restore store,<br/>refill empty slots, honest replies"]
    tip["tipPhase(): extend tip,<br/>reorg in frontier modes"]
    quiet{"quiescent()"}
    snap["snapshot()<br/>compared across two runs"]
    fail["FAIL: seed and describe()"]

    seed --> decode --> setup --> step --> pump --> handle --> check
    check -- "violated" --> fail
    check -- "ok, more ops" --> step
    check -- "ops exhausted" --> heal --> tip --> quiet
    step -- "op 13 shutdown" --> snap
    quiet -- "ok" --> snap
    quiet -- "error" --> fail
```

1. **Decode.** `decodeDSTScript` reads the mode from byte 0, the fault mask
   from bytes 1 and 2, and keeps up to 32 op bytes. The order seed is the
   SHA-256 of the op bytes, and it seeds the run's PCG generator. A seed
   shorter than three bytes runs in `checkpoint_all` mode with every fault
   class enabled.
2. **Set up.** `newDSTRun` builds the block manager over fresh in-memory
   stores, replaces its headersync runtime with one carrying the mode's
   configuration and the controller fault hook, and connects three peers. In
   `checkpoint_all` mode it plans all six ranges before the peers connect.
3. **Step.** `step` decodes one op byte as `op = value % 16` and
   `arg = value / 16`, and performs it (see the op table below). An op whose
   fault class is disabled performs an honest reply instead, so every seed
   keeps making progress.
4. **Pump.** `pump` waits until every goroutine in the bubble is blocked, then
   drains the test inbox. Messages that arrived together are sorted by a stable
   key, such as the timeout's request ID or the peer address, and then
   shuffled with the run's generator. `synctest` makes the set of ready
   messages deterministic but not their order, so the seed chooses the order.
5. **Handle and check.** `handle` calls `handlePeerMessage`, waits for the
   bubble to settle, applies any disconnects production asked for, and runs
   the invariant checker. A violation fails the run immediately with the
   seed and a description of the peers, requests and timers.
6. **Heal and settle.** After the last op, `heal` removes every fault and
   drives the run to completion, the optional tip phase extends the chain,
   and `quiescent` checks liveness (see below).
7. **Compare.** `snapshot` records the events, steps, durable writes, bans,
   timeouts, notifications, and the final range and peer tables.
   `TestHeaderTransportDST` requires two runs of each seed to produce equal
   snapshots.

### Seed format

| Bytes | Meaning |
| --- | --- |
| 0 | Mode: `byte % 5` selects one of the five modes below. A byte whose low nibble is `0xf` selects serial mode instead. |
| 1 to 2 | Fault mask: little-endian `uint16`, one bit per fault class. |
| 3 onward | Ops, truncated to 32. |

| Mode | Planning | Purpose |
| --- | --- | --- |
| `checkpoint_all` | A checkpoint every two heights; all ranges planned before peers connect | Range dispatch, stealing and commit, with no discovery |
| `checkpoint` | The same checkpoints, started through production `startSync` | The production start path |
| `anchor` | One checkpoint at height 12 | Anchor discovery up to a trusted stop |
| `frontier1` | No checkpoints; one observation confirms an anchor (production policy) | Frontier discovery, as on mainnet past the last checkpoint |
| `frontier2` | No checkpoints; two matching observations per anchor | The stricter confirmation policy |
| serial | Checkpoints every two heights, SimNet network ID | The serial header path used on simnet and regtest |

The discovery modes cap ranges at `dstRangeCap` (4) headers, and simulated
peers honour the same cap, so the 12-header chain needs several spans. The
other modes use the wire limit of 2,000 headers. Every mode except serial
runs with the TestNet3 network ID, which puts production on the parallel
header path.

Re-encoding a regression seed's first byte to keep its mode is safe, because
byte 0 is used only to pick the mode. A new mode selector must not change
what existing seeds decode to; check the regression corpus when adding one.

### Operations

| Op | Fault class | Action |
| --- | --- | --- |
| 0, 1, 2 | always | Honest reply on slot 0, 1 or 2 |
| 3 | duplicate | Re-deliver the slot's last reply |
| 4 | stall (odd `sub` only) | Stall: reply on one slot, mark the others stalled, sleep 2 s. Otherwise sleep 1 to 16 ms |
| 5 | churn | Disconnect the slot's peer |
| 6 | churn | Connect a peer in an empty slot |
| 7 | ignore (odd `sub`), else block | Toggle a peer that drops its requests, or toggle blocked outbound sends for the slot's peer |
| 8 | store | Arm a store fault: down, ack lost, or torn; repeating a mode clears it |
| 9 | none | Unused, so that saved seeds keep their meaning |
| 10, 11 | byzantine | Faulty reply: corrupt, partial, empty, overlong, reordered, fork, stale timestamp, wrong difficulty, gapped, or unsolicited |
| 12 | restart | Stop the block manager and rebuild it over the same stores |
| 13 | shutdown | Stop the block manager and end the run |
| 14 | rtt | Set the slot's RTT to 150 to 900 ms |
| 15 | always | Honest reply on every slot |

For ops that address a slot, `slot = arg % 3` and `sub = arg / 3`. In the
discovery modes a fork reply is sent as a stale-timestamp reply instead, so
forks are only served where checkpoints can reject them.

The catch-up fault (`dstFaultCatchUp`, bit 12) has no op of its own. It
models peers that are themselves still syncing, such as a full node in
initial block download: they connect advertising height
`dstCatchUpStart` (6), then serve one more header every
`dstCatchUpEvery` (2) ops without announcing it, and catch up fully at the
heal phase. The run's clock is set a year past the fixture's genesis, so
production never considers its tip current and does not wait for block
announcements. The fault does not apply to `checkpoint_all`, which plans
every range before peers connect. Regression seeds saved before the fault
existed had bit 12 cleared so they keep their original faults.

The minimum-work fault (`dstFaultMinWork`, bit 13) applies only with the
catch-up fault. Peers answer every getheaders request with an empty headers
message until they serve `dstMinWorkHeight` (9), while the height they
advertised is above our tip. Bitcoin Core does this while its active chain has
less than the minimum chain work. Production must neither punish these peers
nor forget them.

The inv announcement fault (`dstFaultInvAnnounce`, bit 14) changes how the
tip phase announces a new block. Bitcoin Core sends a headers announcement
only to a peer that sent `sendheaders`, which neutrino never does, so every
announcement it sends us is an inv that names only its new tip. With the
fault on, every connected peer sends that inv, in an order the seed picks,
and no peer's advertised height changes. With churn also on, the first
announcer may be evicted after every peer announced and before it answers.

The ignore fault (`dstFaultIgnore`, bit 15) lets a peer drop getheaders
requests without a reply and stay connected, as Core does while it imports
or reindexes blocks, and as releases before v24 did for the whole of initial
block download. Odd-`sub` values of op 7 toggle it for the slot's peer when
the fault is on; with it off, every op 7 value blocks as before. With the
minimum-work fault, peers below the minimum chain work drop requests instead
of answering with an empty message. Unlike a stall, no late reply comes, so
only a production deadline moves the work on. Seeds saved before bits 14 and
15 existed had both cleared, so they keep their original faults.

[dst-core-peer-audit.md](dst-core-peer-audit.md) lists each way Core answers
header sync with nothing, a partial reply, a delay or a disconnect, and which
fault models it.

The harness disconnects a peer that production drops from its candidate list,
as a server does after a failed send. A peer that only stops being a sync
candidate while staying connected is therefore not modelled; unit tests cover
that case.

## Run phases

```mermaid
stateDiagram-v2
    [*] --> Setup: newDSTRun
    Setup --> Scripted: check("start")
    Scripted --> Scripted: step(op), pump, check
    Scripted --> Scripted: op 12 restart()<br/>new blockManager, same stores
    Scripted --> Stopped: op 13 shutdown()
    Scripted --> Heal: ops exhausted
    Heal --> TipExtended: dstFaultReorg enabled<br/>announce 3 more headers
    TipExtended --> Reorged: frontier modes<br/>announce heavier branch
    Heal --> Settle: no reorg class
    TipExtended --> Settle: other modes
    Reorged --> Settle
    Settle --> Passed: quiescent() == nil
    Settle --> Failed: liveness error
    Scripted --> Failed: invariant violated
    Heal --> Failed: invariant violated
    Stopped --> Passed: shutdown checks hold
    Passed --> [*]
    Failed --> [*]
```

A restart keeps the stores, the transport and the invariant checker's view
of the durable tip, so recovery from the stored state is checked rather than
recovery from scratch. A shutdown ends the run early. After stopping, the
runner sleeps 6 s of virtual time and requires that no callback reached
the test inbox, that no range is active, and that no commit retry is armed.

The heal phase removes faults without hiding the bugs they caused:

- **Faults off.** The store returns to normal, and blocked sends and
  ignoring peers are cleared.
- **Only empty slots are refilled.** A faulted peer that is still connected
  stays connected. Replacing it would run the done-peer reset, which restarts
  sync and would hide a stall the peer left behind.
- **Time keeps moving.** Each of at most 64 rounds sends an honest reply on
  every slot and sleeps: 500 ms after progress, 2 s while idle, and the
  2-minute peer cooldown after three idle rounds, so a quarantined peer can
  come back.

The tip phase runs when the reorg fault class is enabled. Peers announce
three more honest headers; in the two frontier modes they then announce the
heavier reorg branch forking at height 10. This drives the serial extension
path, the chain store rollback, and the block notifications. With the
catch-up fault enabled, production follows only its sync peer, so the
invariant checker also accepts headers on the previous chain until a peer
is next asked, and peers reply up to the wire limit rather than
`dstRangeCap`. The same holds with the inv announcement fault, since an inv
names only the new tip and the branch arrives in a reply.

## Fault injection points

Every fault enters through a production boundary. No fault changes
production state directly.

```mermaid
flowchart LR
    subgraph RUNNER["dstRun"]
        direction TB
        ops["op bytes"]
    end
    subgraph SEAMS["production boundaries"]
        direction TB
        send["sendHeaderRequest<br/>headerTransport.SendGetHeaders"]
        queue["QueueHeaders<br/>reply content and timing"]
        write["BlockHeaders.WriteHeaders"]
        life["newPeerMsg, donePeerMsg,<br/>Stop, newBlockManager"]
        rtt["Runtime.UpdatePeerRTT"]
    end
    ops -- "op 7 block, ignore" --> send
    ops -- "ops 3, 4, 10, 11" --> queue
    ops -- "op 8 store" --> write
    ops -- "ops 5, 6, 12, 13" --> life
    ops -- "op 14" --> rtt
```

The store has four modes, and three of them fault the next write.

```mermaid
stateDiagram-v2
    [*] --> OK
    OK --> Down: op 8
    OK --> AckLost: op 8
    OK --> Torn: op 8
    Down --> Down: WriteHeaders fails,<br/>nothing written
    Down --> OK: op 8 again, or heal()
    AckLost --> OK: WriteHeaders writes all,<br/>returns error
    Torn --> OK: WriteHeaders writes first half,<br/>returns error
```

`dstStoreAckLost` and `dstStoreTorn` model an ambiguous commit: the write is durable, at
least in part, but production sees an error. `memBlockHeaderStore` accepts
only contiguous writes, like the SQL store, so a retry that rewrites a durable
height fails instead of passing silently. `dstHeaderStore` logs the height of
every header that becomes durable, and the invariant checker reads that log.

## Invariants

`dstInvariants.check` runs after every handled message, after every op, and
at the start, heal and tip-phase checkpoints. It is skipped once the block
manager is stopped.

| Check | Asserts |
| --- | --- |
| `durableChain` | The durable tip never decreases, except the serial path's rollback to the previous checkpoint. Every durable header is on the honest chain, or on the reorg chain after a reorg. The write log has no skipped heights, and no height is written twice unless a rollback removed it. |
| `memoryMatchesDisk` | The visible tip and the validation cache agree, and are on the chain. They trail the store only while a commit retry is armed to reconcile them. The next checkpoint is above the visible tip. |
| `rangeTable` | Each range has one owner, lease epochs never decrease, an owned or active range belongs to its peer, and committed ranges end at or below the durable tip. |
| `commitOnce` | No range is committed twice. |
| `leases` | A peer holding a lease has a wire request outstanding, and an active range owned by a ready or busy peer has a tracked request. |
| `honestImmunity` | A peer that never misbehaved or stalled is never quarantined, banned or disconnected, and no peer is ever IP-banned for being unresponsive. |

After the heal and tip phases, `quiescent` checks liveness. The durable tip
must have reached the target and the visible tip must equal it. No range or
anchor request may be active, no commit retry armed, and nothing staged.
Every range must be committed, failed or stale, or start at or above the
target.

No invariant has an excuse. Two policy decisions, tracked in
[#417](https://github.com/lightninglabs/neutrino/issues/417), used to be
counted instead of failed, and the checker now enforces both:

- **F12.** When two peers report different boundaries for one height, neither
  is punished, because nothing shows which one lied. The block manager rejects
  the recorded anchor and the unstaged work built on it, and discovers the
  span again. Commit-time contextual validation punishes whoever staged a bad
  payload.
- **F13.** Under the one-observation policy, a liar's discovery reply
  confirms its own boundary. When honest replies for the span fail the stop
  hash of such an anchor, which no staged range has validated, the block
  manager rejects the anchor and replans instead of quarantining the replier,
  and blocks the replier for the peer cooldown. A stop hash that is a
  checkpoint or a committed boundary is trusted, and a reply that contradicts
  it is still punished.

One case stays unbounded. Under a policy that needs two observations, which
only the `frontier2` mode uses, a fast liar that always answers first can
reject each honest anchor in turn and loop the span: rejecting costs it
nothing, and each round a different honest peer conflicts with it. The
production policy needs one observation, so the first reply for a span is
staged and committed whatever a later conflict does to the anchor, and the
loop cannot stall it. The DST's liars are one-shot, so it does not show this.

Another cost is accepted. A persistent liar that acts as a discovery
reporter is never punished when its reply arrives after the first honest one,
extends a longer fork, and is never staged, because commit-time validation
never runs on it. Each round an honest lessee then contradicts the liar's
anchor and is blocked for the peer cooldown. Liveness holds: discovery
planning ignores peer state, so blocked honest peers still answer discovery
and commit. `honestImmunity` tracks quarantine, ban and disconnect but not
`PeerBlocked`, so the DST cannot see this cost, and its liars are one-shot.
Recording the reporter per anchor would let the block fall on the liar
instead, and is the follow-up if the cost matters.

Both rulings limit the free rejection a liar gets. A liar can contradict an
anchor with a range reply only while it holds a range lease, and a blocked
peer is leased none, so it forces one replan per cooldown. A liar whose
payload is staged is quarantined at commit. An anchor that is correct becomes
trusted once its span commits, and nothing rejects it after that.

## Replay and recall

A failing seed becomes a permanent regression, and a fix is measured by
whether the generic swarm finds the bug without help.

```mermaid
flowchart TB
    swarm["TestHeaderTransportDSTSwarm<br/>-dst.seed, -dst.swarm"]
    nightly["dst-nightly<br/>fuzz and 4 swarm campaigns"]
    seed["failure prints hex seed<br/>and describe()"]
    replay["TestHeaderTransportDSTReplay<br/>-dst.replay=hex -dst.log"]
    fix["fix with its own regression test"]
    corpus["add seed to dstRegressionSeeds"]
    det["TestHeaderTransportDST<br/>runs every seed twice"]
    recall["recall check: revert the fix,<br/>rerun swarm -dst.seed=1"]

    swarm --> seed
    nightly --> seed
    seed --> replay --> fix --> corpus --> det
    fix --> recall
    recall -- "found: record runs to find" --> corpus
    recall -- "not found: keep the unit test,<br/>note the harness gap" --> corpus
```

The recall check is how harness changes are judged: revert one fix, run the
generic swarm with generator seed 1, and record how many runs it takes to
fail, with nothing in the harness specific to the bug. PR #415 lists the
recall table for the current fixes. A harness change that stops finding a recorded bug
is a regression in the harness.

## Filter peer swarm DST

The filter peer swarm DST runs filter header sync against a swarm of honest
and byzantine filter peers. The header-sync and chain-store DSTs only serve
honest filter peers, so this harness is the one that drives checkpoint
conflict resolution, bad peer detection and the uncheckpointed cfheaders
quorum. It lives in four files: `filter_peer_swarm_dst_test.go` (the runner
and the chain fixture), `filter_peer_swarm_world_test.go` (the simulated
peers), `filter_peer_swarm_oracle_test.go` (the invariants) and
`filter_peer_swarm_campaign_test.go` (the entry points).

```sh
# Corpus and regression seeds, each run twice for determinism.
go test . -run '^TestCFHeaderPeerSwarmDST$' -count=1

# A reproducible campaign: -cfh.seed picks the generator, -cfh.swarm the
# number of seeds, and -cfh.lag lets seeds turn on honest lag.
go test . -run '^TestCFHeaderPeerSwarmDSTSwarm$' -cfh.swarm=20000 -cfh.seed=1

# Replay one seed, with production logs at debug level.
go test . -run '^TestCFHeaderPeerSwarmDSTReplay$' -cfh.replay=<hex> -cfh.log

# Coverage-guided fuzzing over the same runner.
go test . -run '^$' -fuzz '^FuzzCFHeaderPeerSwarmDST$' -fuzztime=10m
```

### What runs for real

Each run is one `testing/synctest` bubble, started by `runCFHSwarm`. The
runner goroutine, `cfhRun.loop`, takes the place of `filterSyncLoop`: it feeds
events to a real `filtersync.Syncer` and performs each effect the Syncer
returns through the production `cfHeaderSync.runFilterSyncEffect`, one effect
at a time, with the oracle run after each one. The peers are simulated at the
`Broadcaster` boundary: the real querysync work manager broadcasts to
`cfhConn` values, which implement `querysyncwm.Peer`, and a scheduler
goroutine delivers their replies in virtual time.

```mermaid
flowchart TB
    subgraph BUBBLE["synctest bubble (runCFHSwarm)"]
        direction TB
        loop["cfhRun.loop and step<br/>filter sync goroutine"]
        syncer["filtersync.Syncer<br/>Handle(event)"]
        exec["cfHeaderSync.runFilterSyncEffect<br/>getUncheckpointedCFHeaders, getCheckpts,<br/>resolveConflict"]
        wm["querysyncwm.NewWorkManager<br/>Broadcast, retries, timeouts"]
        cs["chainstore actor<br/>commits, tipFeed"]
        world["cfhWorld<br/>peers, plans, honest budgets"]
        sched["cfhWorld scheduler goroutine<br/>cfhEvents heap"]
        conns["cfhConn<br/>one per connection"]
    end
    fixture["cfhChain()<br/>blocks, BIP 158 filters,<br/>filter checkpoints"]
    stores["memBlockHeaderStore,<br/>memFilterHeaderStore"]
    oracle["check, checkCheckpoints,<br/>checkGoal"]

    loop -- "event" --> syncer
    syncer -- "effects" --> loop
    loop -- "runFilterSyncEffect(effect)" --> exec
    loop -- "extend: BlockCommit" --> cs
    exec -- "Broadcast" --> wm
    exec -- "CFHeaderPeers, BanPeer,<br/>DisconnectPeer, GetBlock" --> world
    exec -- "submitCFHeaders" --> cs
    wm -- "Peers: broadcastPeers" --> world
    wm -- "QueueMessageWithEncoding" --> conns
    conns -- "scheduleLocked(reply)" --> sched
    sched -- "deliver to SubscribeRecvMsg" --> wm
    cs -- "WriteHeaders" --> stores
    fixture -- "replies, GetBlock" --> world
    loop -- "after every effect" --> oracle
    oracle -- "reads" --> stores
```

Every request a broadcast sends reaches `cfhConn.QueueMessageWithEncoding`,
which builds the reply from the fixture and the peer's action for that
broadcast, and schedules it on the event heap. The scheduler pops events in
time order and hands each reply to the work manager's subscriptions, as a
peer's read loop does. Bans and disconnects that production asks for go to
`cfhWorld.banPeer` and `cfhWorld.disconnectPeer`, which cut the connection at
once.

| Component | Runs for real | Simulated by the harness |
| --- | --- | --- |
| `filtersync.Syncer` | Every state and transition, built by `filtersync.NewSyncer` with the SimNet block checkpoints and `RetryDelay` set to `retryTimeout` (3 s) | Nothing; `cfhRun.loop` plays `filterSyncLoop` |
| `cfHeaderSync` | `runFilterSyncEffect`, `getUncheckpointedCFHeaders`, `getCheckpts`, `resolveConflict`, `resolveCFHeaderMismatches`, the quorum and the departed set | `headersSynced` always returns true; block header sync is outside the test |
| Work manager | `querysyncwm.NewWorkManager` with its broadcast retries and timeouts | Its peer source: `cfhWorld.broadcastPeers` |
| Block handler and chain store | `startBlockHandler` and the chainstore actor, which commit filter headers and publish `tipFeed` | New blocks: `cfhRun.extend` commits them as block header sync would |
| Filters | BIP 158 filters built with `builder.BuildBasicFilter` over real blocks, and checked against those blocks by production | The blocks: `GetBlock` serves the fixture chain |
| Peers | Wire messages from `wire` | Every peer: `cfhPeer` and its `cfhConn` connections |
| Stores | The `headerfs` store contracts | `memBlockHeaderStore` and `memFilterHeaderStore`, which never fail; a corrupted-tip run starts with a zero filter header at the tip |
| Checkpointed fetch | The Syncer's decision to fetch against a checkpoint list | The fetch itself: `QueryDispatcher` is `mockDispatcher`, and the run ends at `FetchCheckpointed` |
| Time | Every production timer and timeout | The clock: virtual time inside the bubble |

The fixture, `cfhChain()`, is built once per process from the SimNet genesis
block. It holds `cfhChainHeight` (2,400) blocks above genesis at ten-minute
spacing, each with one coinbase that pays a distinct P2WPKH script, plus each
block's filter, filter hash and filter header, and the filter header at every
`wire.CFCheckptInterval` (1,000) as a checkpoint. A forged filter keeps the
block's header and is built from a different coinbase, so production can tell
it apart by checking it against the block. `cfhFilterMissing` leaves out the
block's script, `cfhFilterSuperset` adds a second one, and `cfhFilterJunk` is a
filter hash that no filter hashes to.

### Seed format

A seed is a byte string, decoded by `decodeCFHSeed`. The same seed always
produces the same run, and the run's PCG generator is seeded from the
SHA-256 of the seed.

| Bytes | Meaning |
| --- | --- |
| 0 | Bit 0 selects the mode. Bit 1 makes honest faults correlated: every honest peer acts on the op the first one draws in a round, as when one outage or partition hits all of them. Bits 4 and 5 give the honest peer count, `2 + bits % 3`, so 2 to 4. Bits 6 and 7 give the byzantine count, `bits % honest`, which is always below the honest count. Bits 2 and 3 set to `01` in the tip mode start the run with a corrupted filter tip, and then allow at most one byzantine peer. |
| 1 | Fault mask, one bit per `cfhFault` class. A seed shorter than two bytes runs `cfhDefaultFaults`, every class but lag. |
| 2 onward | Ops, truncated to `cfhMaxOps` (64). Each broadcast consumes one op per peer that is not banned. |

| Mode | Filter tip at start | Block tip at start | Goal |
| --- | --- | --- | --- |
| `tip` (`cfhModeTip`) | 2,000 plus 0 to 30, above the last checkpoint | 1 to 8 blocks above the filter tip | The filter tip reaches the block tip, through uncheckpointed rounds only |
| `checkpoint` (`cfhModeCheckpoint`) | 1,000 plus 0 to 40 | 2,001 plus 0 to 299 | The Syncer settles on checkpoints to fetch against, and they are the honest ones |
| `tip` with a corrupted tip (`corruptTip`) | As `tip`, with a zero filter header stored at the filter tip | As `tip` | The cfheaders fetch or checkpoint conflict resolution reports the store disagreeing with the peers, once they heal |

| Bit | Class | What it lets the world do |
| --- | --- | --- |
| 0 | `cfhForge` | Byzantine peers forge cfheaders, filters and checkpoints |
| 1 | `cfhSilent` | Byzantine peers stay connected and never answer; honest peers miss the filter query that follows cfheaders they answered |
| 2 | `cfhDisconnect` | Peers disconnect without answering, or answer and then disconnect, and come back later |
| 3 | `cfhReconnect` | Peers disconnect and reconnect within the round on a new connection |
| 4 | `cfhLate` | A peer that is down connects after production noted whom to ask, and answers |
| 5 | `cfhSlow` | Peers answer late, after the work manager has retried |
| 6 | `cfhExtend` | New blocks arrive once filter sync has caught up |
| 7 | `cfhLag` | Honest peers lack the block they are asked about, and stay silent |

### Operations

`cfhWorld.decideLocked` turns one op into one peer's action for the next
broadcast. The low three bits pick the action and `arg = op >> 3` (0 to 31)
picks its timing and variant. An op whose class is off, or whose honest
budget is spent, answers after `1 + arg * 53` ms.

| `op & 7` | Peer connected | Action |
| --- | --- | --- |
| 0, 6 | yes | `cfhAnswer`: answer every request, honestly or as the peer claimed before |
| 1 | yes | `cfhServeLeave` when `cfhDisconnect` is on: answer, then drop `1 + arg % 4` seconds after the answer is due, usually after the round ended; otherwise `cfhAnswer` |
| 2 | yes | `cfhForgeReply` for a byzantine peer when `cfhForge` is on |
| 3 | yes | `cfhStaySilent` for a byzantine peer when `cfhSilent` is on. An honest peer takes `cfhSkipFollowUp` outside a quorum round when `cfhSilent` is on and budget remains; otherwise it takes `cfhStaySilent` when `cfhLag` is on and lag budget remains |
| 4 | yes | `cfhLeave` when `cfhDisconnect` is on: drop after `1 + (arg % 8) * 700` ms |
| 5 | yes | `cfhRejoin` when `cfhReconnect` is on: drop after `1 + arg * 150` ms and reconnect at once |
| 7 | yes | Answer after `2100 + arg * 120` ms when `cfhSlow` is on, which is past `cfHeaderCollectTimeout` (2 s) |
| 6 | no | `cfhJoinLate` when `cfhLate` is on |
| any other | no | `cfhStayDown` |

The world draws a plan, one action per peer, each time production asks who
the peers are. `getUncheckpointedCFHeaders` and `getCheckpts` call
`CFHeaderPeers` before and after their broadcast; the call before draws a
quorum plan, and peers that join late connect right after it returns. Every
other broadcast, such as the follow-up cfheaders and filter queries of
conflict and mismatch resolution, draws its plan in `broadcastPeers`. When the
Syncer waits for the block tip to move, `cfhWorld.extendOp` consumes one more
op while ops remain and `cfhExtend` is on, waits `(op >> 2) % 16` seconds,
so peers can come and go between rounds as they do between blocks, and
`cfhRun.extend` commits `1 + op % 3` blocks, up to `cfhChainHeight`.

### Run phases

```mermaid
flowchart TB
    seed["seed bytes"]
    decode["decodeCFHSeed<br/>mode, peers, fault mask, ops"]
    setup["newCFHRun<br/>stores, cfhWorld, newBlockManager"]
    step["step(effect)<br/>runFilterSyncEffect, observe"]
    check{"check()<br/>after every effect"}
    heal["nextOpLocked sets healStart<br/>honest peers only answer"]
    bound{"cfhMaxEffects, cfhHealEffects,<br/>cfhHealTime"}
    goal{"checkGoal"}
    result["result()<br/>compared across two runs"]
    fail["FAIL: describe(seed)"]

    seed --> decode --> setup --> step --> check
    check -- "violated" --> fail
    check -- "ok" --> bound
    bound -- "exceeded" --> fail
    bound -- "ops left" --> step
    bound -- "last op consumed" --> heal --> step
    step -- "WaitForTips idle, or<br/>FetchCheckpointed settles" --> goal
    goal -- "ok" --> result
    goal -- "not reached" --> fail
```

1. **Decode and set up.** `newCFHRun` writes the honest block and filter
   headers up to the mode's starting tips, creates the world with every peer
   connected and the honest and byzantine roles shuffled over the slots, and
   builds the block manager with the world as its `Broadcaster` peer source,
   `CFHeaderPeers`, `BanPeer`, `DisconnectPeer` and `GetBlock`.
2. **Scripted phase.** `cfhRun.loop` hands the Syncer a `filtersync.Start`
   event and performs each effect through `step`. Each broadcast consumes ops
   from the seed. `observe` logs the effect and its event, and checks the
   checkpoints any `ConflictResolved` event carries.
3. **Heal.** When the last op is consumed, `nextOpLocked` records the heal
   start. Ops then come from the run's generator, honest peers only answer
   (the action bits are cleared), and byzantine peers keep doing whatever
   their classes allow. A peer that is down stays down until its scheduled
   return.
4. **Goal.** A run ends when the Syncer waits for the block tip and no more
   blocks will arrive, or, in checkpoint mode, when the Syncer emits
   `FetchCheckpointed` with checkpoints above the filter tip. A
   corrupted-tip run ends at the first report of the store disagreeing
   with the peers during heal. `checkGoal` then requires the mode's goal.
5. **Bounds.** A run fails after `cfhMaxEffects` (2,000) effects in all, or
   after `cfhHealEffects` (150) effects or `cfhHealTime` (10 minutes of
   virtual time) of heal without reaching the goal. If the Syncer returns no
   effects before the goal, the run fails with "the Syncer stopped with work
   left".
6. **Compare.** `result` returns the failure, the world log, the ban log, the
   filter tip, and a SHA-256 digest of every stored filter header.
   `TestCFHeaderPeerSwarmDST` requires two runs of a seed to return equal
   results.

Determinism comes from three rules in the world. Every random choice is drawn
when production asks for the peer list, which happens on the filter sync
goroutine, so the order in which the work manager's per-peer goroutines run
cannot change it. Every world event lands at its own sub-millisecond offset,
`(slot + 1) * 1000 + sent * 37 % 997` ns, so no two events share an instant,
and a redial after a drop gets the same offset so it never coincides with a
production timer started at the drop. Production picks the peers to ban or
disconnect in map order, so the world buffers those drops in `effectDrops`
and applies the log line and the redial in slot order when the effect ends.

### Fault injection points

Every fault enters through a boundary production already has: the replies a
`querysyncwm.Peer` delivers, the connections it reports, and the timing of
both. No fault changes production state directly. A peer address is up on
one `cfhConn` at a time, and each new connection gets a new id, which
`CFHeaderPeers` reports alongside the address.

```mermaid
stateDiagram-v2
    [*] --> Up: newCFHWorld connectLocked
    Up --> Up: cfhAnswer, cfhForgeReply,<br/>cfhStaySilent, cfhSkipFollowUp
    Up --> Up: cfhRejoin<br/>dropLocked(down 0), new conn id
    Up --> Down: cfhLeave after delay
    Up --> Down: DisconnectPeer<br/>redial after ConnectionRetryInterval
    Down --> Down: cfhStayDown
    Down --> Up: scheduled return<br/>new conn id
    Down --> Up: cfhJoinLate<br/>after CFHeaderPeers returns
    Up --> Banned: BanPeer
    Down --> Banned: BanPeer
    Banned --> [*]
```

A ban is the only terminal state: a banned peer is skipped by every later
plan and never reconnects. A scheduled return is dropped if a newer drop has
superseded it, which `cfhPeer.returns` tracks.

- **Honest peers.** They answer with the fixture's data. Disconnects,
  reconnects and missed filter queries all draw on one budget of
  `cfhHonestFaults` (4) per run. An honest peer that leaves stays down for
  `1 + arg % cfhHonestDownSteps` times `ConnectionRetryInterval` (5 s), so at
  most 20 s, which is inside `cfHeaderQuorumHold` (30 s). Lag draws on its own
  budget of `cfhLagBudget` (4).
- **Byzantine peers.** They have no budget. One that leaves stays down for
  `2 + 3 * arg` seconds.
- **Silence.** A silent peer stays connected and never answers, so the work
  manager retries it until the broadcast times out. `cfhSkipFollowUp` is the
  honest variant: the peer answers a round but not the follow-up query
  about the data it served, either the `getcfheaders` that checkpoint
  conflict resolution sends or the `getcfilters` that mismatch resolution
  sends, so production disconnects it without a ban.
- **Disconnect and reconnect.** `cfhLeave` drops the connection partway
  through the broadcast. `cfhRejoin` drops it and connects again at once, so
  the address is back before the round ends but on a new connection id.
- **Late connect.** `cfhJoinLate` connects a peer that was down after
  `CFHeaderPeers` noted whom to ask. It then answers, and a byzantine late
  joiner forges when `cfhForge` is on.
- **Forged cfheaders.** `forgeHeaders` either replaces `PrevFilterHeader`
  (variant `% 4 == 3`) or replaces the filter hash at the last, the first, or
  a variant-chosen height with the hash of a missing, superset or junk filter,
  and records that claim. A later `getcfilters` from a forging peer serves a
  filter that does not match its claim; from an answering one it serves the
  filter that does.
- **Forged checkpoints.** A forged `cfcheckpt` reply either has one extra
  entry (variant `% 4 == 3`) or replaces one checkpoint with a forged hash.
- **Lag.** With `cfhLag` on, an honest peer stays silent as if it lacked the
  block. The default swarm and the fuzz target clear this bit unless
  `-cfh.lag` is set (see the known gaps).

### Invariants

`cfhRun.check` runs four safety invariants after every effect. Each is its
own method, so a failure names what broke.

| Check | Asserts |
| --- | --- |
| `filterOnHonestChain` | The filter tip never goes back, and every filter header above the last checked height equals the fixture's honest filter header and is bound to the fixture's block at that height. Nothing in production rechecks an uncheckpointed filter header after it is written, so a forged one that reaches the store stays. |
| `honestNeverBanned` | No honest peer is banned. Production may disconnect an honest peer for not answering, but a ban removes it for good. |
| `publishedMatchesDurable` | Between effects, the filter tip `tipFeed` publishes is the durable filter tip, and names the fixture's block at that height. |
| `corruptTipHeld` | In a corrupted-tip run, the filter tip stays at the corrupted height and keeps its zero filter header: nothing is written on top of it, since only peers agreeing with the corrupted header could supply what would chain from it. |
| `checkpointsHonest` | Checked by `checkCheckpoints` on every `ConflictResolved` event and every `FetchCheckpointed` effect: the checkpoint list the Syncer settles on is no longer than the chain's, and each entry is the honest checkpoint. |
| `goal` | Checked by `checkGoal` at the end: in tip mode the filter tip equals the block tip, in checkpoint mode the Syncer settled on checkpoints, and with a corrupted tip the store was reported as disagreeing with the peers. |
| `bounded`, `liveness`, `syncer`, `stop` | The run reaches its goal within the effect and heal bounds, the Syncer does not stop with work left, and `blockManager.Stop` returns no error. |

### Corpus, campaigns and the nightly run

`TestCFHeaderPeerSwarmDST` runs `cfhCorpus`, 13 seeds drawn from the
generator with `-cfh.seed=7`, and `cfhRegressionSeeds`, each twice. The 6
regression seeds each found a bug or killed a mutant, and keep doing so
whatever the generator draws. `TestCFHeaderPeerSwarmDSTSwarm` derives each seed
from a PCG generator seeded with `-cfh.seed` (default 1): 2 to 65 random
bytes, with the lag bit cleared unless `-cfh.lag` is set. It runs
`-cfh.swarm` seeds (default 64) and prints the failing seed with its run
count. `TestCFHeaderPeerSwarmDSTReplay` runs the `-cfh.replay` hex seed
twice, logs the world log, and with `-cfh.log` sets production logging to
debug.

`FuzzCFHeaderPeerSwarmDST` seeds the fuzzer with the corpus and regression
seeds, clears the lag bit as the swarm does, and reruns one input in sixteen
(keyed by the first byte of its SHA-256) to compare the two results. A failing
input is written under `testdata/fuzz/FuzzCFHeaderPeerSwarmDST`.
`TestCFHeaderPeerSwarmHonestLag` runs `cfhLagSeed` with the lag class on and
requires a `filterOnHonestChain` failure, so the harness is shown to still
find the residual the default swarm leaves out.

The `dst-nightly` workflow runs `FuzzCFHeaderPeerSwarmDST` in its fuzz
matrix for 20 minutes with a cached corpus, and its `cfh-swarm` job runs four
campaigns of 200,000 seeds each under a 40-minute timeout, with generator
seed `run_number * 16 + n` for `n` in 1 to 4, as the header swarm does.

### Known gaps

- **Honest lag is out of the default swarm.** If no honest peer has a block
  when production asks for it, a byzantine reply can meet the quorum and be
  written. The quorum does not close that case, so `cfhLag` stays off unless
  `-cfh.lag` is set, and `TestCFHeaderPeerSwarmHonestLag` records it.
- **A peer dropped but not counted as departed is not found blind.** With the
  line in `banAndDisconnect` that adds an unresponsive peer to the departed
  set removed, the generic swarm on generator seed 1 does not fail within
  20,000 runs. `TestCFHeaderQuorumRemembersDeparted` covers that case.
- **The silent checkpoint peer is found by the fuzz target only.** With
  `resolveConflict` and `resolveCFHeaderMismatches` again removing the
  checkpoint list of a peer that missed a follow-up query, the fuzz target
  found a `checkpointsHonest` failure, kept as the last regression seed, but
  the generic swarm on generator seed 1 does not fail within 20,000 runs.
  `TestResolveConflictKeepsSilentPeersList` covers it.
- **The checkpointed fetch is not driven.** It goes through the query
  dispatcher, which is `mockDispatcher` here, so a checkpoint-mode run ends
  once the Syncer settles on checkpoints.
- **One chain, no reorgs.** The fixture has one chain, `GetBlock` always
  serves it, and blocks only extend the tip. Block header sync is replaced
  by `headersSynced` returning true.
- **Few store faults, no RTT.** The in-memory stores never fail, and the
  only corruption is a zero filter header at the tip. Every `cfhConn`
  reports `LastPingMicros` as 0.
- **A byzantine majority with a corrupted tip.** With two or more byzantine
  peers that agree with a corrupted tip and outnumber the honest replies of
  a round, `checkPrevFilterHeaders` bans the honest peers by design, so the
  corrupted-tip mode allows one byzantine peer. A tie is still reached: when
  one of two honest peers leaves mid-round, the byzantine peer agreeing with
  the store ties the honest peer that answers, and a ban on a tie fails
  `honestNeverBanned`.
- **Wrong stop hash checkpoints.** A checkpoint reply for another stop hash
  gives a byzantine peer nothing a forged list for the right one doesn't,
  so the mutant of that check in `getCheckpts` survives.

## Other layers

`TestHeaderSyncFSMProperties` in `headersync/fsm_prop_test.go` drives
`HeaderSyncFSM` directly with `pgregory.net/rapid` state-machine actions:
peers join, leave and change state, and ranges are planned, assigned,
started, stolen, completed (validly, invalidly, or with a stale epoch),
committed, requeued and invalidated. After every action it checks the tip,
range ownership, lease epochs, non-overlapping live ranges, the commit order,
and that the FSM's counters match its tables.

The P header model, `tcHeaderSyncExplore` in
`p-models/neutrinoheadersync/test/header_sync_explore.p`, runs three peer
machines and an explorer that picks scheduler and peer events with `choose`.
Each peer sends bounded valid, invalid and stale replies. The
`HeaderSyncSafety` monitor checks a monotonic tip, single ownership and
ordered commits. `HeaderSyncLiveness` is a hot state from the start of
exploration until sync completes, so a schedule that never finishes fails.
Header contents and contextual validity are abstract inputs to P, and the
model treats storage as atomic; the DST covers both.

`TestHeaderSyncDSTExhaustive` runs a fixed recovery story through the
headersync manager and peers over all 1,024 combinations of four fault flags,
eight latencies and eight deadlines. Querysync's JSON trace recorder preserves
nanosecond RTTs, so replays keep peer ordering when samples differ by less
than a millisecond. Those are Go scheduler traces, not P checker schedules.

## Known gaps

- **No reorg in the filter peer swarm.** The filter peer swarm drives
  `cfHeaderSync` and the query work manager, but over one fixed chain. So the
  producer-side invariant is unchecked: after a reorg, every stored filter
  header's block hash must equal the block-header store's hash at that
  height. The chain store rollback on the block handler and `cfHeaderSync`
  both write the filter-header store today. Tracked in
  [#416](https://github.com/lightninglabs/neutrino/issues/416).
- **Notification order is recorded, not asserted.** A connected notification
  for an old-fork block can reach subscribers after its disconnected
  notification.
- **SQL stores are a non-goal for the DST.** In-memory stores keep a run
  under a millisecond, which is what makes swarm campaigns of hundreds of
  thousands of seeds practical. The SQL stores implement the same contract,
  including contiguous writes, and their rollback and ambiguous-commit
  behaviour is covered by their own tests.
- **P scenarios are not derived from DST traces**, and the query model has no
  exploration test.
