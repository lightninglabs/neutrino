# Sync Architecture

Neutrino keeps three kinds of chain data in step with its peers: block
headers, BIP 158 filter headers, and, on demand, filters and blocks. This
document describes the components that do that work, who owns which state,
and how a request moves from the network to durable storage. It reflects the
code at the tip of the block manager series (#424 through #446, stack #426).

Three package documents go one level deeper, and this overview links to them
rather than repeating them:

- [headersync-architecture.md](headersync-architecture.md): the header sync
  driver, its events and effects, the manager FSM, peers, and sessions.
- [chainstore-architecture.md](chainstore-architecture.md): the chain store
  actor, its commands, rollbacks and reorgs, and the tip feed.
- [filtersync-architecture.md](filtersync-architecture.md): the filter header
  `Syncer`, its executor, checkpoint resolution, and bans.

For how the sync code is tested, see
[deterministic-sync-testing.md](deterministic-sync-testing.md).

## Components

`ChainService` in `neutrino.go` is the public entry point. It owns the peer
set, the persistent stores, and two schedulers: the `blockManager`, which
holds the header executor and starts the filter-header executor
(`cfHeaderSync`), and the query work manager, which serves on-demand filter
and block requests. The two executors share only the config, the chain store
client, the tip feed and the quit signals.

Both sync paths split decisions from I/O the same way. A state machine
(`headersync.Driver` for headers, `filtersync.Syncer` for filter headers)
takes one event and returns the effects to perform, and an executor performs
them and feeds each outcome back as the next event. The block handler is an
actor with one mailbox, and the filter-header executor is a goroutine. Both
state machines, and the per-peer scheduling machines in `headersync` and
`querysync`, are `protofsm` state machines with one state type per state. Every store
write goes through the chain store actor, which publishes the new tips on the
tip feed.

```mermaid
flowchart TB
    subgraph CS["ChainService (neutrino.go)"]
        direction TB
        peers["Peer set<br/>ServerPeer per connection"]
        api["Public API<br/>GetCFilter, GetBlock,<br/>SendTransaction, Rescan"]
    end

    subgraph BM["blockManager (blockmanager*.go)"]
        direction TB
        bh["block handler actor<br/>one mailbox, runs DriverEffects"]
    end

    subgraph CST["chainstore"]
        direction TB
        csa["chain store actor<br/>BlockCommit, Reorg, FilterCommit"]
        feed["TipFeed<br/>block and filter tips"]
    end

    subgraph CF["cfHeaderSync (filter_sync.go)"]
        direction TB
        cfh["filterSyncLoop goroutine<br/>filtersync.Syncer"]
    end

    subgraph HS["headersync.Runtime"]
        direction TB
        drv["Driver<br/>protofsm machine"]
        parts["Controller, Session,<br/>Manager with HeaderSyncFSM,<br/>Peer per peer, querydispatch"]
    end

    subgraph QS["querysync/workmanager"]
        direction TB
        disp["dispatcher goroutine<br/>job heap, workers"]
        qsched["querysync.Scheduler<br/>wraps SchedulerFSM"]
        wk["worker goroutine per peer"]
    end

    subgraph ST["Stores"]
        direction TB
        bhs["BlockHeaderStore"]
        fhs["FilterHeaderStore"]
        fdb["FilterDatabase"]
        ban["banman.Store"]
    end

    peers -- "headers, inv" --> bh
    peers -- "cfheaders, cfilter, block" --> wk
    api --> disp
    bh -- "ProcessEvent(Inbound or event, View)" --> drv
    drv -- "effects" --> bh
    drv --> parts
    bh -- "BlockCommit, Reorg" --> csa
    cfh -- "FilterCommit" --> csa
    csa --> bhs
    csa --> fhs
    csa -- "SetBlockTip,<br/>PublishFilterHeaders" --> feed
    feed -- "Wait" --> cfh
    cfh -- "batch queries" --> disp
    disp --> qsched
    disp --> wk
    api --> fdb
    peers -- "BanPeer" --> ban
```

The headersync parts behind the driver are mapped in
[headersync-architecture.md](headersync-architecture.md#components).

The stores have two interchangeable backends. The legacy backend keeps block
headers and filter headers in append-only flat files indexed by a bbolt
database, and keeps filters and bans in bbolt. The SQL backend keeps all four
in one SQLite or PostgreSQL database. `NewChainService` selects the SQL
backend when `Config.SQLConfig` is set; the sync code above the store
interfaces is the same for both.

### Responsibilities

| Package or type | Owns | Does not own |
| --- | --- | --- |
| `blockManager` | The block handler actor (`blockmanager_actor.go`), whose single mailbox takes every peer message, deadline, timer and chain store result, and which executes the driver's effects: peer I/O for headers, timers, chain store submissions, and starting both executors | Sync decisions and header validation (in `headersync.Driver`), filter-header sync (in `cfHeaderSync`), store writes and block notifications (in `chainstore`) |
| `headersync.Driver` | Every header sync decision: request and timer bookkeeping, staged payloads, peer cooldowns, range IDs, and `TipState` (the `headerList` validation cache and checkpoint cursor). A two-state `protofsm` machine (idle and commit pending) whose outbox is the list of `DriverEffect`s; in the commit pending state it holds back peer messages and request deadlines until the chain store answers | Goroutines, I/O, and the executor's state, which arrives as a `View` with each event |
| `cfHeaderSync` | The `filtersync.Syncer` loop and its effects: tip feed waits, retries, the checkpointed and uncheckpointed cfheader rounds, conflict resolution, and banning peers that send bad filter headers | Header sync, block notifications, store writes (submitted to `chainstore`) |
| `headersync.HeaderSyncFSM` | Anchors, header ranges and their lease epochs, per-peer range queues, the committed tip known to the scheduler | Goroutines, timers, I/O, header payloads |
| `headersync.Manager` | The FSM, run on the caller's goroutine; mirrors peer and range changes into the dispatch controller | Policy decisions, which live in the FSM and `Controller` |
| `headersync.Peer` | One peer's scheduling state (ready, busy, blocked, quarantined, down) as a `protofsm` machine, with RTT, rank, and active range | The wire request itself, which `blockManager` sends |
| `headersync.Controller` | Planning policy: checkpoint and frontier ranges, anchor discovery spans, hedged peer choice, invalidation fan-out, replanning | Any state of its own |
| `headersync.Session` | In-flight range and anchor requests with their timers, stale requests, staged header payloads, peer cooldowns, range ID allocation | Range state, which lives in the FSM |
| `headersync.Runtime` | Construction and shutdown of the driver, manager and peers, and the peer map under its own mutex | Message routing; `blockManager` reaches the parts through the driver |
| `chainstore` | Serializing every write to the block and filter header stores on one actor, retaining a rollback until it finishes, verifying ambiguous writes, and the `TipFeed` of published block and filter tips | Header validation, sync policy |
| `filtersync.Syncer` | The filter-header sync phase, as a `protofsm` machine with one state type per `Phase`, and every decision of a pass: when to wait, fetch checkpoints, resolve conflicts, fetch headers, or retry | Network rounds, store writes, and bans, which `cfHeaderSync` performs as effects |
| `headersync/querydispatch` | Adapting a private querysync scheduler to choose range owners and steal unstarted ranges | Header validation, leases, commit order |
| `querysync/workmanager` | The production `query.WorkManager`: the job heap, per-peer workers, retries, timeouts, cooldowns, quarantine, and a `querysync.Scheduler` consulted only from its dispatcher goroutine | Message encoding and response matching, which each `query.Request` supplies |
| `querysync.SchedulerFSM` | Pure peer scheduling state: per-peer snapshots, owner selection, steal selection | Concrete jobs, which the dispatcher keeps |
| `querysync.Scheduler` | A synchronous wrapper of `SchedulerFSM` that records `SchedulerTrace` and `SchedulerEvents` for a single calling goroutine | Locking; the dispatcher goroutine is its only caller |
| `protofsm` | A generic synchronous state machine that returns outbox messages instead of sending them | Actors or goroutines |

## Startup

`NewChainService` builds the stores and schedulers in a fixed order. The
order matters because `blockManager` reads the durable tips while it
constructs the headersync runtime.

```mermaid
sequenceDiagram
    autonumber
    participant App as Caller (lnd, btcwallet)
    participant CS as ChainService
    participant SQL as sqldb.Backend
    participant St as Stores
    participant WM as querysync workmanager
    participant BM as blockManager
    participant RT as headersync.Runtime

    App->>CS: NewChainService(cfg)
    CS->>WM: NewWorkManager(ConnectedPeers, Ranking, ...)
    alt cfg.SQLConfig set
        CS->>SQL: NewBackend(dataDir, cfg, legacy import)
        SQL->>SQL: run schema migrations
        SQL->>SQL: run legacy import (migration 2), if registered
        CS->>St: NewSQLFilterStore, NewSQLBlockHeaderStore,<br/>NewSQLFilterHeaderStore
    else walletdb backend
        CS->>St: filterdb.New, NewBlockHeaderStore,<br/>NewFilterHeaderStore
    end
    CS->>BM: newBlockManager(stores, workManager, BanPeer, ...)
    BM->>St: ChainTip() for both header chains
    BM->>RT: querydispatch.NewRuntime(tip, checkpoints)
    RT->>RT: seed committed tip and checkpoint anchors
    CS->>St: open ban store (SQL or walletdb)
    App->>CS: Start()
    opt cfg.HeadersImport set
        CS->>St: chainimport headers
        CS->>BM: ResetHeaderState() rebuilds runtime at new tip
    end
    CS->>BM: Start()
    BM->>RT: Start() manager, peers, dispatch
    Note over BM: block handler actor starts, cfHeaderSync's filterSyncLoop waits for first peer
    CS->>WM: Start()
    Note over CS: connection manager and peerHandler start last
```

## Block header sync

Block header sync has two paths. The parallel path splits the chain into
ranges of up to 2,000 headers and downloads them from several peers at once.
The serial path asks one sync peer for headers after a block locator, one
`getheaders` round trip at a time.

`startSync` tries the parallel path first. `blockManager` falls back to the
serial path in three cases:

- The network is simnet or regtest (`allowSerialHeaderFallback`). Those test
  networks usually have one peer, and the parallel path needs several peers
  to confirm discovered anchors.
- The parallel path could neither plan a range nor start anchor discovery.
- The node has caught up. New blocks announced by `inv` or unsolicited
  `headers` messages go through `handleHeadersMsgWithPeers`, which also
  handles reorgs by submitting a `chainstore.Reorg` to the chain store actor.

### Anchors and ranges

An anchor is a height and hash that the scheduler can use as a range
boundary. Checkpoints from the chain parameters and the committed tip are
trusted anchors. Past the last checkpoint, the scheduler discovers anchors by
asking peers for headers. A discovered anchor becomes usable once
`AnchorConfirmationsRequired` peers have reported the same hash; production
uses one confirmation and asks up to four peers in parallel, so a single slow
peer does not set the pace.

A range is the half-open interval `(StartHeight, StopHeight]` between two
confirmed anchors. `StartHash` is the locator for the `getheaders` request and
`StopHash` is the hash the last header must have. The FSM tracks each range
through these states:

```mermaid
stateDiagram-v2
    [*] --> Queued: PlanRange,<br/>PlanConfirmedAnchorRanges,<br/>ReplanRange (new ID)
    [*] --> Staged: StageDiscoveredRange<br/>(discovery reply ends<br/>on a confirmed anchor)
    Queued --> Owned: AssignRange<br/>(epoch + 1)
    Owned --> Active: StartRange<br/>(peer becomes busy)
    Owned --> Owned: StealRange<br/>(new owner, epoch + 1)
    Active --> Owned: StealRange from a blocked<br/>or quarantined peer (epoch + 1)
    Owned --> Queued: RemovePeer (epoch + 1)
    Active --> Queued: RemovePeer (epoch + 1)
    Active --> Staged: CompleteRange, valid,<br/>owner and epoch match
    Active --> Failed: CompleteRange, invalid
    Staged --> Committed: CommitReadyRanges<br/>(start connects to tip)
    Staged --> Failed: InvalidateRange<br/>(contextual check failed)
    Queued --> Stale: InvalidateRange removed<br/>an anchor it depends on
    Owned --> Stale: InvalidateRange
    Active --> Stale: InvalidateRange
    Committed --> [*]
    Failed --> [*]: span replanned<br/>under a new ID
    Stale --> [*]
```

`AdvanceCommittedTip` also moves ranges into terminal states. When the
durable tip moves past a range without going through `CommitReadyRanges`, for
example because the serial path wrote headers, every range that ends at or
below the new tip becomes Committed and every range that straddles it becomes
Stale.

### Leases

Every range carries a `LeaseEpoch`. The FSM increments it whenever ownership
changes: on assignment, steal, requeue, discovery staging, and invalidation.
It does not change when an owned range starts. `CompleteRange` accepts a
reply only if the reply's peer, epoch, and the range's Active state all
match. A reply from a peer whose lease was revoked is reported as stale and
dropped, so a slow peer cannot overwrite the work of the peer that replaced
it.

`Session` adds the wire-level half of the lease. Each in-flight request is
identified by peer, request ID, range ID, and epoch, and its timeout timer
fires only if that identity still matches. A request that timed out is kept
as a `StaleRequest` until it expires, so a late reply is consumed there
instead of being treated as an unsolicited `headers` message.

### From plan to durable commit

```mermaid
flowchart LR
    plan["Plan<br/>Controller.PlanCheckpointRanges<br/>or PlanFrontierRanges"]
    disc["Anchor discovery<br/>hedged getheaders<br/>to up to 4 peers"]
    assign["Assign<br/>Controller.AssignQueuedRanges<br/>querysync picks owner"]
    req["Request<br/>Peer.RequestRange<br/>getheaders(StartHash, StopHash)"]
    recv["Receive<br/>Session.FinishRangeHeaders<br/>ValidateHeaderRange"]
    stage["Stage<br/>Peer.CompleteRange<br/>Session.StageRange"]
    commit["Commit<br/>ReadyRanges, checkHeaderSanity,<br/>BlockHeaders.WriteHeaders"]
    ack["Acknowledge<br/>Controller.CommitReadyRanges<br/>drop staged payloads"]

    plan -- "no confirmed anchors" --> disc
    disc -- "anchor confirmed" --> plan
    disc -- "reply ends on anchor" --> stage
    plan --> assign --> req --> recv --> stage --> commit --> ack
    recv -- "invalid structure" --> quarantine["Quarantine peer,<br/>replan span"]
    commit -- "contextual check fails" --> inval["Controller.InvalidateRange"]
    commit -- "store error" --> retry["1s commit retry"]
    retry --> commit
    ack --> plan
```

1. **Plan.** The driver's `Continue` and `BeginSync` events call
   `Controller.PlanCheckpointRanges` while a checkpoint lies ahead and
   `PlanFrontierRanges` after the last checkpoint. Both first reconcile the FSM with the durable tip through
   `AdvanceCommittedTip`, then create Queued ranges between adjacent
   confirmed anchors.
2. **Discover.** If no range can be planned and the remaining span exceeds
   one range, the controller picks a discovery span starting at the furthest
   confirmed anchor and asks up to four peers for it. A reply that is
   structurally valid confirms its last header as an anchor. If the reply
   also ends on a confirmed anchor, its headers are staged directly.
3. **Assign and request.** `AssignQueuedRanges` hands out up to four ranges
   per peer. The private querysync scheduler chooses the owner. When a peer
   is idle, its `Peer` starts its next owned range and `blockManager`
   sends `getheaders` with the range's start hash as the locator and its stop
   hash as the stop hash. An idle peer with no owned ranges asks to steal
   unstarted work from a slower peer.
4. **Receive.** `ValidateHeaderRange` checks only structure: the first
   header connects to `StartHash`, the headers connect to each other, and the
   last header is `StopHash`. A peer that fails this check is quarantined and
   its span is replanned.
5. **Stage.** A valid range becomes Staged and its headers go into
   `Session`. Ranges can be staged out of order, because peers answer at
   different speeds.
6. **Commit.** The driver's commit step takes the chain of Staged ranges
   that connects to the committed tip, runs the contextual checks in
   `TipState.PrepareRangeHeaders` (proof of work, difficulty, timestamps,
   checkpoints), and emits a `SubmitRangeCommit` effect, which moves the
   driver to its commit pending state. The block handler submits the batch to
   the chain store actor, which writes it to `BlockHeaderStore` and posts the
   result to the handler's mailbox, where it becomes a `RangesCommitted`
   event. While the commit is in flight, the driver defers peer messages and
   deadlines, and anchor discovery keeps working on the rest of its span. Only this step makes headers
   visible to the rest of neutrino.
7. **Acknowledge.** `Controller.CommitReadyRanges` advances the FSM tip,
   prunes anchor requests at or below it, and the staged payloads are
   deleted.

If a staged range fails the contextual checks, `InvalidateRange` marks it
Failed. Every untrusted anchor between that range and the next trusted
anchor is deleted, every range that depends on one of those anchors becomes
Stale, and the peers holding revoked leases are told to drop them. Trusted
checkpoints, the committed tip, and work beyond the next checkpoint are
unaffected. If the store write fails instead, the staged ranges are kept and
a one-second timer retries the commit, so a recovered store does not need
another network reply to drain staging.

### Peer scheduling states

Both headersync and querysync model a peer with the same five states.

```mermaid
stateDiagram-v2
    Ready --> Busy: range or job assigned
    Busy --> Ready: completed, stolen,<br/>or Ready event
    Ready --> Blocked: send would block
    Busy --> Blocked: send would block<br/>(keeps active work)
    Ready --> Quarantined: invalid reply or<br/>repeated non-response
    Busy --> Quarantined: (keeps active work)
    Blocked --> Ready
    Quarantined --> Ready: cooldown expired
    Ready --> Down: disconnected
    Busy --> Down: disconnected
    Blocked --> Down
    Quarantined --> Down
```

Work held by a Blocked or Quarantined peer can be stolen even after it has
started. Work held by a Ready or Busy peer can be stolen only before it
starts.

## On-demand queries

`GetCFilter` and `GetBlock`, and therefore rescans, send their requests
through `ChainService.workManager`, which is the querysync work manager. A
caller submits a batch of `query.Request` values and waits on an error
channel. Each request carries its own wire message and a `HandleResp`
function that matches responses and reports progress.

```mermaid
sequenceDiagram
    autonumber
    participant C as Caller (GetCFilter)
    participant D as Dispatcher goroutine
    participant M as querysync.Scheduler
    participant W as Worker (one per peer)
    participant P as Peer

    C->>D: Query(requests, options)
    D->>D: push one job per request on the heap
    D->>M: syncPeers (AddPeer per worker),<br/>AssignLocalTask
    M-->>D: owner = peer with most spare capacity
    D->>D: append job to owner's local queue
    D->>W: NewJob() (non-blocking send)
    W->>P: wire message
    P-->>W: response(s)
    W->>W: HandleResp until Finished,<br/>reset timer on Progressed
    W-->>D: jobResult
    alt success
        D->>D: reward peer, decrement batch counter
        D-->>C: nil once every job finished
    else timeout, disconnect, notfound
        D->>D: punish peer, cooldown, requeue job<br/>with doubled timeout
        D-->>C: error after NumRetries attempts
    end
    opt Run returns (peer disconnected)
        W-->>D: workerExits
        D->>D: removeWorker, queued jobs back on the heap
    end
```

The `dispatcher` struct (`dispatcher.go`) is owned by one goroutine and has
a handler method per event: `handleNewPeer`, `handleWorkerExit`,
`handleResult`, `handleNewBatch`, `handleProgressWake`, `handleBatchTimeout`,
and `handleRetryTick`. It owns all concrete jobs and one `activeWorker` per
peer, which is the only record of the peer's state. Before each decision,
`syncPeers` rebuilds the `querysync.Scheduler` snapshots from the workers,
and every batch is torn down through `completeBatch` or `cancelBatch`. A
worker runs one job at a time. Each peer can hold at most four jobs,
counting its active job and its local queue. The owner for a new job is the
peer with the most spare capacity, with ties broken by lower load, then
better rank, lower RTT, and peer ID. The per-attempt timeout is eight times
the peer's last RTT, clamped between 2 and 32 seconds.

When a peer runs out of local work, it steals from another peer. Blocked and
quarantined peers are drained first and lose all their queued work. Ready and
busy peers with more than one queued job come next and keep one. The thief
takes as many jobs as it has spare capacity for, from the front of the
donor's queue.

A failed attempt puts the peer in a 30-second cooldown and lowers its rank.
On the third timeout or disconnect, the peer is quarantined for ten minutes
and reported through `OnPeerUnresponsive`, which bans it. A peer that
becomes quarantined, or enters the hard cooldown that follows a timeout or
`ErrPeerNotFound`, returns its unstarted local jobs to the heap immediately
(`releaseLocalWork`). When a worker's `Run` method returns, the worker sends
itself on `workerExits` and the dispatcher removes it at once, so a
disconnected peer holds no jobs.

These states fall back to the peers they hold back. When every connected
peer is blocked for a job, the job goes to a peer in soft cooldown, then to
one in the hard cooldown that follows a timeout, and last to a quarantined
one. A node with a single peer therefore retries that peer at once after a
timeout, with the doubled timeout. The cooldown that follows
`ErrPeerNotFound` is the exception: it is not relaxed, since that failure
returns as fast as the peer answers, so a job can wait for it to end.

The all-peer filter-header checks (`getCheckpts` and the uncheckpointed
`getcfheaders` round) go through the work manager's `Broadcaster` interface
(`querysync/workmanager/broadcast.go`), which sends one message to every
connected peer and hands each reply to the caller. Transaction broadcast is
separate: `SendTransaction` hands the transaction to `pushtx.Broadcaster`.

## Filter header sync

The `cfHeaderSync` executor (`filter_sync.go`) runs the `filterSyncLoop`
goroutine, which syncs regular filter headers behind the block header tip. It
holds the shared config, the chain store client, a pointer to the block
manager's tip feed, `BlockHeadersSynced` as a function, the filter genesis
header and the quit signals, and no reference to the `blockManager`.

A `filtersync.Syncer` decides what to do next: it takes one event (tips
changed, tip read, checkpoints fetched, conflict resolved, a fetch finished, a
retry elapsed, quit) and returns the effects to perform (wait on the tip feed,
read the tip, fetch, resolve, sleep, poll quit). The loop performs them on its
own goroutine, the network rounds included, and feeds each outcome back as the
next event. Block header commits wake it through the chain store's tip feed.

```mermaid
flowchart TB
    wait["Wait until filter tip lags the header tip<br/>by a checkpoint interval, or headers are synced"]
    cp["getCheckpts<br/>getcfcheckpt to all peers"]
    resolve["resolveConflict<br/>compare with hardcoded checkpoints,<br/>other peers, and the store"]
    bad["detectBadPeers,<br/>resolveFilterMismatchFromBlock<br/>ban peers that sent wrong headers"]
    batch["getCheckpointedCFHeaders<br/>one getcfheaders per 2,000 headers,<br/>one querysync batch"]
    check["handleResponse<br/>check against bracketing checkpoints"]
    write["chainstore.Store.writeFilterHeaders<br/>contiguous batches, up to 32 msgs per tx"]
    tip["getUncheckpointedCFHeaders<br/>near the tip: one getcfheaders to all peers"]
    ntfn["BlockConnected per header<br/>to blockntfns subscribers"]

    wait --> cp --> resolve
    resolve -- "peers disagree" --> bad --> resolve
    resolve -- "agreed checkpoints" --> batch --> check
    check -- "mismatch: ban, retry elsewhere" --> batch
    check --> write --> ntfn
    write -- "past last checkpoint" --> tip --> write
    ntfn --> wait
```

1. **Checkpoints.** `getCheckpts` asks every peer for its filter-header
   checkpoints (`getcfcheckpt`). `resolveConflict` compares them with the
   hardcoded checkpoints, with each other, and with what is already stored.
   When peers disagree, the conflicting filter headers are fetched, and the
   filter and block are fetched if needed to decide which headers are
   correct. Peers that sent incorrect headers are banned.
2. **Checkpointed range.** `getCheckpointedCFHeaders` builds one
   `getcfheaders` request per 2,000 headers and submits the whole set as one
   querysync batch. Each response is checked against the two checkpoints that
   bracket it; a peer whose response does not match is banned and the request
   is retried with another peer. Responses can arrive out of order, so
   verified responses are buffered and written in contiguous batches.
3. **Past the last checkpoint.** `getUncheckpointedCFHeaders` sends one
   `getcfheaders` to every peer and collects replies for two seconds or until
   every peer has answered. Waiting for all peers keeps a fast majority from
   hiding a timely conflicting reply. Peers whose reply does not connect to
   the stored filter header are banned, per-height mismatches are settled by
   fetching the filter and block, and the longest surviving reply is written.

### Notifications

`chainstore.Store` sends every block notification, on the chain store actor's
goroutine. `writeFilterHeaders` advances the tip feed's filter tip after each
filter-header write and sends one `BlockConnected` per header, so a block is
reported as connected only once its filter header is durable. `rollBackBlocks`,
or `settleInterruptedStep` when it resumes an interrupted removal, sends one
`BlockDisconnected` per removed block, only after that block has left the store.
`blockntfns.SubscriptionManager` fans both out to subscribers and uses
`NotificationsSinceHeight` to replay a backlog, bounded by the tip feed's filter
tip.

## Storage

Four store interfaces sit between the sync code and disk:
`headerfs.BlockHeaderStore`, `headerfs.FilterHeaderStore`,
`filterdb.FilterDatabase`, and `banman.Store`. Each has a legacy
implementation and a SQL implementation.

| Interface | Legacy (`Config.Database`) | SQL (`Config.SQLConfig`) |
| --- | --- | --- |
| `BlockHeaderStore` | `block_headers.bin` flat file, bbolt hash index | `headerfs.SQLBlockHeaderStore`, table `block_headers` |
| `FilterHeaderStore` | `reg_filter_headers.bin` flat file, bbolt hash index | `headerfs.SQLFilterHeaderStore`, table `filter_headers` |
| `FilterDatabase` | bbolt bucket `filter-store/regular` | `filterdb.SQLFilterStore`, table `regular_filters` |
| `banman.Store` | bbolt bucket `ban-store` | `banman.SQLBanStore`, table `banned_peers` |

### SQL schema

```mermaid
erDiagram
    chain_tips {
        int chain_type PK "0 = block headers, 1 = filter headers"
        blob tip_hash
        int tip_height
        timestamp updated_at
    }
    block_headers {
        int height PK
        blob block_hash UK
        blob raw_header "80 bytes"
    }
    filter_headers {
        int height PK
        blob block_hash UK
        blob filter_hash "32-byte filter header"
    }
    regular_filters {
        blob block_hash PK
        blob filter_bytes "empty means nil filter"
    }
    banned_peers {
        int id PK
        blob ip_net UK
        timestamp expiration
        int reason
    }
```

The two header chains have no foreign key between them because they advance
independently: the filter-header tip trails the block-header tip during sync.
Each write updates its data rows and the matching `chain_tips` row in one
transaction, so the stored tip always agrees with the stored rows.

`sqldb.NewBackend` opens one SQLite file (`<DataDir>/neutrino.sqlite`) or one
PostgreSQL connection, runs the schema migrations recorded in
`neutrino_migrations`, and builds one transaction executor per domain:
headers, filters, and bans. The two header stores share the header executor.
On SQLite, a `WriteHeaders` call of about 2,000 headers becomes 32-row
multi-value inserts inside one transaction. The SQLite profile uses WAL with
`synchronous=NORMAL`; a power loss can drop the most recent commits, which
neutrino tolerates because headers can be downloaded again.

`SQLBlockHeaderStore` keeps an 8,192-entry read cache. A miss in
`FetchHeaderByHeight` reads the next 2,048 headers in one query and caches
them, which serves the sequential reads of rescans and filter-header sync.
`RollbackBlockHeaders` clears the cache after its transaction commits, while
holding the store's write lock, so no reader sees a rolled-back header.

### Importing legacy data

When the caller supplies `Config.LegacyImport`, migration version 2 copies
the legacy data into SQL:

```mermaid
sequenceDiagram
    autonumber
    participant NB as sqldb.NewBackend
    participant Imp as runLegacyImport
    participant Files as .bin flat files
    participant Bolt as bbolt (walletdb)
    participant DB as SQL tables

    NB->>Imp: programmatic migration 2
    Imp->>DB: truncate target tables
    Imp->>Files: read block_headers.bin
    Imp->>DB: insert block_headers in batches
    Imp->>Files: read reg_filter_headers.bin
    Imp->>DB: insert filter_headers in batches
    Imp->>DB: upsert both chain_tips rows
    Imp->>Bolt: read filter-store/regular
    Imp->>DB: insert regular_filters
    Imp->>Bolt: read ban-store
    Imp->>DB: insert banned_peers
    Imp->>DB: verify tips and genesis
    Imp->>Files: rename .bin to .bak
    NB->>DB: record version 2
```

The import truncates its target tables first, so a run that returns an error
can be retried from scratch. The bbolt database is opened read-only and left
in place.

## Concurrency

Each piece of mutable sync state has one owner goroutine.

| Goroutine | Owns |
| --- | --- |
| Block handler actor | The driver, `TipState`, `Session`, the sync peer, header request timers, and through the driver the headersync manager (`HeaderSyncFSM`, the private dispatch `querysync.Scheduler`) and every peer's scheduling state; none of them takes a lock or runs a goroutine of its own |
| chain store actor | The header stores' write side, the retained rollback, and the published tips |
| `cfHeaderSync.filterSyncLoop` | The `filtersync.Syncer`: filter-header sync progress and phase |
| querysync dispatcher | The job heap, batches, `activeWorker` map, and the query `querysync.Scheduler` |
| query worker, one per peer | The job it is running |

Timers created with `time.AfterFunc` for range timeouts, anchor timeouts,
commit retries, and the bootstrap delay only post a message to the block
handler's mailbox. So does the chain store's reply to a header mutation. They never touch sync state directly.

Every driver event from the block handler uses a five-second deadline,
including each follow-up event of an effect. The
headersync manager and peers run on the block handler without a lock and don't
check the deadline, so a deadline can't split an event's messages or expire
between a message applying and its reply arriving. A driver event handler
never calls `Driver.ProcessEvent` itself, since the machine's lock is not
reentrant; a handler that needs a follow-up emits a `Then` effect, which the
block handler runs from an agenda loop after the effects before it.
