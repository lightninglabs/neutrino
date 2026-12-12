# Bitcoin Core Peer Behaviour and the Header Sync DST

lnd#11777 came from a Bitcoin Core behaviour that the header sync DST never
modelled: a node below the minimum chain work answers `getheaders` with an
empty `headers` message and announces nothing. The fault that reproduces it
was added after the bug report. This page goes the other way. It lists every
case in which Core answers a node that syncs headers from it with nothing, a
partial reply, a delay or a disconnect, taken from the Core source, and says
whether the DST in `blockmanager_transport_dst_test.go` models each one.

The audit reads Bitcoin Core v32.0 (`465dde2774`). Line numbers refer to that
tag. Neutrino connects out to Core, so Core sees it as an inbound peer that
sends `getheaders` and never sends `headers`, `sendheaders` or `sendcmpct`.

## How to read the table

- **DST** names the fault class that models the behaviour, by its bit in
  the fault mask, or says why none does.
- **Neutrino** says what the `headersync` driver and the block manager do
  when they meet it.
- Rows marked *unreachable* depend on something neutrino never does.

## Replies to getheaders

The handler is `ProcessMessage` for `GETHEADERS`, at
`src/net_processing.cpp:4629` to `4704`.

| Core behaviour | Source | DST | Neutrino |
| --- | --- | --- | --- |
| A locator longer than `MAX_LOCATOR_SZ` (101) disconnects the peer. | `net_processing.cpp:4634` | Unreachable. A request's locator is its start hash, at most `maxLocatorAnchors` (8) anchors and the store's locator, about 31 hashes on mainnet. | None needed. |
| While it imports or reindexes blocks (`LoadingBlocks`), Core drops the request: no reply ever, and no disconnect. | `net_processing.cpp:4640` | Bit 15, `dstFaultIgnore`. | A range or anchor request times out; the peer is quarantined and disconnected, and its work moves to another peer. A request that an inv drew moves to another peer that announced the block. |
| Releases before v24 dropped the request the same way for the whole of initial block download. | Replaced by the minimum work check in v24 | Bit 15 with bit 13: peers below the minimum work drop requests instead of answering empty. | As above. |
| While its active chain has less than the minimum chain work, Core answers with an empty `headers` message. | `net_processing.cpp:4650` | Bit 13, `dstFaultMinWork`, with bit 12. | The empty reply is not punished. The driver asks the peer again when sync goes idle (lightninglabs/neutrino#479). |
| A null locator returns the header for the stop hash alone, or nothing if Core does not know it. | `net_processing.cpp:4661` | Unreachable: every request carries a locator. | None needed. |
| The reply starts after the newest locator hash on Core's active chain. | `FindForkInGlobalIndex`, `validation.cpp:129` | Modelled by the transport. | Normal sync. |
| If Core knows none of the locator hashes, it answers from genesis. | `validation.cpp:146` | Modelled by the transport. | The driver reads a reply from below the request's start as an orphaned tip or an anchor the peer does not have. |
| If a locator hash is a header Core holds above its active tip on the same branch, Core answers from its tip: an empty reply. A node that downloads headers first holds headers past the blocks it has connected. | `validation.cpp:141` | Not modelled. All simulated peers serve one chain to one height, so the node's tip never passes a peer's. Modelling it needs a height per peer. | An empty reply from a peer that advertises no more than our tip settles a serial request without punishment. |
| A reply stops at 2,000 headers, at the stop hash, or at Core's active tip, whichever comes first. The cap is an option only the fuzz tests set. | `net_processing.cpp:4683` to `4690`, `net_processing.h:53` | Modelled: the wire cap in checkpoint modes, a scaled cap of 4 in discovery modes, and a short reply from a catching-up peer (bit 12). | Partial ranges continue from the last header received. |
| A stop hash that is not on Core's active chain is never reached, so the reply runs to the cap or the tip. | `net_processing.cpp:4688` | Modelled by the transport. | As above. |
| Core resolves a request against its active chain when it processes it. A request taken before Core or neutrino reorged is answered from the old chain. | `net_processing.cpp:4645` to `4704` | Modelled since this change: a request keeps the chain it was resolved on. | Policy gap, below. |

## Announcements

| Core behaviour | Source | DST | Neutrino |
| --- | --- | --- | --- |
| Core announces nothing during initial block download. | `UpdatedBlockTip`, `net_processing.cpp:2295` | Bit 12, `dstFaultCatchUp`: peers serve more headers without announcing them. | A tip probe asks again when sync goes idle. |
| To a peer that never sent `sendheaders`, Core announces a new block with an inv naming only its new tip. Neutrino never sends `sendheaders`, so this is every announcement neutrino gets. | `SendMessages`, `net_processing.cpp:6179` to `6305`; `SENDHEADERS` at `4160` | Bit 14, `dstFaultInvAnnounce`, new. Without it the tip phase announces with a `headers` message, which Core never sends neutrino. | `handleInvMsg` sends one `getheaders` per announced block, to the sync peer or, once current, to the first peer that announced it. |
| After a reorg of more than 8 blocks, Core announces only its tip. | `net_processing.cpp:2303` | Covered by bit 14, since neutrino gets only the tip in any case. | The branch arrives in the reply to the inv's `getheaders`. |
| Core's version message advertises the height of its active tip, not of its best header. | `net_processing.cpp:1671`, `610` | Modelled: a peer advertises the height it serves when it connects. | The advertised height decides sync peer choice and the target. |

## Delays and disconnects

| Core behaviour | Source | DST | Neutrino |
| --- | --- | --- | --- |
| When inbound slots are full, Core evicts an inbound peer, and protects peers that relay blocks and transactions. A light client is among the first to go. | `AttemptToEvictConnection`, `net.cpp:1695` | Bit 2, churn; with bit 14, the first peer to announce a block may be evicted before it answers. | The done-peer path abandons the peer's requests. A request an inv drew moves to another peer that announced the block (fixed here). |
| Core disconnects a peer that has not answered a ping for 20 minutes, or that sent or received nothing for that long. | `net_processing.cpp:5701`, `net.cpp:2041` | Unreachable while neutrino runs: its peers answer pings. | None needed. |
| A full send buffer pauses Core's processing of that peer's messages, and block validation holds `cs_main`, so replies come late. | `net.cpp:1678`, `net_processing.cpp:5454` | Bit 1, stall, delivers replies after their deadline; bit 9 varies the RTT. | Late replies to timed-out requests are recognised as stale. |
| A pruned node advertises `NODE_NETWORK_LIMITED` but still serves every header: the `getheaders` handler has no pruning check. | `net_processing.cpp:4629` to `4704` | Unreachable: neutrino requires `SFNodeNetwork` (`neutrino.go:63`), so it never connects to one. | None needed. |
| Headers presync and the low-work anti-DoS checks apply to headers Core receives. | `src/headerssync.cpp` | Unreachable: neutrino never sends headers. | None needed. |
| A `getcfheaders` or `getcfilters` whose stop hash Core does not know, or may not serve because it is neither on the active chain nor a recently validated stale block, disconnects the peer. Asking a catching-up node for filter headers past its tip therefore drops the connection. | `PrepareBlockFilterRequest`, `net_processing.cpp:3518` | Outside header sync; a candidate for the filter header DST. | Not covered here. |
| Core answers headers that do not connect with a `getheaders` and never penalises them. A branch with less work that connects is stored without penalty. | `HandleUnconnectingHeaders`, `net_processing.cpp:2898` | The reference for the policy gap below. | Neutrino disconnects in both cases. |

## What the new faults found

- **A lost inv request left the block unfetched.** `handleInvMsg` recorded
  the last announced hash it asked for and never cleared it. Core peers
  announce a block within moments of each other, so every inv after the
  first was dropped while its request was in flight. If that peer was then
  evicted, or dropped the request, no inv would ask again, and the node did
  not fetch the block until the next one was announced. The fix keeps the
  peer asked alongside the hash, and when that peer leaves or misses its
  deadline, asks another peer that announced the block.
  `TestHeaderTransportInvRequestLost` fails on the old code in three of its
  four cases.
- **Policy gap: a reply from the chain the peers left costs its sender the
  connection.** A peer that took a request before a reorg that neutrino
  learned of from another peer answers from the old chain. The reply either
  does not connect to the new tip or connects as a branch with less work,
  and neutrino disconnects the peer for either, where Core does neither.
  The DST records such a reply as a `stale_chain` fault, so the swarm keeps
  looking past it.

## Gaps left

- A peer whose node holds our headers but has not connected their blocks
  answers with nothing (the `validation.cpp:141` row). The DST would need a
  chain height per peer.
- In the checkpoint and serial modes, the last checkpoint is at the tip, so
  the node never counts as current and ignores invs from peers other than
  the sync peer. On mainnet the last checkpoint is far below the tip.
- The filter header disconnects in `PrepareBlockFilterRequest` belong in
  the filter peer swarm DST.
