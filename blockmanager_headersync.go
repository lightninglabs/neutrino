package neutrino

// This file holds the header executor's side of header sync: it registers
// peers with the driver, reports request deadlines to it, and finishes the one
// chain store mutation in flight by handing its outcome to the driver.

import (
	"container/list"
	"context"
	"time"

	"github.com/btcsuite/btcd/chaincfg/v2"
	"github.com/lightninglabs/neutrino/chainstore"
	"github.com/lightninglabs/neutrino/headerlist"
	"github.com/lightninglabs/neutrino/headersync"
)

func (b *blockManager) headerSyncOpCtx() (context.Context,
	context.CancelFunc) {

	return context.WithTimeout(b.quitCtx, headerSyncOpTimeout)
}

func (b *blockManager) registerHeaderSyncPeer(sp *ServerPeer) {
	if b.headerSync == nil {
		return
	}

	peerID := sp.Addr()
	rtt := time.Duration(sp.LastPingMicros()) * time.Microsecond
	outcome := b.handleDriverEvent(nil, headersync.PeerConnected{
		Peer: headersync.PeerSnapshot{
			ID:    peerID,
			Rank:  headerSyncPeerRank(sp),
			RTT:   rtt,
			State: headersync.PeerReady,
		},
	})
	if outcome.err != nil {
		log.Warnf("Unable to start headersync peer for %s: %v",
			peerID, outcome.err)
	}
}

// quarantineHeaderSyncAddress asks the node to stop using a peer's address for
// a short time.
func (b *blockManager) quarantineHeaderSyncAddress(peerID string) {
	if b.cfg.QuarantinePeer != nil {
		b.cfg.QuarantinePeer(peerID, defaultHeaderPeerQueryQuarantine)
	}
}

// armHeaderCooldownWake arms one wakeup for the earliest peer cooldown expiry,
// unless one is already armed.
func (b *blockManager) armHeaderCooldownWake(until time.Time) {
	if b.headerCooldownTimer != nil {
		return
	}

	b.headerCooldownID++
	generation := b.headerCooldownID
	b.headerCooldownTimer = time.AfterFunc(time.Until(until), func() {
		b.post(&headerSyncCooldownMsg{generation: generation})
	})
}

// armHeaderTipProbe arms the tip probe while the tip is not current, unless
// it is already armed. A probe that finds work in flight does nothing, and the
// message it arrives in arms the next one.
func (b *blockManager) armHeaderTipProbe() {
	if b.headerTipProbeTimer != nil || b.BlockHeadersSynced() {
		return
	}

	b.headerTipProbeID++
	generation := b.headerTipProbeID
	b.headerTipProbeTimer = time.AfterFunc(headerTipProbeInterval, func() {
		b.post(&headerTipProbeMsg{generation: generation})
	})
}

// cancelHeaderTipProbe stops a pending tip probe.
func (b *blockManager) cancelHeaderTipProbe() {
	if b.headerTipProbeTimer != nil {
		b.headerTipProbeTimer.Stop()
		b.headerTipProbeTimer = nil
		b.headerTipProbeID++
	}
}

// probeHeaderTip asks a connected peer for the headers past our tip when the
// tip is not current and no header work is in flight. Header sync counts
// itself done once the sync peer has nothing past our tip, and only a block
// announcement or a new peer restarts it. A peer that is itself still syncing
// announces no blocks, and the height it advertised at connect time falls
// behind what it can serve, so without the probe the tip would stay where the
// peer was when it last answered.
//
// A pending cooldown wake does not hold the probe back. It belongs to a peer
// that stalled or misbehaved, often one already disconnected, and when it
// fires it only restarts sync from the heights peers advertised, which are
// the stale ones the probe exists to look past.
func (b *blockManager) probeHeaderTip(peers *list.List) {
	if b.BlockHeadersSynced() {
		return
	}
	if b.headerSyncTimer != nil || b.pendingHeaderCommit != nil ||
		b.headerCommitRetryTimer != nil ||
		b.headerSync.Driver().Activity().HasWork() {

		return
	}

	// Ask the connected candidate after the one the last probe asked,
	// whatever its advertised height: the height may be stale, and with
	// several peers still syncing the one that advertises the most need
	// not be the first to have more. Nothing is in flight, so the sync
	// peer can change here.
	peer := nextProbePeer(peers, b.headerTipProbePeer)
	if peer == nil {
		return
	}
	b.headerTipProbePeer = peer

	tips := b.tipFeed.Snapshot()
	log.Debugf("Header tip at height %d (%v) is not current and no "+
		"header request is in flight, asking peer %s for headers "+
		"past it", tips.BlockHeight, tips.BlockTime, peer.Addr())

	// Starting a sync at our own height plans no ranges and discovers no
	// anchors, so the driver takes the serial path: a getheaders request
	// from our tip, followed up for as long as the peer has more.
	b.handleDriverEvent(peers, headersync.BeginSync{
		BestPeerID: peer.Addr(),
		BestHeight: tips.BlockHeight,
		TipHeight:  tips.BlockHeight,
	}, peer)
}

// nextProbePeer returns the first connected candidate after last in the list,
// wrapping around, or the first connected one if last is not in the list.
func nextProbePeer(peers *list.List, last *ServerPeer) *ServerPeer {
	start := peers.Front()
	for e := peers.Front(); e != nil; e = e.Next() {
		if e.Value == last {
			start = e.Next()
			break
		}
	}

	for i := 0; i < peers.Len(); i++ {
		if start == nil {
			start = peers.Front()
		}
		sp := start.Value.(*ServerPeer)
		if !peerDisconnected(sp) {
			return sp
		}
		start = start.Next()
	}

	return nil
}

// cancelHeaderCooldownWakeup stops a pending cooldown wakeup.
func (b *blockManager) cancelHeaderCooldownWakeup() {
	if b.headerCooldownTimer != nil {
		b.headerCooldownTimer.Stop()
		b.headerCooldownTimer = nil
		b.headerCooldownID++
	}
}

func headerSyncPeerRank(sp *ServerPeer) int {
	return -int(sp.LastBlock())
}

func removeSyncCandidate(peers *list.List, peer *ServerPeer) {
	for e := peers.Front(); e != nil; e = e.Next() {
		if e.Value == peer {
			peers.Remove(e)
			return
		}
	}
}

func headerSyncPeerCandidates(peers *list.List) []headersync.PeerCandidate {
	candidates := make([]headersync.PeerCandidate, 0, peers.Len())
	for e := peers.Front(); e != nil; e = e.Next() {
		sp := e.Value.(*ServerPeer)
		peerID := sp.Addr()
		rtt := time.Duration(sp.LastPingMicros()) * time.Microsecond
		candidates = append(candidates, headersync.PeerCandidate{
			ID:     peerID,
			Height: sp.LastBlock(),
			Rank:   headerSyncPeerRank(sp),
			RTT:    rtt,
		})
	}

	return candidates
}

func (b *blockManager) allowSerialHeaderFallback() bool {
	return b.cfg.ChainParams.Net == chaincfg.SimNetParams.Net ||
		b.cfg.ChainParams.Net == chaincfg.RegressionNetParams.Net
}

// handleHeaderSyncTimeoutMsg reports an elapsed request deadline to the
// driver. A serial deadline only counts while it is the one in flight, from
// the sync peer, and headers are not synced.
func (b *blockManager) handleHeaderSyncTimeoutMsg(peers *list.List,
	msg *headerSyncTimeoutMsg) {

	if msg.anchor {
		b.handleDriverEvent(peers, headersync.RequestTimedOut{
			PeerID:      msg.peer.Addr(),
			Kind:        headersync.RequestAnchor,
			RequestID:   msg.requestID,
			StartHeight: msg.startHeight,
			Timeout:     msg.timeout,
		}, msg.peer)
		return
	}

	if msg.rangeID != headersync.NoRange {
		b.handleDriverEvent(peers, headersync.RequestTimedOut{
			PeerID:      msg.peer.Addr(),
			Kind:        headersync.RequestRange,
			RequestID:   msg.requestID,
			StartHeight: msg.startHeight,
			RangeID:     msg.rangeID,
			LeaseEpoch:  msg.leaseEpoch,
			Timeout:     msg.timeout,
			StaleFor:    b.headerTimeoutForPeer(msg.peer),
		}, msg.peer)
		return
	}

	if msg.requestID != b.serialRequestID {
		return
	}

	// The current deadline fired, so it is no longer armed, whatever
	// happens below. Leaving the timer set would tell every check of
	// headerSyncTimer that a serial request is still in flight, and the
	// cooldown wake and the tip probe would then never start one.
	b.headerSyncTimer = nil

	// The driver handles a missed deadline of the sync peer while headers
	// are not synced. Any other lost request may be one an inv drew.
	if b.SyncPeer() != msg.peer || b.BlockHeadersSynced() {
		b.reaskAnnounced(peers, msg.peer)
		return
	}

	b.handleDriverEvent(peers, headersync.SerialTimedOut{
		PeerID:      msg.peer.Addr(),
		StartHeight: msg.startHeight,
		Timeout:     msg.timeout,
	}, msg.peer)
}

// pendingChainHeaderCommit is the one chain store mutation the block handler
// has in flight. The handler submits it without waiting and keeps serving
// peers, so this holds what it needs to finish the work when the reply arrives.
// Exactly one of ranges, serial, reorg and checkpoint is set, which says what
// the mutation was.
type pendingChainHeaderCommit struct {
	// ranges is set for a commit of ready parallel header sync ranges.
	ranges *headersync.PreparedCommit

	// serial is set for a serial extension of the tip.
	serial *headersync.SerialExtension

	// reorg is set for a serial reorg, with reorgNodes holding the headers
	// of the new branch for the validation cache.
	reorg      *headersync.SerialReorg
	reorgNodes []headerlist.Node

	// reorgMismatch is the height of a checkpoint the reorg's branch
	// failed, or zero. The command only compares work in that case.
	reorgMismatch int32

	// checkpoint is set for a rollback to the last verified checkpoint
	// after a peer's header failed a checkpoint. It's the new tip.
	checkpoint *headerlist.Node

	// snapshot is set once the mutation has failed. Its outcome is unknown
	// from then on, so we're waiting on a snapshot instead of its reply.
	snapshot bool

	// peer is the peer whose headers caused a serial, reorg or checkpoint
	// mutation.
	peer *ServerPeer
}

// requestChainStoreSnapshot asks the actor to finish any retained rollback and
// report the durable tip. The reply arrives in the block handler's mailbox.
func (b *blockManager) requestChainStoreSnapshot() {
	b.chainStore.TryAskFunc(
		b.quitCtx, chainstore.SnapshotRequest{}, b.postChainResult,
	)
}

// finishAsyncHeaderCommit applies the outcome of the pending chain store
// mutation to the state the block handler owns: the validation cache, the
// checkpoint cursor and the FSM's committed tip. The chain store actor has
// already updated the durable and published state by the time we get here.
func (b *blockManager) finishAsyncHeaderCommit(peers *list.List,
	result chainstore.Result) {

	// A commit can be the last thing in flight, so its outcome is checked
	// for a tip left idle as every handled message is.
	defer b.armHeaderTipProbe()

	prepared := b.pendingHeaderCommit
	if prepared == nil {
		return
	}

	switch {
	// The timer from a failed snapshot fired, so we try it again.
	case result.Retry:
		b.requestChainStoreSnapshot()

		return

	case prepared.snapshot:
		b.finishChainStoreSnapshot(peers, prepared, result)

		return

	// The mutation may have applied, fully or in part. We reconcile with
	// the chain store before reading or publishing any durable state. This
	// covers range, serial, reorg and checkpoint rollback commits alike.
	case result.Reply.Err != nil:
		prepared.snapshot = true
		b.requestChainStoreSnapshot()

		return
	}

	b.pendingHeaderCommit = nil

	// The command never ran, so nothing changed and the staged work is
	// still there for the retry.
	if result.Err != nil {
		log.Warnf("headersync chain store admission failed: %v",
			result.Err)
		b.scheduleHeaderCommitRetry()
		b.handleDriverEvent(
			peers, headersync.CommitAbandoned{}, prepared.peer,
		)

		return
	}

	// The driver finishes the mutation: it adopts the result into the
	// validation cache and the FSM, and decides what to ask for next.
	var landed headersync.DriverEvent
	switch {
	case prepared.checkpoint != nil:
		landed = headersync.CheckpointRolledBack{
			PeerID: prepared.peer.Addr(),
			Node:   *prepared.checkpoint,
		}

	case prepared.reorg != nil:
		landed = headersync.ReorgCommitted{
			PeerID:   prepared.peer.Addr(),
			Reorg:    *prepared.reorg,
			Nodes:    prepared.reorgNodes,
			Mismatch: prepared.reorgMismatch,
			Verdict:  result.Reply.Verdict,
		}

	case prepared.serial != nil:
		landed = headersync.ExtensionCommitted{
			PeerID:    prepared.peer.Addr(),
			Extension: *prepared.serial,
		}

	default:
		landed = headersync.RangesCommitted{Prepared: *prepared.ranges}
	}

	b.handleDriverEvent(peers, landed, prepared.peer)
}

// finishChainStoreSnapshot adopts the durable tip after a failed mutation. Our
// view of the chain is unknown until a snapshot succeeds, so this is the one
// thing that retries by itself: every other failure reconciles through it.
//
// BlockTipValid means the chain store finished any retained rollback and read
// the block tip. A failure on the filter side leaves Err set, but we can still
// adopt the block tip.
func (b *blockManager) finishChainStoreSnapshot(peers *list.List,
	prepared *pendingChainHeaderCommit, result chainstore.Result) {

	if result.Err != nil || !result.Reply.BlockTipValid {
		log.Warnf("chain store snapshot failed: %v %v", result.Err,
			result.Reply.Err)

		time.AfterFunc(time.Second, func() {
			b.post(chainstore.Result{Retry: true})
		})

		return
	}

	b.pendingHeaderCommit = nil

	var checkpointPeer string
	if prepared.checkpoint != nil {
		checkpointPeer = prepared.peer.Addr()
	}
	b.handleDriverEvent(peers, headersync.SnapshotAdopted{
		Node: headerlist.Node{
			Header: result.Reply.BlockHeader,
			Height: result.Reply.BlockTip.Height,
		},
		CheckpointPeerID: checkpointPeer,
	}, prepared.peer)
}

// scheduleHeaderCommitRetry keeps one wakeup while staging waits for storage.
// A recovered store must not need another network response to drain staging.
func (b *blockManager) scheduleHeaderCommitRetry() {
	if b.headerCommitRetryTimer != nil {
		return
	}
	b.headerCommitRetryID++
	generation := b.headerCommitRetryID
	b.headerCommitRetryTimer = time.AfterFunc(time.Second, func() {
		b.post(&headerSyncCommitRetryMsg{generation: generation})
	})
}

// cancelHeaderCommitRetry stops a pending commit retry wakeup. Bumping the
// generation voids a timer that has already fired and is waiting to be read.
func (b *blockManager) cancelHeaderCommitRetry() {
	if b.headerCommitRetryTimer != nil {
		b.headerCommitRetryTimer.Stop()
		b.headerCommitRetryTimer = nil
		b.headerCommitRetryID++
	}
}
