package neutrino

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/btcsuite/btcd/blockchain"
	"github.com/btcsuite/btcd/chaincfg/v2"
	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/banman"
	"github.com/lightninglabs/neutrino/headerfs"
	"github.com/lightninglabs/neutrino/headerlist"
	"github.com/lightninglabs/neutrino/headersync"
	"github.com/lightninglabs/neutrino/headersync/querydispatch"
	"github.com/lightninglabs/neutrino/querysync"
	"github.com/stretchr/testify/require"
)

const (
	// dstPeerSlots is the number of simulated peer connections.
	dstPeerSlots = 3

	// dstMaxSteps bounds the scripted fault phase of one run.
	dstMaxSteps = 32

	// dstMaxBurst bounds how many requests one peer answers in a single
	// op without virtual time moving. A sync of the fixture chain needs a
	// handful, so reaching it means production asks again for every
	// reply: a getheaders loop with a peer that answers at once.
	dstMaxBurst = 64

	// dstHealRounds bounds the recovery phase of one run.
	dstHealRounds = 64

	// dstRangeCap is the scaled-down getheaders cap used by discovery
	// modes, so a 12-header chain needs several spans. Simulated peers
	// honour the same cap, as real peers honour the 2000-header wire cap.
	dstRangeCap = 4

	// dstRequestTimeout is the base header request timeout.
	dstRequestTimeout = time.Second

	// dstStall is long enough for every outstanding request to expire.
	dstStall = 2 * time.Second

	// dstDwell is how long the dwell phase keeps faults in place after the
	// scripted ops, long enough for several bounded-progress windows.
	dstDwell = 4 * dstProgressBound

	// dstDwellTick is how often honest peers answer during the dwell. It
	// is shorter than dstRequestTimeout, so no honest request expires.
	dstDwellTick = dstRequestTimeout / 2

	// dstDwellCheckEvery is how often the dwell checks the invariants
	// when no message arrived. The dwell also checks once at its end.
	dstDwellCheckEvery = 10 * time.Second

	// dstDwellCatchUpEvery is how often a catching-up peer gains a header
	// during the dwell.
	dstDwellCatchUpEvery = 20 * time.Second

	// dstWireCap is the getheaders reply cap of checkpoint modes.
	dstWireCap = wire.MaxBlockHeadersPerMsg
)

// dstMode selects how a run plans and discovers header work.
type dstMode uint8

const (
	// dstModeCheckpointAll pre-plans every checkpoint-backed range, as
	// the original transport harness did.
	dstModeCheckpointAll dstMode = iota

	// dstModeCheckpoint starts from production startSync with a
	// checkpoint every two heights.
	dstModeCheckpoint

	// dstModeAnchor has a single checkpoint at dstChainHeight, so
	// production must discover intermediate anchors toward it.
	dstModeAnchor

	// dstModeFrontier1 has no checkpoints and uses the production anchor
	// policy: one observation confirms an anchor, fanout four.
	dstModeFrontier1

	// dstModeFrontier2 has no checkpoints and requires two matching
	// observations per anchor.
	dstModeFrontier2

	// dstModeCount is the number of modes chosen by the mode byte's
	// remainder.
	dstModeCount

	// dstModeSerial runs on the SimNet network ID, where production keeps
	// the serial header path, with a checkpoint every two heights. It is
	// chosen by a mode byte ending in 0xf, so adding it did not remap the
	// modes of existing seeds.
	dstModeSerial = dstModeCount
)

// String returns a short mode name.
func (m dstMode) String() string {
	return [...]string{
		"checkpoint_all", "checkpoint", "anchor", "frontier1",
		"frontier2", "serial",
	}[m]
}

// discovery reports whether the mode reaches anchor discovery.
func (m dstMode) discovery() bool {
	return m >= dstModeAnchor && m != dstModeSerial
}

// dstFault is one swarm fault class. A seed enables a subset of classes so
// different runs stress different combinations instead of averaging every
// fault into a uniform background rate.
type dstFault uint16

const (
	dstFaultDuplicate dstFault = 1 << iota
	dstFaultStall
	dstFaultChurn
	dstFaultBlock
	dstFaultStore

	// This bit used to enable ask faults on the old actors. It stays
	// reserved so that saved seeds keep decoding to the same fault set.
	_

	dstFaultByzantine
	dstFaultRestart
	dstFaultShutdown
	dstFaultRTT
	dstFaultReorg

	// dstFaultCheckpointFork lets a peer answer a request that starts on
	// a checkpoint, which is where the durable tip sits, with a fork from
	// the block below it that stops short of the next checkpoint. The fork
	// is PoW valid and heavier than the one honest block above its parent,
	// so only the checkpoint the tip sits on stops it.
	dstFaultCheckpointFork

	// dstFaultCatchUp starts the peers at dstCatchUpStart, and grows the
	// chain they serve by one header every dstCatchUpEvery steps, without
	// announcing it. This is a peer that is itself still syncing, such as
	// a full node in initial block download, which announces no blocks: it
	// serves a getheaders request from the chain it has, while the height
	// it advertised at connect time falls behind. The heal phase lets the
	// peers reach the target, again without an announcement.
	dstFaultCatchUp

	// dstFaultMinWork makes catching-up peers answer every getheaders
	// request with an empty headers message while the chain they serve is
	// below dstMinWorkHeight, as Bitcoin Core does while its active chain
	// has less than the minimum chain work. The height they advertised at
	// connect time is still above our tip. It applies only together with
	// dstFaultCatchUp.
	dstFaultMinWork

	// dstFaultInvAnnounce makes the peers announce a new tip the way
	// Bitcoin Core announces one to neutrino: an inv naming only the new
	// tip, from every connected peer. Core sends a headers announcement
	// only to a peer that sent sendheaders, which neutrino never does, so
	// it falls back to an inv of its tip (SendMessages in
	// net_processing.cpp). Without this fault the tip phase announces with
	// a headers message, as a btcd peer told to send headers would.
	dstFaultInvAnnounce

	// dstFaultIgnore lets a peer drop getheaders requests without a
	// reply and without disconnecting, as Bitcoin Core does while it
	// imports or reindexes blocks, and as releases before v24 did for the
	// whole of initial block download. A peer drops each request it would
	// answer while it ignores, so no late reply ever comes. With
	// dstFaultMinWork, a peer below the minimum chain work drops requests
	// instead of answering with an empty headers message.
	dstFaultIgnore
)

const (
	// dstCatchUpStart is the height peers serve at the start of a run
	// with dstFaultCatchUp.
	dstCatchUpStart = dstChainHeight / 2

	// dstCatchUpEvery is how many steps it takes a catching-up peer to
	// gain one header.
	dstCatchUpEvery = 2

	// dstMinWorkHeight is the height a peer under dstFaultMinWork must
	// serve before it answers getheaders requests.
	dstMinWorkHeight = dstCatchUpStart + 3
)

// dstConfig is the decoded swarm configuration of one seed.
type dstConfig struct {
	mode   dstMode
	faults dstFault
	// order seeds the delivery order of same-instant callbacks.
	order uint64

	// lowCheckpoints adds checkpoints at heights 2 and 4 in a discovery
	// mode. Production seeds every checkpoint as a trusted anchor, so this
	// puts anchors below a fork, as on mainnet. Seeds never set it.
	lowCheckpoints bool
}

// decodeDSTScript splits a seed into its swarm configuration and op bytes.
// The first three bytes choose the mode and fault set; an empty or short
// seed enables every fault class in the default mode.
func decodeDSTScript(script []byte) (dstConfig, []byte) {
	cfg := dstConfig{faults: ^dstFault(0)}
	if len(script) >= 3 {
		cfg.mode = dstMode(script[0] % byte(dstModeCount))
		if script[0]%16 == 0xf {
			cfg.mode = dstModeSerial
		}
		cfg.faults = dstFault(binary.LittleEndian.Uint16(script[1:3]))
		script = script[3:]
	}
	digest := sha256.Sum256(script)
	cfg.order = binary.LittleEndian.Uint64(digest[:8])
	return cfg, script[:min(len(script), dstMaxSteps)]
}

// dstHeaderRequest is one getheaders request waiting in a peer's outbound
// queue.
type dstHeaderRequest struct {
	peer  *ServerPeer
	start uint32
	stop  uint32
	// stopKnown is false for discovery requests with a zero stop hash.
	stopKnown bool

	// chain is the chain the peer resolved the request against. A peer
	// reads the locator and the headers it returns from one chain, so a
	// reply that arrives after the peers moved to another chain still
	// comes from the chain the peer had when it took the request.
	chain []*wire.BlockHeader
}

// dstHeaderTransport models each connection's outbound getheaders queue. A peer
// answers its requests in order. The transport never schedules work or
// synthesizes timeout events. Production request timers and
// message handlers decide when a stalled request loses its lease.
type dstHeaderTransport struct {
	// chain is the chain simulated peers serve; index i is height i.
	chain []*wire.BlockHeader

	queued  []dstHeaderRequest
	blocked map[string]bool

	// ignoring holds the peers that drop requests instead of answering.
	ignoring map[string]bool
	cap      uint32
	best     uint32
	sent     int
}

// SendGetHeaders queues a request in the peer's single outbound slot. A
// blocked peer accepts the request and drops it, as a dead connection does:
// production's send only queues the message, so it cannot fail, and the
// request simply never gets an answer.
func (d *dstHeaderTransport) SendGetHeaders(peer *ServerPeer,
	locator blockchain.BlockLocator, stop *chainhash.Hash) error {

	if d.blocked[peer.Addr()] {
		d.sent++
		return nil
	}
	if len(locator) == 0 || stop == nil {
		return errors.New("missing header request boundaries")
	}

	// A real peer answers from the first locator hash it knows on its own
	// (honest) chain.
	fixture := dstChains()
	start, ok := uint32(0), false
	for _, hash := range locator {
		height, known := fixture.heights[*hash]
		if known && height <= d.best &&
			d.chain[height].BlockHash() == *hash {

			start, ok = height, true
			break
		}
	}
	// A peer that knows none of the locator hashes answers from genesis,
	// as btcd and Bitcoin Core do. That is the reply a node gets when its
	// whole locator sits on a branch the peer never saw.
	if !ok {
		start = 0
	}
	end, stopKnown := min(d.best, start+d.cap), false
	if *stop != zeroHash {
		height, known := fixture.heights[*stop]
		// Like btcd, a stop hash at or behind the locator is never
		// reached, so the reply runs to the cap.
		if known && height <= d.best && height > start &&
			d.chain[height].BlockHash() == *stop {

			end, stopKnown = min(height, start+d.cap), true
		}
	}
	d.queued = append(d.queued, dstHeaderRequest{
		peer: peer, start: start, stop: end, stopKnown: stopKnown,
		chain: d.chain,
	})
	d.sent++
	return nil
}

// take removes and returns the oldest request queued for peer.
func (d *dstHeaderTransport) take(peer *ServerPeer) (dstHeaderRequest, bool) {
	for i, request := range d.queued {
		if request.peer == peer {
			d.queued = slices.Delete(d.queued, i, i+1)
			return request, true
		}
	}
	return dstHeaderRequest{}, false
}

// queuedFor reports whether peer has an unanswered request.
func (d *dstHeaderTransport) queuedFor(peer *ServerPeer) bool {
	for _, request := range d.queued {
		if request.peer == peer {
			return true
		}
	}
	return false
}

// dstRun is one deterministic header-sync simulation over the production
// blockmanager, headersync runtime, and querysync dispatch actors.
type dstRun struct {
	t   *testing.T
	cfg dstConfig
	rng *rand.Rand

	bm        *blockManager
	in        *testInbox
	store     *dstHeaderStore
	filters   *memFilterHeaderStore
	transport *dstHeaderTransport
	recorder  *headersync.EventRecorder
	peers     *list.List

	current    [dstPeerSlots]*ServerPeer
	generation [dstPeerSlots]int
	last       [dstPeerSlots]*headersMsg

	// faulted records peers that misbehaved or stalled. Only these may be
	// quarantined or disconnected.
	faulted map[string]string

	// punished records quarantines, bans and disconnects by peer.
	punished map[string]string

	// bans records every BanPeer call as "addr:reason".
	bans []string

	// ntfns records every block notification in delivery order.
	ntfns   []string
	ntfnMtx sync.Mutex

	// restarts counts block manager rebuilds over the same stores.
	restarts int

	// stopped is set once the run shut the block manager down.
	stopped bool

	// target is the honest best height the run must reach.
	target uint32

	inv      *dstInvariants
	steps    []string
	timeouts int

	// stepCount counts the scripted ops performed.
	stepCount int
}

// dstSnapshot is the comparable outcome of one run. Two runs of one seed
// must produce identical snapshots.
type dstSnapshot struct {
	Events   []headersync.Event
	Steps    []string
	Writes   []uint32
	Ranges   []headersync.HeaderRange
	Peers    []headersync.PeerSnapshot
	Bans     []string
	Timeouts int
	Sent     int
	Restarts int
	Ntfns    []string
}

// setupDSTBlockManager builds a block manager over in-memory header stores.
// It skips the bbolt setup that dominated the cost of each DST execution.
func setupDSTBlockManager(t *testing.T) (*blockManager,
	*memBlockHeaderStore) {

	t.Helper()
	store := newMemBlockHeaderStore(&chaincfg.SimNetParams)
	filters, err := newMemFilterHeaderStore(&chaincfg.SimNetParams)
	require.NoError(t, err)
	bm, err := newBlockManager(&blockManagerCfg{
		ChainParams:      chaincfg.SimNetParams,
		BlockHeaders:     store,
		RegFilterHeaders: filters,
		QueryDispatcher:  &mockDispatcher{},
		TimeSource:       blockchain.NewMedianTime(),
		BanPeer: func(string, banman.Reason) error {
			return nil
		},
	})
	require.NoError(t, err)
	collectInbox(t, bm)
	t.Cleanup(func() { _ = bm.Stop() })

	return bm, store
}

// newDSTRun builds a block manager over in-memory stores and connects the
// initial peers. It must be called inside a synctest bubble.
func newDSTRun(t *testing.T, cfg dstConfig) *dstRun {
	t.Helper()
	enableDSTLog()

	d := &dstRun{
		t:   t,
		cfg: cfg,
		rng: rand.New(rand.NewPCG(cfg.order, uint64(cfg.mode))),
		store: &dstHeaderStore{
			BlockHeaderStore: newMemBlockHeaderStore(
				&chaincfg.SimNetParams,
			),
		},
		peers:    list.New(),
		faulted:  make(map[string]string),
		punished: make(map[string]string),
		target:   dstChainHeight,
	}
	filters, err := newMemFilterHeaderStore(&chaincfg.SimNetParams)
	require.NoError(t, err)
	d.filters = filters
	d.inv = newDSTInvariants(d)
	d.build()

	// Stop inside the bubble even when an invariant fails, so a failure
	// reports itself instead of a goroutine deadlock.
	t.Cleanup(func() {
		if !d.stopped {
			d.stopped = true
			require.NoError(t, d.bm.Stop())
		}
	})

	// The checkpoint-all mode pre-plans every range before peers connect,
	// so production planning finds the spans already covered.
	if cfg.mode == dstModeCheckpointAll {
		manager := d.bm.headerSync.ManagerForTest()
		plan, err := manager.PlanConfirmedAnchorRanges(
			t.Context(), 1, 0, dstChainHeight,
		)
		require.NoError(t, err)
		require.Len(t, plan.Ranges, dstChainHeight/2)
		d.bm.sessionForTest().SetNextRangeID(plan.NextID)
	}
	for slot := range d.current {
		d.connect(slot)
	}
	if cfg.mode == dstModeCheckpointAll {
		d.bm.dispatchHeaderSyncWork(d.peers)
	}
	d.inv.prog.on = true
	d.pump()
	d.check("start")
	return d
}

// params returns the chain parameters for the run's mode. SimNet proof of
// work stays cheap while the TestNet3 network ID enables the production
// multi-peer path instead of the serial SimNet compatibility path.
func (d *dstRun) params() chaincfg.Params {
	params := chaincfg.SimNetParams
	params.Net = chaincfg.TestNet3Params.Net
	params.Checkpoints = nil
	honest := dstChains().honest
	switch d.cfg.mode {
	case dstModeSerial:
		params.Net = chaincfg.SimNetParams.Net
		fallthrough

	case dstModeCheckpointAll, dstModeCheckpoint:
		for height := 2; height <= dstChainHeight; height += 2 {
			hash := honest[height].BlockHash()
			params.Checkpoints = append(params.Checkpoints,
				chaincfg.Checkpoint{
					Height: int32(height), Hash: &hash,
				},
			)
		}
	case dstModeAnchor:
		hash := honest[dstChainHeight].BlockHash()
		params.Checkpoints = []chaincfg.Checkpoint{{
			Height: dstChainHeight, Hash: &hash,
		}}
	}
	if d.cfg.lowCheckpoints {
		for _, height := range []int{2, 4} {
			hash := honest[height].BlockHash()
			params.Checkpoints = append(params.Checkpoints,
				chaincfg.Checkpoint{
					Height: int32(height), Hash: &hash,
				},
			)
		}
	}
	return params
}

// isCheckpoint reports whether height is one of the run's checkpoints, above
// genesis.
func (d *dstRun) isCheckpoint(height uint32) bool {
	if height == 0 {
		return false
	}
	params := d.params()
	for _, cp := range params.Checkpoints {
		if uint32(cp.Height) == height {
			return true
		}
	}

	return false
}

// headerConfig returns the headersync policy for the run's mode.
func (d *dstRun) headerConfig() headersync.Config {
	cfg := headersync.ProductionConfig()
	if d.cfg.mode.discovery() {
		cfg.MaxRangeHeaders = dstRangeCap
	}
	if d.cfg.mode == dstModeFrontier2 {
		cfg.AnchorConfirmationsRequired = 2
		cfg.AnchorRequestFanout = 2
	}
	return cfg
}

// build creates a block manager over the run's durable stores. A restart
// calls it again with the same stores.
func (d *dstRun) build() {
	t := d.t
	genesis := chaincfg.SimNetParams.GenesisBlock.Header

	// The clock sits an hour past genesis, so the fixture's tip, mined at
	// one-second spacing, counts as current. Peers that are still
	// catching up only make sense behind a tip that is not current, as a
	// node syncing an old chain sees, so those runs move the clock a year
	// ahead.
	now := genesis.Timestamp.Add(time.Hour)
	if d.catchingUp() {
		now = genesis.Timestamp.AddDate(1, 0, 0)
	}
	bm, err := newBlockManager(&blockManagerCfg{
		ChainParams:      d.params(),
		BlockHeaders:     d.store,
		RegFilterHeaders: d.filters,
		QueryDispatcher:  &mockDispatcher{},
		TimeSource: dstMedianTime{
			MedianTimeSource: blockchain.NewMedianTime(),
			offset:           time.Until(now),
		},
		HeaderSyncTimeout: dstRequestTimeout,
		BanPeer: func(addr string, reason banman.Reason) error {
			d.bans = append(d.bans, fmt.Sprintf("%s:%v", addr,
				reason))
			d.punished[addr] = "ban"
			return nil
		},
		QuarantinePeer: func(addr string, _ time.Duration) {
			d.punished[addr] = "quarantine"
		},
	})
	require.NoError(t, err)
	d.in = collectInbox(t, bm)

	// Replace the default runtime so discovery modes can use a scaled cap
	// and the two-observation policy. The dispatch mirror is the same
	// querysync actor production builds.
	_, tip, err := d.store.ChainTip()
	require.NoError(t, err)
	tipHeader, err := d.store.FetchHeaderByHeight(tip)
	require.NoError(t, err)
	bm.headerSync.Stop()
	scheduler := querysync.NewScheduler(querysync.DefaultConfig(), nil, nil)
	bm.headerSync, _ = headersync.NewRuntime(
		headersync.ChainPoint{Height: tip, Hash: tipHeader.BlockHash()},
		bm.cfg.ChainParams.Checkpoints,
		headersync.RuntimeConfig{
			Config:   d.headerConfig(),
			Dispatch: querydispatch.New(scheduler),
			Driver:   bm.driverConfig(),
		},
	)
	bm.headerSync.Driver().ResetTip(headerlist.Node{
		Header: *tipHeader, Height: int32(tip),
	})
	d.recorder = &headersync.EventRecorder{}
	bm.headerSync.ManagerForTest().SetEventSink(d.recorder)
	bm.headerSync.Start(t.Context())

	if d.transport == nil {
		d.transport = &dstHeaderTransport{
			chain:    dstChains().honest,
			blocked:  make(map[string]bool),
			ignoring: make(map[string]bool),
			cap:      dstWireCap,
			best:     dstChainHeight,
		}
		if d.cfg.mode.discovery() {
			d.transport.cap = dstRangeCap
		}

		// The checkpoint-all mode plans every range before the peers
		// connect, which a peer that is still syncing could not serve.
		if d.catchingUp() {
			d.transport.best = dstCatchUpStart
		}
	}
	bm.cfg.HeaderTransport = d.transport
	d.bm = bm
	d.inv.reset()

	// Stand in for the notification subscription manager, which drains
	// the unbuffered notification channel in production. Record every
	// notification so ordering can be inspected.
	go func(bm *blockManager) {
		for {
			select {
			case ntfn := <-bm.blockNtfnChan:
				d.ntfnMtx.Lock()
				d.ntfns = append(d.ntfns, fmt.Sprint(ntfn))
				d.ntfnMtx.Unlock()
			case <-bm.quit:
				return
			}
		}
	}(bm)
}

// slotOf returns the slot holding peer, or -1.
func (d *dstRun) slotOf(peer *ServerPeer) int {
	for slot, current := range d.current {
		if current == peer && peer != nil {
			return slot
		}
	}
	return -1
}

// listed reports whether peer is still a sync candidate.
func (d *dstRun) listed(peer *ServerPeer) bool {
	for element := d.peers.Front(); element != nil; {
		if element.Value == peer {
			return true
		}
		element = element.Next()
	}
	return false
}

// connect replaces the peer in slot with a fresh connection through the
// production new-peer handler.
func (d *dstRun) connect(slot int) {
	if d.current[slot] != nil {
		d.disconnect(slot)
	}
	d.generation[slot]++
	peer := newTestServerPeer(d.t,
		fmt.Sprintf("127.0.0.%d:%d", slot+1,
			8332+d.generation[slot]), int32(d.transport.best),
	)
	d.current[slot] = peer
	d.last[slot] = nil
	d.handle(&newPeerMsg{peer: peer})
}

// disconnect drops the connection in slot through the production done-peer
// handler, as the server does when a socket closes.
func (d *dstRun) disconnect(slot int) {
	peer := d.current[slot]
	if peer == nil {
		return
	}
	d.current[slot] = nil
	d.transport.take(peer)
	delete(d.transport.blocked, peer.Addr())
	delete(d.transport.ignoring, peer.Addr())
	d.handle(&donePeerMsg{peer: peer})
}

// handle delivers one message through the serialized block handler entry
// point and checks every invariant afterwards.
func (d *dstRun) handle(message any) {
	d.t.Helper()
	if timeout, ok := message.(*headerSyncTimeoutMsg); ok {
		d.timeouts++
		// An expired request means the peer stalled; production may
		// quarantine it.
		d.fault(timeout.peer, "timeout")
	}
	switch message.(type) {
	case *newPeerMsg, *invMsg, *headersMsg, *headerSyncTimeoutMsg:
		// Go through the driver as the actor does, so the messages
		// take the Inbound and Deliver path.
		d.bm.dispatchInbound(d.peers, message)

	default:
		d.bm.handlePeerMessage(d.peers, message)
	}
	synctest.Wait()

	// The real loop keeps reading its done-peer and timer channels while a
	// chain store commit is pending, so deliver what is already queued
	// before the commit completes.
	for drained := true; drained; {
		drained = false
		select {
		case peer := <-d.in.done:
			d.bm.handleDonePeerMsg(d.peers, peer)
			drained = true

		case timer := <-d.in.timer:
			d.bm.handlePeerMessage(d.peers, timer)
			drained = true

		default:
		}
	}
	synctest.Wait()
	settleHeaderCommit(d.t, d.bm, d.peers)
	d.reapRemoved()
	d.check(fmt.Sprintf("message:%T", message))
}

// reapRemoved disconnects peers the block manager dropped from its candidate
// list, as the server would after peer.Disconnect.
func (d *dstRun) reapRemoved() {
	for slot, peer := range d.current {
		if peer == nil || (d.listed(peer) && !dstDisconnected(peer)) {
			continue
		}

		// Dropping a peer from the candidate list is not punishment;
		// disconnecting it is. Either way the slot is gone.
		_, punished := d.punished[peer.Addr()]
		if !punished && dstDisconnected(peer) {
			d.punished[peer.Addr()] = "disconnect"
		}
		d.current[slot] = nil
		d.transport.take(peer)
		d.bm.handlePeerMessage(d.peers, &donePeerMsg{peer: peer})
		synctest.Wait()
		settleHeaderCommit(d.t, d.bm, d.peers)
	}
}

// dstDisconnected reports whether production called Disconnect on peer. The
// simulated peer has no socket, so the btcd disconnect flag is the only trace.
func dstDisconnected(peer *ServerPeer) bool {
	return reflect.ValueOf(peer.Peer).Elem().
		FieldByName("disconnect").Int() != 0
}

// fault marks peer as misbehaving or slow.
func (d *dstRun) fault(peer *ServerPeer, reason string) {
	if peer == nil {
		return
	}
	d.faultAddr(peer.Addr(), reason)
}

// faultAddr marks the peer with addr as misbehaving or slow.
func (d *dstRun) faultAddr(addr, reason string) {
	if _, ok := d.faulted[addr]; !ok {
		d.faulted[addr] = reason
	}
}

// messageKey orders block-handler callbacks canonically before the seeded
// shuffle, so delivery order depends only on the seed.
func messageKey(message any) string {
	switch msg := message.(type) {
	case *headerSyncTimeoutMsg:
		return fmt.Sprintf("timeout:%020d", msg.requestID)
	case *headerSyncCommitRetryMsg:
		return fmt.Sprintf("retry:%020d", msg.generation)
	case *headerSyncCooldownMsg:
		return fmt.Sprintf("cooldown:%020d", msg.generation)
	case *headerTipProbeMsg:
		return fmt.Sprintf("probe:%020d", msg.generation)
	case *headerSyncBootstrapMsg:
		return "bootstrap"
	case *headersMsg:
		return "headers:" + msg.peer.Addr()
	case *donePeerMsg:
		return "done:" + msg.peer.Addr()
	case *newPeerMsg:
		return "new:" + msg.peer.Addr()
	default:
		return fmt.Sprintf("%T", message)
	}
}

// pump delivers every callback that is ready at the current virtual instant.
// synctest makes the set deterministic but not its order, so the batch is
// sorted and then shuffled by the seed.
func (d *dstRun) pump() {
	d.t.Helper()
	for !d.stopped {
		synctest.Wait()
		var messages []any
	drain:
		for {
			select {
			case message := <-d.in.peer:
				messages = append(messages, message)
			case message := <-d.in.timer:
				messages = append(messages, message)
			case message := <-d.in.timeout:
				messages = append(messages, message)
			default:
				break drain
			}
		}
		if len(messages) == 0 {
			return
		}
		sort.SliceStable(messages, func(i, j int) bool {
			return messageKey(messages[i]) <
				messageKey(messages[j])
		})
		d.rng.Shuffle(len(messages), func(i, j int) {
			messages[i], messages[j] = messages[j], messages[i]
		})
		for _, message := range messages {
			d.handle(message)
		}
	}
}

// dstReplyKind selects how a peer answers its queued request.
type dstReplyKind uint8

const (
	dstReplyHonest dstReplyKind = iota
	dstReplyCorrupt
	dstReplyPartial
	dstReplyEmpty
	dstReplyOverlong
	dstReplyReorder
	dstReplyFork
	dstReplyBadTime
	dstReplyBadBits
	dstReplyGap
	dstReplyUnsolicited
	dstReplyKinds
)

// dstReplyCheckpointFork answers a request that starts on a checkpoint with a
// fork from the block below it, as many headers long as the request. That
// rewrites the checkpoint and stops one block short of the request's stop, so
// with checkpoints at every other height it never reaches the next one. It
// sits outside the kinds the byzantine ops draw from, so saved seeds keep
// their replies.
const dstReplyCheckpointFork = dstReplyKinds

// String returns a short reply kind name.
func (k dstReplyKind) String() string {
	if k == dstReplyCheckpointFork {
		return "checkpoint_fork"
	}

	return [...]string{
		"honest", "corrupt", "partial", "empty", "overlong",
		"reorder", "fork", "bad_time", "bad_bits", "gap",
		"unsolicited",
	}[k]
}

// reply answers the request queued for slot. Every kind except honest marks
// the peer faulty, since production may then punish it.
func (d *dstRun) reply(slot int, kind dstReplyKind) bool {
	d.t.Helper()
	peer := d.current[slot]
	if peer == nil || d.transport.blocked[peer.Addr()] {
		return false
	}

	// An unsolicited reply answers some other peer's request without
	// consuming this peer's own.
	if kind == dstReplyUnsolicited {
		for _, request := range d.transport.queued {
			if request.peer == peer {
				continue
			}
			d.fault(peer, kind.String())
			d.deliver(&headersMsg{
				peer: peer, headers: d.answer(request,
					dstReplyHonest),
			})
			return true
		}
		return false
	}

	request, ok := d.transport.take(peer)
	if !ok {
		return false
	}

	// A peer that ignores requests drops this one for good. It stays
	// connected and sends nothing, so only a production deadline can
	// move the request's work to another peer.
	if d.ignores(peer) {
		d.fault(peer, "ignore")
		d.steps = append(d.steps, fmt.Sprintf("ignore slot=%d %d..%d",
			slot, request.start, request.stop))
		return true
	}
	if kind != dstReplyHonest {
		d.fault(peer, kind.String())
	}

	// Policy gap: a reply the peer resolved against a chain the peers
	// have since left, such as one taken before a reorg we learned of
	// from another peer, may not connect to our tip, or may connect as a
	// branch with less work. Production disconnects the sender of either,
	// where Bitcoin Core answers the first with a getheaders and stores
	// the second without penalty. Until that changes, such a reply makes
	// its sender eligible for a disconnect, and the run records it.
	headers := d.answer(request, kind)
	if kind == dstReplyHonest &&
		!dstMatchesChain(headers.Headers, d.transport.chain,
			request.start) {

		d.fault(peer, "stale_chain")
		d.steps = append(d.steps, fmt.Sprintf("stale_chain slot=%d",
			slot))
	}
	log.Debugf("dst reply slot=%d %d..%d %s", slot, request.start,
		request.stop, kind)
	d.steps = append(d.steps, fmt.Sprintf("reply slot=%d %d..%d %s",
		slot, request.start, request.stop, kind))
	d.last[slot] = &headersMsg{peer: peer, headers: headers}
	d.deliver(d.last[slot])
	return true
}

// answer builds the headers message for request.
func (d *dstRun) answer(request dstHeaderRequest,
	kind dstReplyKind) *wire.MsgHeaders {

	if d.belowMinWork() {
		return wire.NewMsgHeaders()
	}

	fixture := dstChains()
	chain := request.chain
	headers := chain[request.start+1 : request.stop+1]
	if request.start < dstChainHeight {
		count := int(request.stop - request.start)
		switch kind {
		case dstReplyFork:
			headers = fixture.fork[request.start][:count]
		case dstReplyBadTime:
			headers = fixture.badTime[request.start][:count]
		case dstReplyBadBits:
			headers = fixture.badBits[request.start][:count]
		case dstReplyCheckpointFork:
			if d.isCheckpoint(request.start) {
				headers = fixture.fork[request.start-1][:count]
			}
		}
	}

	msg := wire.NewMsgHeaders()
	for _, header := range headers {
		copyHeader := *header
		require.NoError(d.t, msg.AddBlockHeader(&copyHeader))
	}
	n := len(msg.Headers)
	switch kind {
	case dstReplyCorrupt:
		if n > 0 {
			msg.Headers[0].Bits = 0
		}
	case dstReplyPartial:
		if n > 0 {
			msg.Headers = msg.Headers[:n-1]
		}
	case dstReplyEmpty:
		msg.Headers = nil
	case dstReplyOverlong:
		if int(request.stop)+1 < len(chain) {
			extra := *chain[request.stop+1]
			msg.Headers = append(msg.Headers, &extra)
		}
	case dstReplyReorder:
		if n > 1 {
			msg.Headers[0], msg.Headers[1] =
				msg.Headers[1], msg.Headers[0]
		}
	case dstReplyGap:
		if n > 2 {
			msg.Headers = slices.Delete(msg.Headers, 1, 2)
		}
	}
	return msg
}

// deliver encodes and decodes a reply, then queues it through QueueHeaders
// like the peer read loop. Encoding prevents duplicates from sharing mutable
// header objects with earlier callbacks. TCP framing is not simulated.
func (d *dstRun) deliver(message *headersMsg) {
	d.t.Helper()
	var buf bytes.Buffer
	require.NoError(d.t, message.headers.BtcEncode(
		&buf, wire.ProtocolVersion, wire.BaseEncoding,
	))
	decoded := wire.NewMsgHeaders()
	require.NoError(d.t, decoded.BtcDecode(
		&buf, wire.ProtocolVersion, wire.BaseEncoding,
	))
	d.bm.QueueHeaders(decoded, message.peer)
	d.pump()
}

// enabled reports whether the seed enabled a fault class.
func (d *dstRun) enabled(fault dstFault) bool {
	return d.cfg.faults&fault != 0
}

// catchingUp reports whether the run's peers start behind the target and
// catch up silently.
func (d *dstRun) catchingUp() bool {
	return d.enabled(dstFaultCatchUp) && d.cfg.mode != dstModeCheckpointAll
}

// belowMinWork reports whether the peers answer every request with nothing,
// because the chain they serve is still below the minimum chain work.
func (d *dstRun) belowMinWork() bool {
	return d.catchingUp() && d.enabled(dstFaultMinWork) &&
		d.transport.best < dstMinWorkHeight
}

// ignores reports whether peer drops its requests: it was told to, or it
// is below the minimum chain work and behaves like a release before v24.
func (d *dstRun) ignores(peer *ServerPeer) bool {
	if !d.enabled(dstFaultIgnore) {
		return false
	}

	return d.transport.ignoring[peer.Addr()] || d.belowMinWork()
}

// catchUp grows the chain the peers serve to height, without announcing it
// and without changing the height any peer advertised.
func (d *dstRun) catchUp(height uint32) {
	if d.transport.best >= height {
		return
	}
	d.transport.best = height
	d.steps = append(d.steps, fmt.Sprintf("catch_up best=%d", height))
}

// step decodes and applies one scripted op. An op whose fault class is
// disabled degrades to an honest reply, so every seed still makes progress.
func (d *dstRun) step(value byte) {
	d.t.Helper()
	d.stepCount++
	if d.catchingUp() && d.stepCount%dstCatchUpEvery == 0 {
		d.catchUp(min(d.transport.best+1, dstChainHeight))
	}
	op, arg := value%16, int(value/16)
	slot := arg % dstPeerSlots
	sub := arg / dstPeerSlots
	label := fmt.Sprintf("op=%d arg=%d", op, arg)

	honest := func() {
		d.reply(slot, dstReplyHonest)
	}
	switch {
	case op <= 2:
		d.reply(int(op), dstReplyHonest)

	case op == 3 && d.enabled(dstFaultDuplicate):
		// TCP does not duplicate messages, so a repeated reply is the
		// peer's doing. Once its request is gone, the legacy path may
		// reject the repeat as unconnected headers.
		if d.last[slot] != nil {
			d.fault(d.last[slot].peer, "duplicate")
			d.deliver(d.last[slot])
		}

	case op == 4:
		if d.enabled(dstFaultStall) && sub%2 == 1 {
			// Keep one peer responsive while the others stall.
			for burst := 0; d.reply(slot, dstReplyHonest); burst++ {
				if burst == dstMaxBurst {
					d.t.Fatalf("peer in slot %d "+
						"answered %d requests "+
						"without time moving",
						slot, burst)
				}
			}
			for _, peer := range d.current {
				if peer != nil && d.transport.queuedFor(peer) {
					d.fault(peer, "stall")
				}
			}
			time.Sleep(dstStall)
		} else {
			time.Sleep(time.Duration(arg+1) * time.Millisecond)
		}

	case op == 5 && d.enabled(dstFaultChurn):
		if peer := d.current[slot]; peer != nil {
			d.fault(peer, "churn")
			d.disconnect(slot)
		}

	case op == 6 && d.enabled(dstFaultChurn):
		if d.current[slot] == nil {
			d.connect(slot)
		}

	// Half of the op 7 values toggle an ignoring peer when that fault is
	// on. With it off, every op 7 value still blocks as before, so saved
	// seeds keep their ops.
	case op == 7 && d.enabled(dstFaultIgnore) && sub%2 == 1:
		if peer := d.current[slot]; peer != nil {
			id := peer.Addr()
			d.transport.ignoring[id] = !d.transport.ignoring[id]
			d.fault(peer, "ignore")
			label += fmt.Sprintf(" ignore=%v",
				d.transport.ignoring[id])
		}

	case op == 7 && d.enabled(dstFaultBlock):
		if peer := d.current[slot]; peer != nil {
			id := peer.Addr()
			d.transport.blocked[id] = !d.transport.blocked[id]
			d.fault(peer, "blocked")
		}

	case op == 8 && d.enabled(dstFaultStore):
		mode := dstStoreMode(1 + arg%3)
		if d.store.mode == mode {
			mode = dstStoreOK
		}
		d.store.mode = mode
		label += " store=" + mode.String()

	case (op == 10 || op == 11) && d.enabled(dstFaultByzantine):
		kind := 1 + dstReplyKind(
			(int(op-10)*6+sub)%int(dstReplyKinds-1),
		)

		// Without a checkpoint above it, an equal-work fork is a
		// valid chain and may legitimately win. On mainnet an
		// attacker cannot mine one, so discovery modes model liars
		// whose chains fail contextual checks instead. Peers that
		// are catching up may stop a reply short of the next
		// checkpoint, so the same holds for them.
		if kind == dstReplyFork &&
			(d.cfg.mode.discovery() || d.catchingUp()) {

			kind = dstReplyBadTime
		}
		label += " reply=" + kind.String()
		d.reply(slot, kind)

	case op == 9 && d.enabled(dstFaultCheckpointFork) &&
		!d.cfg.mode.discovery():

		label += " reply=" + dstReplyCheckpointFork.String()
		d.reply(slot, dstReplyCheckpointFork)

	case op == 12 && d.enabled(dstFaultRestart):
		d.restart()

	case op == 13 && d.enabled(dstFaultShutdown):
		d.shutdown()
		return

	case op == 14 && d.enabled(dstFaultRTT):
		if peer := d.current[slot]; peer != nil {
			rtt := time.Duration(sub+1) * 150 * time.Millisecond
			_ = d.bm.headerSync.UpdatePeerRTT(
				d.t.Context(), peer.Addr(), rtt,
			)
		}

	case op == 15:
		for slot := range d.current {
			d.reply(slot, dstReplyHonest)
		}

	default:
		honest()
	}
	d.pump()
	d.check("step " + label)
}

// restart stops the block manager and rebuilds it over the same durable
// stores, as a process restart would. Every connection drops.
func (d *dstRun) restart() {
	d.t.Helper()
	require.NoError(d.t, d.bm.Stop())
	synctest.Wait()
	for len(d.in.peer) > 0 {
		<-d.in.peer
	}
	for len(d.in.timer) > 0 {
		<-d.in.timer
	}
	for len(d.in.timeout) > 0 {
		<-d.in.timeout
	}
	d.restarts++
	d.transport.queued = nil
	clear(d.transport.blocked)
	clear(d.transport.ignoring)
	d.peers = list.New()
	old := d.current
	d.current = [dstPeerSlots]*ServerPeer{}
	d.build()
	for slot, peer := range old {
		if peer != nil {
			d.connect(slot)
		}
	}
	d.pump()
}

// shutdown stops the block manager at an arbitrary point and checks that no
// request or retry callback survives it.
func (d *dstRun) shutdown() {
	d.t.Helper()
	require.NoError(d.t, d.bm.Stop())
	d.stopped = true
	synctest.Wait()
	queued := func() int {
		return len(d.in.peer) + len(d.in.timer) +
			len(d.in.timeout)
	}
	pending := queued()
	time.Sleep(3 * dstStall)
	synctest.Wait()
	require.Equal(d.t, pending, queued(),
		"request/retry callback survived shutdown")
	require.Zero(d.t, d.bm.sessionForTest().ActiveRangeCount())
	require.Nil(d.t, d.bm.headerCommitRetryTimer)
	d.bm.QueueHeaders(wire.NewMsgHeaders(), d.current[0])
	require.Len(d.t, d.in.peer, pending)
}

// dwell lets virtual time run with the scripted phase's faults still in
// place: a blocked peer stays blocked, a stalled peer stays silent, a store
// that is down stays down, and peers that are catching up keep catching up.
// Only peers that never misbehaved answer, each tick, so the bounded-progress
// monitor sees how production fares with the honest peers it has. A tick is
// shorter than a request deadline, so a request to an honest peer is always
// answered before it expires.
func (d *dstRun) dwell() {
	d.t.Helper()
	for elapsed := time.Duration(0); elapsed < dstDwell; {
		for slot, peer := range d.current {
			if peer == nil || d.faulted[peer.Addr()] != "" {
				continue
			}
			for burst := 0; d.reply(slot, dstReplyHonest); burst++ {
				if burst == dstMaxBurst {
					d.t.Fatalf("peer in slot %d answered "+
						"%d requests without time "+
						"moving", slot, burst)
				}
			}
		}
		time.Sleep(dstDwellTick)
		elapsed += dstDwellTick
		if d.catchingUp() && elapsed%dstDwellCatchUpEvery == 0 {
			d.catchUp(min(d.transport.best+1, dstChainHeight))
		}
		d.pump()

		// Every handled message is checked already, and nothing the
		// monitor reads changes between messages, so a check here
		// only lets the elapsed time count.
		if elapsed%dstDwellCheckEvery == 0 {
			d.check("dwell")
		}
	}
	d.check("dwell_end")
}

// heal restores storage and gives every slot a responsive, honest peer. It
// changes only the environment, never scheduler state: replies and real
// deadlines must finish the work without directly invoking commit.
func (d *dstRun) heal() {
	d.t.Helper()
	d.inv.prog.on = false
	d.store.mode = dstStoreOK
	clear(d.transport.blocked)
	clear(d.transport.ignoring)

	// Only empty slots get a fresh peer. Replacing a faulted peer that is
	// still connected would run the done-peer path, which resets the
	// header state and restarts sync, and would hide a stall the faulted
	// peer left behind.
	for slot, peer := range d.current {
		if peer == nil {
			d.connect(slot)
		}
	}

	// A catching-up peer reaches the target without announcing it, so
	// production has to ask for what it does not know the peer has. The
	// peers above connect first, so none of them advertises the target
	// and restarts sync through the new-peer path.
	if d.catchingUp() {
		d.catchUp(dstChainHeight)
	}
	d.pump()
	idle := 0
	for rounds := 0; rounds < dstHealRounds; rounds++ {
		if d.quiescent() == nil {
			break
		}

		// Production may still drop peers that the scripted phase
		// faulted. Keep every slot filled so liveness never depends on
		// fewer honest peers than the confirmation policy needs.
		for slot, peer := range d.current {
			if peer == nil {
				d.connect(slot)
			}
		}
		progressed := false
		for slot := range d.current {
			if d.reply(slot, dstReplyHonest) {
				progressed = true
			}
		}
		// Let virtual time move every round, so production timers
		// such as the commit retry still fire while replies keep
		// arriving. Half a request timeout lets peers answer a request
		// sent this round before its deadline.
		// When nothing moves for a few rounds, wait out a peer
		// cooldown, which production recovers with its own wakeup.
		switch {
		case progressed:
			idle = 0
			time.Sleep(dstRequestTimeout / 2)
		case idle < 3:
			idle++
			time.Sleep(dstStall)
		default:
			idle = 0
			time.Sleep(defaultHeaderPeerCooldown)
		}
		d.pump()
	}
	d.check("healed")
}

// tipPhase follows the chain past the sync target, then announces a heavier
// branch from below the old tip. It drives the serial path's extension and
// reorg handling, the chain store rollback, and the reorg's block
// notifications.
func (d *dstRun) tipPhase() {
	d.t.Helper()
	fixture := dstChains()
	announce := func(chain []*wire.BlockHeader, from int) {
		best := uint32(len(chain) - 1)

		// Behind a tip that is not current, production follows only
		// its sync peer, so an announcement from another peer is
		// picked up when a peer is next asked, not at once. Until
		// then the node keeps the chain the peers left. The branch
		// then comes in a reply rather than whole in the
		// announcement, and a real peer replies with up to the wire
		// limit, so the discovery modes' cap, which only exists to
		// split sync into several spans, would cut the reorg short.
		// An inv names only the new tip, so the same holds when the
		// peers announce by inv.
		if d.catchingUp() || d.enabled(dstFaultInvAnnounce) {
			d.inv.orphaned = d.transport.chain
			d.transport.cap = dstWireCap
		}
		d.transport.chain = chain
		d.transport.best = best
		d.target = best
		if d.enabled(dstFaultInvAnnounce) {
			d.announceInv(chain[best].BlockHash())
			d.heal()
			return
		}
		for _, peer := range d.current {
			if peer != nil {
				peer.UpdateLastBlockHeight(int32(best))
			}
		}
		msg := wire.NewMsgHeaders()
		for _, header := range chain[from:] {
			copyHeader := *header
			require.NoError(d.t, msg.AddBlockHeader(&copyHeader))
		}
		// Announce from the sync peer, or any connected peer.
		peer := d.bm.SyncPeer()
		if peer == nil || d.slotOf(peer) < 0 {
			for slot := range d.current {
				if d.current[slot] == nil {
					d.connect(slot)
				}
			}
			peer = d.current[0]
		}
		d.deliver(&headersMsg{peer: peer, headers: msg})
		d.heal()
	}

	// Extend the honest chain by announcing the new blocks. The node
	// must reach the new tip before the next announcement, which would
	// otherwise draw a fresh request and hide one that was lost.
	announce(fixture.honest, dstChainHeight+1)
	d.check("tip_extended")
	require.NoError(d.t, d.quiescent(),
		"tip extension did not complete\n%s", d.describe())

	// A branch forking below the last checkpoint must be refused; above
	// it, the heavier branch must win.
	if d.cfg.mode.discovery() && d.cfg.mode != dstModeAnchor {
		d.inv.reorg = true
		announce(fixture.reorg, dstReorgFork+1)
		d.check("reorged")
	}
}

// announceInv announces tip as Bitcoin Core announces a block to a peer that
// never sent sendheaders: every connected peer sends an inv naming only the
// tip, in an order the seed picks. The inv carries no height, so no peer's
// advertised height changes. With churn on, the first peer to announce may be
// evicted once every peer announced, before it answers, as Core evicts
// inbound light clients first. Core peers announce a block within moments of
// each other, so the other invs arrive while the first request is in flight.
func (d *dstRun) announceInv(tip chainhash.Hash) {
	d.t.Helper()
	for slot := range d.current {
		if d.current[slot] == nil {
			d.connect(slot)
		}
	}
	d.pump()

	slots := d.rng.Perm(dstPeerSlots)
	for _, slot := range slots {
		peer := d.current[slot]
		if peer == nil {
			continue
		}
		inv := wire.NewMsgInv()
		require.NoError(d.t, inv.AddInvVect(
			wire.NewInvVect(wire.InvTypeBlock, &tip),
		))
		d.steps = append(d.steps, fmt.Sprintf("inv slot=%d", slot))
		d.bm.QueueInv(inv, peer)
		d.pump()
	}
	first := slots[0]
	if d.enabled(dstFaultChurn) && d.rng.IntN(2) == 0 &&
		d.current[first] != nil {

		d.fault(d.current[first], "churn")
		d.steps = append(d.steps, fmt.Sprintf("evict slot=%d", first))
		d.disconnect(first)
		d.pump()
	}
}

// check runs every per-event invariant.
func (d *dstRun) check(event string) {
	d.t.Helper()
	d.inv.check(event)
	d.steps = append(d.steps, fmt.Sprintf("%s:height=%d", event,
		d.inv.lastTip))
}

// snapshot returns the comparable outcome of the run, including the final
// range and peer tables so a divergence that changes no event is still seen.
func (d *dstRun) snapshot() dstSnapshot {
	ctx := d.t.Context()
	snapshot := dstSnapshot{
		Events: d.recorder.Events(), Steps: d.steps,
		Writes: d.store.writes, Bans: d.bans,
		Timeouts: d.timeouts, Sent: d.transport.sent,
		Restarts: d.restarts,
		Ntfns:    d.ntfns,
	}
	if d.stopped {
		return snapshot
	}
	manager := d.bm.headerSync.ManagerForTest()
	nextID := d.rangeIDLimit()
	for id := headersync.RangeID(1); id < nextID; id++ {
		rng, ok, err := manager.SnapshotRange(ctx, id)
		require.NoError(d.t, err)
		if ok {
			snapshot.Ranges = append(snapshot.Ranges, rng)
		}
	}
	for _, peer := range d.current {
		if peer == nil {
			continue
		}
		state, ok, err := manager.SnapshotPeer(ctx, peer.Addr())
		require.NoError(d.t, err)
		if ok {
			snapshot.Peers = append(snapshot.Peers, state)
		}
	}
	return snapshot
}

// describe renders the run for a failure message.
func (d *dstRun) describe() string {
	var out strings.Builder
	fmt.Fprintf(&out, "mode=%s faults=%#x\n", d.cfg.mode, d.cfg.faults)
	if !d.stopped {
		manager := d.bm.headerSync.ManagerForTest()
		nextID := d.rangeIDLimit()
		for id := headersync.RangeID(1); id < nextID; id++ {
			rng, _, _ := manager.SnapshotRange(d.t.Context(), id)
			fmt.Fprintf(&out, "range=%+v\n", rng)
		}
	}
	fmt.Fprintf(&out, "faulted=%v punished=%v\n", d.faulted, d.punished)
	if !d.stopped {
		var queued []string
		for _, request := range d.transport.queued {
			queued = append(queued, fmt.Sprintf("%s:%d..%d",
				request.peer.Addr(), request.start,
				request.stop))
		}
		syncPeer := "none"
		if peer := d.bm.SyncPeer(); peer != nil {
			syncPeer = peer.Addr()
		}
		fmt.Fprintf(&out, "sync_peer=%s serial_timer=%v queued=%v\n",
			syncPeer, d.bm.headerSyncTimer != nil, queued)
	}
	fmt.Fprintf(&out, "steps=%v\n", d.steps)
	return out.String()
}

// runHeaderTransportDST runs one seed to completion: the scripted fault phase,
// then healing, then the liveness and quiescence checks.
func runHeaderTransportDST(t *testing.T, script []byte) dstSnapshot {
	t.Helper()
	var result dstSnapshot
	synctest.Test(t, func(t *testing.T) {
		cfg, ops := decodeDSTScript(script)
		d := newDSTRun(t, cfg)
		for _, value := range ops {
			if d.stopped {
				break
			}
			d.step(value)
		}
		if !d.stopped {
			d.dwell()
			dstProgressRunDone(d, script)
		}
		if !d.stopped {
			d.heal()
			if d.enabled(dstFaultReorg) {
				d.tipPhase()
			}
			err := d.quiescent()
			require.NoError(t, err,
				"recovery did not complete; seed=%x\n%s",
				script, d.describe())
		}
		result = d.snapshot()
	})
	return result
}

// dstCorpus is the fixed seed corpus. Each entry is checked for determinism
// by running it twice.
var dstCorpus = [][]byte{
	{}, {0, 0, 0, 20, 10, 0}, {0, 0, 0, 0, 1}, {0, 0, 0, 4 + 16},
	{0, 255, 47, 133}, {0, 255, 47, 5, 6}, {0, 255, 47, 7, 4 + 16},
	{0, 255, 47, 10}, {0, 255, 47, 11},
	{0, 255, 47, 8, 20, 10, 0, 8},
	{0, 255, 47, 20, 21, 4 + 16, 5, 6},
	{1, 255, 47, 0, 1, 2, 15},
	{2, 255, 47, 0, 1, 2, 15},
	{3, 255, 47, 0, 1, 2, 15},
	{4, 255, 47, 0, 1, 2, 15},
	{3, 255, 47, 10 + 5*16, 0, 1, 2},
	{4, 255, 47, 10 + 5*16, 0, 1, 2},
	{2, 255, 47, 11, 10 + 6*16, 0, 1},
	{1, 255, 47, 8 + 16, 15, 15},
	{0, 255, 47, 8 + 32, 15, 15},
	{1, 255, 47, 9, 15, 15}, {1, 255, 47, 9 + 16*4, 15},
	{1, 255, 47, 12, 0, 15}, {3, 255, 47, 0, 12, 15},
	{1, 255, 47, 0, 13}, {3, 255, 47, 14, 14 + 16, 15},

	// A peer forks one block below the checkpoint the tip sits on, in
	// the serial and a checkpointed multi-peer mode.
	{0x0f, 0x00, 0x08, 0, 1, 2, 9, 9 + 16, 9 + 32, 0, 1, 2},
	{0, 0x00, 0x08, 0, 1, 2, 9, 9 + 16, 9 + 32, 0, 1, 2},

	// Peers announce the new tip only by an inv, as Bitcoin Core does to
	// a peer that never sent sendheaders, in every mode.
	{0, 0x00, 0x44, 0, 1, 2, 15}, {1, 0x00, 0x44, 0, 1, 2, 15},
	{2, 0x00, 0x44, 15, 15}, {3, 0x00, 0x44, 15, 15},
	{4, 0x00, 0x44, 15, 15}, {0x0f, 0x00, 0x44, 0, 1, 2, 15},

	// A peer drops requests without a reply, as Bitcoin Core does while
	// it reindexes, and peers below the minimum chain work drop them as
	// releases before v24 did during initial block download.
	{1, 0x00, 0x80, 7 + 48, 0, 1, 2, 15, 15},
	{3, 0x00, 0x80, 7 + 64, 15, 15, 15},
	{0x0f, 0x00, 0x80, 7 + 80, 0, 1, 2, 15},
	{1, 0x00, 0xb0, 15, 15, 15, 15, 15, 15, 15, 15, 15, 15},
	{3, 0x00, 0xb0, 15, 15, 15, 15, 15, 15, 15, 15, 15, 15},
	{0x0f, 0x00, 0xb0, 15, 15, 15, 15, 15, 15, 15, 15, 15, 15},
}

// dstRegressionSeeds are swarm seeds that found bugs, in hex. Each one is
// replayed by TestHeaderTransportDST so the fix stays fixed. Seeds found
// before the serial mode existed whose first byte ended in 0xf were
// re-encoded to a first byte with the same remainder mod five, so they keep
// their original mode. Seeds saved before the catch-up fault existed had
// bit 12 of their fault mask cleared, and seeds saved before the inv and
// ignore faults existed had bits 14 and 15 cleared, so they keep their
// original faults. Seeds with the block fault that were found while a blocked
// send returned an error now have the send accepted and dropped, since
// production's send cannot fail. They decode to the same ops and now exercise
// the request deadline instead.
var dstRegressionSeeds = []string{
	// An unsolicited reply that failed the checkpoint at the tip rolled
	// back to the tip itself, and the in-flight range requests above it
	// were dropped while the FSM still leased their ranges, so a range
	// stayed active with nothing requested.
	"aa630564674cabc59bfa6ecc713c11e3ad49752ff2d4",
	// An anchor reply past a catching-up peer's advertised height left
	// the target stale, so discovery asked again for the span the reply
	// went past, at once and for as long as the peer answered.
	"adb73d0fc9e67baa36f398cc44c54495289ce898",
	"6c531438f254a5c8cbe469b462bd4de12919b539d9600530d59eb81f3aa1",
	// Ambiguous commit stall, B2 ban, torn write in frontier discovery.
	"01ff2f180f0f", "00ff2f280f0f", "03ff2f000c0f",
	// F12 sticky rejection and F11 discovery livelock.
	"3141200b3030", "f4772208201c96081121373b6cafd5cc2f",
	"5479061c102b44973f909820a050fd3e8a5e6804bcf7de019326",
	// Staged leaks after serial writes and below-tip staging.
	"40732f9e5a32e68ede3bca6f1c12489bf5098721c492ae923a196503",
	"f4390d762a43ac360572c13572e5441c614e0973842cdf34b27ccb7ac94e08",
	// Overlap abort in anchor discovery.
	"34650c0de558c6aa",
	// Serial path cache and tip consistency.
	"4a1d27e96a0717c39ab32fbf0d1277596fb8b7a39d", "c4eb0a04faf7f3c5",
	"0e1b043680dbd3cd07e0df85e4b36d6ac7f867a544f1d718fd25941b",
	// F1 dispatch mirror calls that apply then fail, and the new-peer
	// dispatch stall.
	"7a6f2024c529a8e9abc0eb2e03b0b23f8c233fae580d45",
	"05ba0eae8c60fb040cf599bcb6a96b9296187a1b84081bf190f7120a25c4d67ab2ca",
	"4b682926ec48d9f1cfc8d123e73b08af8001434a9e289865",
	"66fa0297a69e52879dae65edd0af69832a418111e2d2e4a19d547675c48ccf4dbf",
	"3c7b037a39a6f46f3021287c317877d3",
	// Reorg notification deadlock, FSM left behind after a failed serial
	// write, retry after a failed serial write, and the stale next
	// checkpoint that let a fork past three checkpoints.
	"d77b2606ee817e1a5b31f65e4e6905ccf1855ce8db5a79de89bd96fa12e126530d45",
	"195120c67404a29dc585cb8637de9b98c333e983a88d92704c",
	"ded4087caf9a7882f5425aeef6378aab1779baf98a6629f1bde352",
	"7453247a3d22a22f18b5abbffa735e7e8c81bf47ada842d000dc95854477",
	// A node whose stored tip was orphaned while it was stopped, and an
	// unvalidated anchor no honest peer knows. Both stalled discovery
	// once peers answered an unknown locator from genesis, as real ones
	// do. The rest are honest anchors wrongly rejected on a late reply
	// by an earlier version of that fix.
	"a2400eaa4967d3d63b2c1f8f",
	"fdd009720864fe8207034484dd6ecc47a749f0568601faaba7",
	"c5d929aaa15a68c3839f", "3a5f2c3f8a599ac6cddd2c6b3f728eb0",
	"a8360874e9cb4b382946d1031a4ecdad98aef92d69d831e789614565745b",
	"b33d2a1f13589d746bc11da0229964490c921830bccf599f9e85",
	"a8c903e4d6aa6ebf2144a151f8d195e642332e8483",
	"53742fd8d312081b844a3ce304b2508f098f39d61e955055",
	"7c1e2c6cfea552a9f288ce98f4deaeb0b6467c30e44590e77fba433d3b",
	// An unvalidated anchor no honest peer knows, two spans above the
	// tip, and ranges leased from one. Peers answered from below the
	// start, the reply was dropped, and each honest lessee timed out.
	"627a00ca47b81c844965b35ba8b3e93a12b9dd4a", "57e3069a79cb901ba0c0",
	"256924aa5a07db14680fee2bef3fdb1498f62e57436c5b61b7932cc925c00a3f",
	// A late discovery reply matched to a range from the same locator,
	// and heal phases that lost peers mid-recovery.
	"c54928254d53ba71b6c1416f29523562a5",
	"277d25d4a62964a270d68e72b3131be1f056dbf0",
	"5efc0649b1dba97bb29b86658bf2a2bad9c4a9900330885243bf",
	"2c320c3e81d1e62029fc492b6b9029a02395adcd82d151cc",
	// A corrupt discovery reply winning an anchor, a lagging peer asked
	// for blocks it never had, and work queued above every peer's tip.
	"81cb061289d3bc6f773c1341504a585a1a1d6e1055bcad",
	"44f90d239f8f0c0caa711003bea0fe34e8ce7bd3aa3919ced732cf38cef0",
	"17d102321aed3719ba5dda26f1eb1020cf00ffa933c8e3f193c7ba",
	// A blocked peer whose cooldown expired with nothing to wake it.
	"594a287c17b7ef352630f8133cea52e3f222a8451e7a1c1575c1b2",
	"84590edd1aa359a3df8e520794782a7397b87325138fd79aeef7cdc3f5384d",
	// A reply judged against a range the serial writer already committed.
	"1b66026e6b5a8ed82ea0095936fa89bca0430d",
	// Serial mode: a follow-up request to a non-sync peer cancelling the
	// sync peer's deadline, and a failed follow-up send to the sync peer.
	"8fc123f7bba5c713c3f4ceaafb8a912e6a8fc5d48377eff027b7",
	"cfc8287fa5b27e053a45c56ba6de82f71fa3bbd6",
	// Serial mode: a sync peer answering empty kept the role with no
	// request and no deadline.
	"ff6200a6106ae838014c714ad54cff39b6ba0afdbaf2842424993232d5",
	// F12: honest reporters quarantined for conflicting with a liar's
	// anchor. The policy now punishes neither side of a conflict.
	"365d28fb129240283bd86bb9d9bd236a2a07925a7de7fb63f43bc24ea5d3f3156f",
	"186401560b6e4831835530ec47fd115e2bf62f633452a7d0b5b732df4b9841",
	"81eb0091c01b17af6d3e0c72789cd1ce752241dcbece886bc42072",
	"d6ec20470bbf211a18da94056b57d4a729007a21f848",
	// F13: honest repliers quarantined for failing the stop hash of a
	// liar's unvalidated anchor.
	"a7f3044afd06eb171b32511aa021d493a12ee6d5e92aa4ced9ef1e",
	"897c2d6193c399491bca7305ac2e994a47f0c52108ff434870",
	"127524c81d77a6058ebb494bc4054ffdb9042c850787e3539057ab50a5a67fba8cfa",
	"d0e1209ffbe8d1b8b5c3faf3304ab6b2bc3ac87e74",
	"8e7e2ccdcb27cc79c96a4d3e4da0e8957b82c4e527b0b91bfe81acbc8609e8",
	"4ef1021e83fb1beaea63",
	"494d09b6faa77c5a69166c43d7c4f9a95b492cce8c09e5",
	// An empty reply to an earlier request, judged against a newer
	// discovery request, quarantined an honest peer. The first of these
	// failed on master too.
	"5cc8047d4520b80a59bb255aab27",
	"526a24b9301b9ce31be95ec8c1",
	"635c07d19e3960ab1c58bf30ec24079684280b2005c6715b36a25804f03ec980",
	// A cooldown wake during a serial request did not restart discovery,
	// leaving the run at the start of a span. Both failed on master too.
	"3b99235246439b97826bf25fb7599ff9771bd7f35346",
	"aeca234c59bb103ea898c7c357d9aa5baff19fc3e6356ab43b37",
	"95fa0afe7fd958e24d1739244c793b813bdb8e99335f",
	"0e4f29ec33eef329041c7327304be653c92991f37e6ef9",
	// Rejecting an anchor that another peer contradicts dropped an honest
	// peer's discovery request from it, and the late reply was read
	// against the tip and disconnected the peer.
	"b17723de27092b2886d3863096beea",
	// A range reply that forked below a checkpoint was judged on the
	// serial path and lost, and nothing moved sync along afterwards.
	"bfdb0fdefa88449e5975b1f4b9f715b9db",
	// Peers that catch up without announcing: header sync stopped once
	// the sync peer had nothing past the tip, or once every peer was
	// behind it, and nothing asked again. One seed per mode the fault
	// applies to.
	"0100100f0f0f0f0f0f0f0f0f0f", "0200100f0f0f0f0f0f0f0f0f0f",
	"0300100f0f0f0f0f0f0f0f0f0f", "0400100f0f0f0f0f0f0f0f0f0f",
	"0f00100f0f0f0f0f0f0f0f0f0f",
	// The same with every fault, where a serial deadline left set after
	// it fired kept the tip probe from ever asking.
	"04ff1f0001020f", "04ff1f5a000102",
	// A range owner was handed a discovery request on every sync restart
	// before its range went out, so the range was never requested.
	"9ad01afc9288e2aac08271cf45cd33a0ee2a7ee0c293",
	// Peers below the minimum chain work answer with nothing while
	// advertising a height that covers the range. The empty reply was
	// judged an invalid block and the honest peer quarantined.
	"0100300f0f0f0f0f0f0f0f0f0f",
	"06a9392b806fa2143f4ffaba56a1b04340317ef5d453bb",
	// A catching-up peer leased a range past its own tip answered with
	// the headers it had, and the short reply was judged an invalid
	// block.
	"ca271e837bd40d54acf8b56bb374e68544",
	"52b51bd3c39a4c24d745c2b0b737cb45d6a50ae35af6df566e0e56e35a768ba3",
	"d4741ab42673e42770d5a310ddbe56bd85b6e5b0e1579904923590398be63ef7",
	"709d1e733c449e5ba97f3d65ec6d66330e95b9aa47923a71dcd27281e7",

	// The tip probe waited out a stalled peer's two minute cooldown
	// before asking the honest peer that was still connected. Found by the
	// bounded-progress monitor during the dwell, in a frontier1 and a
	// serial run.
	"a8f81c996b171db9d6700f70e025",
	"5f18126bd6ac673220",

	// Peers announce by inv, as Bitcoin Core does, and the first one to
	// announce is evicted before it answers. The invs of the others came
	// while its request was in flight and drew nothing, so the block was
	// never fetched.
	"7cfd6e22501ed3b6", "81a5ee9bbe5a402603d107e387c9",
	"ae5e6c5c14623263918bf09c64d680b5302f5f8889b4d3894b2aa3ce",
}

// dstSeeds returns the fixed corpus plus every regression seed.
func dstSeeds(t testing.TB) [][]byte {
	seeds := append([][]byte(nil), dstCorpus...)
	for _, encoded := range dstRegressionSeeds {
		seed, err := hex.DecodeString(encoded)
		require.NoError(t, err)
		seeds = append(seeds, seed)
	}
	return seeds
}

func TestHeaderTransportDST(t *testing.T) {
	for _, seed := range dstSeeds(t) {
		t.Run(fmt.Sprintf("%x", seed), func(t *testing.T) {
			first := runHeaderTransportDST(t, seed)
			require.Equal(t, first, runHeaderTransportDST(t, seed),
				"same seed produced a different trace")
		})
	}
}

func FuzzHeaderTransportDST(f *testing.F) {
	for _, seed := range dstSeeds(f) {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed []byte) {
		first := runHeaderTransportDST(t, seed)

		// Determinism is verified on the fixed corpus. Re-run a cheap
		// sample of generated inputs too, keyed by content so a saved
		// input replays the same way.
		if sha256.Sum256(seed)[0]%16 == 0 {
			require.Equal(t, first, runHeaderTransportDST(t, seed))
		}
	})
}

// dstSwarmSeed derives the i-th swarm seed of a campaign.
func dstSwarmSeed(rng *rand.Rand) []byte {
	seed := make([]byte, 3+rng.IntN(dstMaxSteps))
	for i := range seed {
		seed[i] = byte(rng.Uint32())
	}
	return seed
}

// dstDump names a file to receive one line per seed with a digest of the seed's
// full snapshot. A refactor that claims no behaviour change should produce the
// same file before and after.
var dstDump = flag.String("dst.dump", "", "write per-seed snapshot digests")

// TestHeaderTransportDSTDump writes the digest of every corpus and regression
// seed, plus the swarm that -dst.seed and -dst.swarm select, to -dst.dump.
func TestHeaderTransportDSTDump(t *testing.T) {
	if *dstDump == "" {
		t.Skip("set -dst.dump to write snapshot digests")
	}

	seeds := dstSeeds(t)
	rng := rand.New(rand.NewPCG(*dstSwarmSeedFlag, 0))
	for i := 0; i < *dstSwarmRuns; i++ {
		seeds = append(seeds, dstSwarmSeed(rng))
	}

	var out strings.Builder
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("%x", seed), func(t *testing.T) {
			snapshot := runHeaderTransportDST(t, seed)
			digest := sha256.Sum256(
				[]byte(fmt.Sprintf("%+v", snapshot)),
			)
			fmt.Fprintf(&out, "%x %x\n", seed, digest)
		})
	}
	require.NoError(t, os.WriteFile(*dstDump, []byte(out.String()), 0o644))
}

// TestHeaderTransportDSTSwarm runs a fixed, reproducible swarm campaign. Each
// seed draws its own mode and fault set. Set the count with -dst.swarm.
func TestHeaderTransportDSTSwarm(t *testing.T) {
	rng := rand.New(rand.NewPCG(*dstSwarmSeedFlag, 0))
	for i := 0; i < *dstSwarmRuns; i++ {
		seed := dstSwarmSeed(rng)
		ok := t.Run(fmt.Sprintf("%d_%x", i, seed), func(t *testing.T) {
			runHeaderTransportDST(t, seed)
		})
		if !ok {
			t.Fatalf("swarm seed %d failed after %d runs: %x", i,
				i+1, seed)
		}
	}
	t.Logf("progress: %s", dstProgressExcuseReport())
}

func TestHeaderTransportCheckpointRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDSTRun(t, dstConfig{mode: dstModeCheckpoint})
		d.store.mode = dstStoreDown
		for slot := range d.current {
			d.reply(slot, dstReplyHonest)
		}
		d.pump()
		require.Zero(t, d.inv.lastTip)
		require.NotNil(t, d.bm.headerCommitRetryTimer)
		sent := d.transport.sent
		d.store.mode = dstStoreOK
		time.Sleep(time.Second)
		d.pump()
		require.EqualValues(t, 2, d.inv.lastTip)
		require.Greater(t, d.transport.sent, sent,
			"retry must dispatch the next checkpoint span")
	})
}

func TestHeaderTransportDuplicatePreservesRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDSTRun(t, dstConfig{mode: dstModeCheckpointAll})
		require.True(t, d.reply(0, dstReplyHonest))
		manager := d.bm.headerSync.ManagerForTest()
		peerID := d.current[0].Addr()
		before, ok, err := manager.SnapshotPeer(t.Context(), peerID)
		require.NoError(t, err)
		require.True(t, ok)
		require.NotEqual(t, headersync.NoRange, before.ActiveRange)
		events := d.recorder.Events()
		d.deliver(d.last[0])
		after, ok, err := manager.SnapshotPeer(t.Context(), peerID)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, before, after,
			"duplicate changed ownership or peer quality")
		require.Equal(t, events, d.recorder.Events())
		require.True(t, d.bm.sessionForTest().RangeActive(peerID))
	})
}

func TestHeaderTransportFailedCompatibilityWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDSTRun(t, dstConfig{mode: dstModeCheckpointAll})
		// Remove request matching to exercise the compatibility writer.
		// The original failing seed entered this path with a duplicate.
		d.inv.skipLeases = true
		d.bm.sessionForTest().StopAll()
		d.store.mode = dstStoreDown
		message := wire.NewMsgHeaders()
		for _, header := range dstChains().honest[1:3] {
			require.NoError(t, message.AddBlockHeader(header))
		}
		d.deliver(&headersMsg{peer: d.current[0], headers: message})
		require.Zero(t, d.inv.lastTip)
		require.Empty(t, d.store.writes)
		require.Zero(t, d.bm.tipForTest().Tip().Height)
	})
}

func TestHeaderTransportDSTShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDSTRun(t, dstConfig{mode: dstModeCheckpointAll})
		require.NotZero(t, d.bm.sessionForTest().ActiveRangeCount())
		d.bm.scheduleHeaderCommitRetry()
		d.shutdown()
	})
}

func TestHeaderCommitRetryGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDSTRun(t, dstConfig{mode: dstModeCheckpointAll})
		d.bm.scheduleHeaderCommitRetry()
		first := d.bm.headerCommitRetryTimer
		generation := d.bm.headerCommitRetryID
		d.bm.scheduleHeaderCommitRetry()
		require.Same(t, first, d.bm.headerCommitRetryTimer)
		d.bm.cancelHeaderCommitRetry()
		d.bm.scheduleHeaderCommitRetry()
		replacement := d.bm.headerCommitRetryTimer
		d.bm.handlePeerMessage(d.peers, &headerSyncCommitRetryMsg{
			generation: generation,
		})
		require.Same(t, replacement, d.bm.headerCommitRetryTimer,
			"obsolete wakeup consumed a replacement timer")
	})
}

// TestHeaderCooldownWakeup checks that a blocked header peer is recovered when
// its cooldown expires, with no other event. Recovery used to happen only
// while dispatching, so a sync waiting on that peer, such as for a second
// anchor observation, never dispatched again.
func TestHeaderCooldownWakeup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Finish sync first, so no request can time out meanwhile.
		d := newDSTRun(t, dstConfig{mode: dstModeFrontier2})
		d.heal()
		require.NoError(t, d.quiescent())
		peer := d.current[1]
		d.fault(peer, "blocked")
		d.bm.updateHeaderSyncPeerState(peer, headersync.PeerBlocked)
		require.NotNil(t, d.bm.headerCooldownTimer)

		time.Sleep(defaultHeaderPeerCooldown)
		d.pump()
		manager := d.bm.headerSync.ManagerForTest()
		snapshot, ok, err := manager.SnapshotPeer(
			t.Context(), peer.Addr(),
		)
		require.NoError(t, err)
		require.True(t, ok)
		require.NotEqual(t, headersync.PeerBlocked, snapshot.State,
			"cooldown expired without recovering the peer")
	})
}

// flakyTipStore fails one ChainTip call and counts calls. The count is
// atomic because the filter sync loop reads the tip on its own goroutine
// while the test inspects it.
type flakyTipStore struct {
	*memBlockHeaderStore
	failAt int32
	calls  atomic.Int32
}

// ChainTip fails the failAt-th call.
func (s *flakyTipStore) ChainTip() (*wire.BlockHeader, uint32, error) {
	if s.calls.Add(1) == s.failAt {
		return nil, 0, errDSTWrite
	}
	return s.memBlockHeaderStore.ChainTip()
}

// TestCFHandlerRetriesTipError checks that a failed block header tip read
// does not end filter header sync. The loop used to log it as critical and
// return, which stopped filter sync until restart; with the SQL backends that
// read can fail transiently.
func TestCFHandlerRetriesTipError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bm, store := setupDSTBlockManager(t)
		genesis := chaincfg.SimNetParams.GenesisBlock.Header
		bm.cfg.TimeSource = dstMedianTime{
			MedianTimeSource: bm.cfg.TimeSource,
			offset:           time.Until(genesis.Timestamp),
		}
		// The first read is the loop's own tip read. Fail the second,
		// the chain store snapshot that the checkpointed fetch takes,
		// so the loop retries from its wait.
		flaky := &flakyTipStore{memBlockHeaderStore: store, failAt: 2}
		bm.cfg.BlockHeaders = flaky

		done := make(chan struct{})
		go func() {
			defer close(done)
			bm.cfSync.filterSyncLoop()
		}()
		synctest.Wait()
		calls := flaky.calls.Load()
		require.GreaterOrEqual(
			t, calls, int32(2), "tip was never read",
		)

		select {
		case <-done:
			t.Fatal("filter sync exited after a tip read error")
		default:
		}
		time.Sleep(retryTimeout)
		synctest.Wait()
		require.Greater(t, flaky.calls.Load(), calls,
			"filter sync never read the tip again")

		require.NoError(t, bm.Stop())
		<-done
	})
}

// locatorRecorder records the locators of serial getheaders requests.
type locatorRecorder struct {
	requests []blockchain.BlockLocator
	peers    []*ServerPeer
}

// SendGetHeaders records one request.
func (r *locatorRecorder) SendGetHeaders(peer *ServerPeer,
	locator blockchain.BlockLocator, _ *chainhash.Hash) error {

	r.requests = append(r.requests, locator)
	r.peers = append(r.peers, peer)
	return nil
}

// TestSerialFollowUpUsesFullLocator checks that a serial follow-up sent to the
// sync peer after another peer's batch carries our full locator. The batch's
// last hash alone may be unknown to the sync peer, which then answers from
// genesis with headers we have, and its deadline expires on an honest peer.
func TestSerialFollowUpUsesFullLocator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bm, _ := setupDSTBlockManager(t)
		genesis := chaincfg.SimNetParams.GenesisBlock.Header
		bm.cfg.TimeSource = dstMedianTime{
			MedianTimeSource: bm.cfg.TimeSource,
			offset: time.Until(
				genesis.Timestamp.Add(time.Hour),
			),
		}
		recorder := &locatorRecorder{}
		bm.cfg.HeaderTransport = recorder
		t.Cleanup(func() { require.NoError(t, bm.Stop()) })

		syncPeer := newTestServerPeer(t, "127.0.0.1:8333", 12)
		other := newTestServerPeer(t, "127.0.0.2:8333", 12)
		peers := list.New()
		peers.PushBack(syncPeer)
		peers.PushBack(other)
		bm.setSyncPeer(syncPeer)

		msg := wire.NewMsgHeaders()
		for _, header := range dstChains().honest[1:3] {
			require.NoError(t, msg.AddBlockHeader(header))
		}
		bm.handleHeadersMsgWithPeers(peers, &headersMsg{
			peer: other, headers: msg,
		})
		settleHeaderCommit(t, bm, peers)

		require.Len(t, recorder.requests, 1)
		require.Same(t, syncPeer, recorder.peers[0])
		locator := recorder.requests[0]
		require.Greater(t, len(locator), 1,
			"sync peer got only another peer's batch hash")
		require.Equal(t, genesis.BlockHash(), *locator[len(locator)-1])
	})
}

// dstFilterType is the filter type the cfheader regressions fetch. It is a
// variable so the fetch functions keep a real filter type parameter.
var dstFilterType = wire.GCSFilterRegular

// ackLostFilterStore lands the first filter header write and then reports an
// error, like a SQL commit whose acknowledgement was lost. With failTip set,
// the first tip read after that fails too.
type ackLostFilterStore struct {
	headerfs.FilterHeaderStore
	lost    bool
	failTip bool
}

// ChainTip fails once after the lost write when failTip is set.
func (s *ackLostFilterStore) ChainTip() (*chainhash.Hash, uint32, error) {
	if s.lost && s.failTip {
		s.failTip = false
		return nil, 0, errDSTWrite
	}
	return s.FilterHeaderStore.ChainTip()
}

// WriteHeaders writes the batch and fails the first write after it lands.
func (s *ackLostFilterStore) WriteHeaders(
	headers ...headerfs.FilterHeader) error {

	if err := s.FilterHeaderStore.WriteHeaders(headers...); err != nil {
		return err
	}
	if !s.lost {
		s.lost = true
		return errDSTWrite
	}
	return nil
}

// TestCFHeaderLostWriteAckPublishesDurablePrefix is the regression for a
// filter header write that lands but reports an error. writeFilterHeaders
// returned before publishing the tip and the connected notifications, and the
// retry found the store already at the checkpoint, planned nothing and
// returned: the published tip stayed behind disk for good and the
// notifications for that prefix were never sent. Both nothing-to-do paths,
// checkpointed and uncheckpointed, must publish the durable prefix, including
// when the publish attempted right after the failed write could not read the
// store either.
func TestCFHeaderLostWriteAckPublishesDurablePrefix(t *testing.T) {
	for _, checkpointed := range []bool{true, false} {
		for _, failTip := range []bool{false, true} {
			name := fmt.Sprintf("checkpointed=%v/tip_read_fails=%v",
				checkpointed, failTip)
			t.Run(name, func(t *testing.T) {
				runCFHeaderLostWriteAck(
					t, checkpointed, failTip,
				)
			})
		}
	}
}

// runCFHeaderLostWriteAck writes one checkpoint interval of filter headers
// through a store that loses the write's acknowledgement, then retries
// through one of the fetch paths.
func runCFHeaderLostWriteAck(t *testing.T, checkpointed, failTip bool) {
	synctest.Test(t, func(t *testing.T) {
		params := &chaincfg.SimNetParams
		bm, blocks := setupDSTBlockManager(t)
		filters, err := newMemFilterHeaderStore(params)
		require.NoError(t, err)
		store := &ackLostFilterStore{
			FilterHeaderStore: filters, failTip: failTip,
		}
		bm.cfg.RegFilterHeaders = store

		// One checkpoint interval of block headers, and a cfheaders
		// message covering it.
		prev, _, err := filters.ChainTip()
		require.NoError(t, err)
		msg := &wire.MsgCFHeaders{PrevFilterHeader: *prev}
		parent := params.GenesisBlock.Header
		var headers []headerfs.BlockHeader
		for height := uint32(1); height <= wire.CFCheckptInterval; {
			header := wire.BlockHeader{
				PrevBlock: parent.BlockHash(),
				Timestamp: parent.Timestamp,
				Nonce:     height,
			}
			headers = append(headers, headerfs.BlockHeader{
				BlockHeader: &header, Height: height,
			})
			filterHash := chainhash.DoubleHashH(
				[]byte{byte(height), byte(height >> 8)},
			)
			msg.FilterHashes = append(msg.FilterHashes, &filterHash)
			parent = header
			height++
		}
		require.NoError(t, blocks.WriteHeaders(headers...))
		msg.StopHash = parent.BlockHash()

		// Collect every connected notification in order.
		var connected []uint32
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case ntfn := <-bm.blockNtfnChan:
					connected = append(connected,
						ntfn.Height())
				case <-bm.quit:
					return
				}
			}
		}()
		t.Cleanup(func() {
			_ = bm.Stop()
			<-done
		})

		_, _, err = bm.cfSync.submitCFHeaders([]*wire.MsgCFHeaders{msg})
		require.ErrorIs(t, err, errDSTWrite)
		checkpoint, durable, err := filters.ChainTip()
		require.NoError(t, err)
		require.EqualValues(t, wire.CFCheckptInterval, durable)

		// Retry through the path under test: nothing is left to
		// fetch, so it must still publish what is on disk.
		if checkpointed {
			require.NoError(t, fetchCheckpointedAtTip(
				bm.cfSync, []*chainhash.Hash{checkpoint},
				store,
			))
		} else {
			require.NoError(t, bm.cfSync.getUncheckpointedCFHeaders(
				dstFilterType,
			))
		}
		synctest.Wait()

		tips := bm.tipFeed.Snapshot()
		published := tips.FilterHeight
		publishedHash := tips.FilterHash
		require.EqualValues(t, durable, published,
			"retry left the durable prefix unpublished")
		require.Equal(t, parent.BlockHash(), publishedHash)
		require.Len(t, connected, int(wire.CFCheckptInterval))
		for i, height := range connected {
			require.EqualValues(t, i+1, height)
		}
	})
}

// TestHeaderSyncOpCtxCancelledOnStop checks that shutdown cancels headersync
// driver events. The op context used to derive from context.Background, so
// Stop could wait out the full deadline for every event still pending.
func TestHeaderSyncOpCtxCancelledOnStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDSTRun(t, dstConfig{mode: dstModeCheckpointAll})
		ctx, cancel := d.bm.headerSyncOpCtx()
		defer cancel()
		require.NoError(t, ctx.Err())

		d.stopped = true
		require.NoError(t, d.bm.Stop())
		require.ErrorIs(t, ctx.Err(), context.Canceled)
	})
}

// TestHeaderTransportAmbiguousCommit is the regression for an ambiguous header
// commit. A write that lands but reports an error, a write that lands in part,
// or a CommitReadyRanges call that fails after a successful write all used to
// leave memory behind disk, after which the commit retry never connected and
// header sync stalled until restart.
func TestHeaderTransportAmbiguousCommit(t *testing.T) {
	cases := []struct {
		name  string
		store dstStoreMode
	}{
		{name: "ack_lost", store: dstStoreAckLost},
		{name: "torn", store: dstStoreTorn},
	}
	modes := []dstMode{
		dstModeCheckpointAll, dstModeCheckpoint, dstModeFrontier1,
	}
	for _, tc := range cases {
		for _, mode := range modes {
			name := tc.name + "/" + mode.String()
			t.Run(name, func(t *testing.T) {
				runAmbiguousCommit(t, mode, tc.store)
			})
		}
	}
}

// runAmbiguousCommit arms one ambiguous fault for the first commit, heals,
// and requires the run to reach the honest tip with nothing left over.
func runAmbiguousCommit(t *testing.T, mode dstMode, store dstStoreMode) {
	synctest.Test(t, func(t *testing.T) {
		d := newDSTRun(t, dstConfig{mode: mode})
		d.store.mode = store

		// Let the first replies hit the fault before healing clears
		// it. The bootstrap window may hold discovery back, so give it
		// time to expire.
		for i := 0; i < 2; i++ {
			for slot := range d.current {
				d.reply(slot, dstReplyHonest)
			}
			time.Sleep(headerSyncBootstrapMaxWait)
			d.pump()
		}
		// The fault must actually have fired, which a store reports as
		// one ambiguous write.
		require.Equal(t, 1, d.store.ambiguous,
			"store fault never fired")
		d.heal()
		require.NoError(t, d.quiescent(), d.describe())
	})
}

// TestHeaderTransportOrphanedTip checks that a node whose stored tip was
// orphaned while it was offline reorgs onto the heavier chain after a
// restart. The peers switch to the reorg branch while the block manager is
// stopped, so the restart sees a stored tip they no longer serve, and the
// node is behind them, which sends it through anchor discovery.
//
// The checkpointed variants put checkpoints below the fork. Those are trusted
// anchors, and a locator that names them ahead of the stored chain gets an
// answer from the last checkpoint, which never reaches the fork.
func TestHeaderTransportOrphanedTip(t *testing.T) {
	for _, mode := range []dstMode{
		dstModeFrontier1, dstModeFrontier2,
	} {
		for _, low := range []bool{false, true} {
			name := mode.String()
			if low {
				name += "_checkpointed"
			}
			cfg := dstConfig{mode: mode, lowCheckpoints: low}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					runOrphanedTip(t, cfg)
				})
			})
		}
	}
}

func runOrphanedTip(t *testing.T, cfg dstConfig) {
	d := newDSTRun(t, cfg)
	d.heal()
	require.NoError(t, d.quiescent(), d.describe())

	// Stop, move every peer to the heavier branch that forks below our
	// tip, and come back over the same stores.
	require.NoError(t, d.bm.Stop())
	synctest.Wait()
	fixture := dstChains()
	_, storedTip, err := d.store.ChainTip()
	require.NoError(t, err)
	d.inv.orphaned = d.transport.chain[:storedTip+1]
	d.transport.chain = fixture.reorg
	d.transport.best = uint32(len(fixture.reorg) - 1)
	d.target = d.transport.best
	d.inv.reorg = true
	for _, peer := range d.current {
		if peer != nil {
			peer.UpdateLastBlockHeight(int32(d.transport.best))
		}
	}
	d.restart()
	d.heal()
	require.NoError(t, d.quiescent(), d.describe())

	tip, height, err := d.store.ChainTip()
	require.NoError(t, err)
	require.Equal(t, d.transport.best, height)
	require.Equal(t, fixture.reorg[height].BlockHash(), tip.BlockHash())
}
