package neutrino

// This file holds a deterministic simulation test of filter header sync
// against a swarm of honest and byzantine filter peers. The production
// filtersync.Syncer and the cfHeaderSync executor run for real, with the real
// work manager broadcasting to the peers. Only the world is simulated: the
// peers behind the Broadcaster and CFHeaderPeers, the header stores, GetBlock
// and the clock, which is the virtual clock of a testing/synctest bubble.

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/btcsuite/btcd/blockchain"
	"github.com/btcsuite/btcd/btcutil/v2"
	"github.com/btcsuite/btcd/btcutil/v2/gcs"
	"github.com/btcsuite/btcd/btcutil/v2/gcs/builder"
	"github.com/btcsuite/btcd/chaincfg/v2"
	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/chainstore"
	"github.com/lightninglabs/neutrino/filtersync"
	"github.com/lightninglabs/neutrino/headerfs"
	querysyncwm "github.com/lightninglabs/neutrino/querysync/workmanager"
)

const (
	// cfhChainHeight is the height of the fixture chain. It holds two
	// filter checkpoints and room above them for the tip to grow.
	cfhChainHeight = 2400

	// cfhMaxOps bounds the op bytes a seed carries.
	cfhMaxOps = 64

	// cfhMaxEffects bounds the Syncer effects of a whole run, so a run
	// that loops without consuming ops fails instead of hanging.
	cfhMaxEffects = 2000

	// cfhHealEffects bounds the Syncer effects after the ops run out.
	// Filter sync must reach its goal within them.
	cfhHealEffects = 150

	// cfhHealTime bounds the virtual time after the ops run out.
	cfhHealTime = 10 * time.Minute
)

// cfhMode is the starting point of a run. Both modes run the same Syncer from
// the start; they differ in where the stores stand.
type cfhMode uint8

const (
	// cfhModeTip starts with the filter tip a few blocks below the block
	// tip, above the last filter checkpoint, so the filter tip only moves
	// through uncheckpointed rounds. New blocks can arrive during the
	// run.
	cfhModeTip cfhMode = iota

	// cfhModeCheckpoint starts with the filter tip between the first and
	// second checkpoints and the block tip past the second, so the peers'
	// checkpoints, honest or not, decide what the Syncer fetches. The run
	// ends once the Syncer settles on checkpoints to fetch headers
	// against.
	cfhModeCheckpoint
)

// String returns the name of the mode.
func (m cfhMode) String() string {
	if m == cfhModeCheckpoint {
		return "checkpoint"
	}

	return "tip"
}

// cfhFault is a class of fault a seed can enable. Swarm testing turns a
// random subset on per seed. An op whose class is off does the honest thing.
type cfhFault uint8

const (
	// cfhForge lets byzantine peers forge replies: filter hashes,
	// previous filter headers, filters and checkpoints.
	cfhForge cfhFault = 1 << iota

	// cfhSilent lets byzantine peers stay connected and never answer,
	// and honest peers miss the filter query that follows cfheaders
	// they answered, drawing on their budget. An honest peer that
	// answered cfheaders has the block, so that isn't lag.
	cfhSilent

	// cfhDisconnect lets peers disconnect without answering. Honest
	// peers draw on a budget and come back within cfhHonestDownSteps.
	cfhDisconnect

	// cfhReconnect lets peers disconnect and reconnect within the round
	// on a new connection. Honest peers draw on the same budget.
	cfhReconnect

	// cfhLate lets a peer that is down connect after we noted who to
	// ask, and answer.
	cfhLate

	// cfhSlow lets peers answer late in a round, after a retry.
	cfhSlow

	// cfhExtend lets new blocks arrive once filter sync caught up.
	cfhExtend

	// cfhLag lets honest peers lack the block they're asked about, so
	// they stay silent. It is off in the default swarm: if no honest
	// peer has the block, a byzantine reply can be written, and the
	// quorum isn't meant to close that.
	cfhLag
)

// cfhDefaultFaults is every fault class but honest lag.
const cfhDefaultFaults = ^cfhLag

// cfhFaultNames names each fault class, in bit order.
var cfhFaultNames = []string{
	"forge", "silent", "disconnect", "reconnect", "late", "slow",
	"extend", "lag",
}

// String lists the enabled fault classes.
func (f cfhFault) String() string {
	var names []string
	for i, name := range cfhFaultNames {
		if f&(1<<i) != 0 {
			names = append(names, name)
		}
	}

	return strings.Join(names, "+")
}

// cfhConfig is a decoded seed.
type cfhConfig struct {
	mode      cfhMode
	faults    cfhFault
	honest    int
	byzantine int
	ops       []byte

	// correlated makes every honest peer act on the same op in a round,
	// as when one outage or partition hits all of them at once.
	correlated bool

	// corruptTip starts a tip mode run with a zero filter header stored
	// at the filter tip, as a store with zero-filled records at its tip
	// has. Every honest peer then disagrees with our tip, and a byzantine
	// peer can agree with it. The run must never ban an honest peer for
	// that, never write on top of the tip, and must report the store
	// disagreeing with the peers once they heal.
	corruptTip bool
}

// decodeCFHSeed decodes a seed. Byte 0 picks the mode (bit 0), whether honest
// faults are correlated (bit 1), the number of honest peers (bits 4 and 5) and
// the number of byzantine peers (bits 6 and 7), which is always below the
// honest count. Bits 2 and 3 set to 01 in the tip mode corrupt the filter
// tip, and then there is at most one byzantine peer: with more, a byzantine
// majority of the replies can get an honest peer banned by design. Byte 1 is
// the fault mask. The rest are ops, one per peer per broadcast, except that
// correlated honest peers share one. A seed shorter than two bytes runs the
// default fault classes.
func decodeCFHSeed(seed []byte) cfhConfig {
	var b0 byte
	if len(seed) > 0 {
		b0 = seed[0]
	}
	cfg := cfhConfig{
		mode:       cfhMode(b0 & 1),
		faults:     cfhDefaultFaults,
		honest:     2 + int(b0>>4&3)%3,
		correlated: b0&2 != 0,
	}
	cfg.byzantine = int(b0>>6) % cfg.honest
	cfg.corruptTip = cfg.mode == cfhModeTip && b0>>2&3 == 1
	if cfg.corruptTip && cfg.byzantine > 1 {
		cfg.byzantine = 1
	}
	if len(seed) > 1 {
		cfg.faults = cfhFault(seed[1])
	}
	if len(seed) > 2 {
		cfg.ops = seed[2:]
		if len(cfg.ops) > cfhMaxOps {
			cfg.ops = cfg.ops[:cfhMaxOps]
		}
	}

	return cfg
}

// cfhFilterKind is the filter a peer serves, or claims to, for a block.
type cfhFilterKind uint8

const (
	// cfhFilterHonest is the BIP 158 filter of the block.
	cfhFilterHonest cfhFilterKind = iota

	// cfhFilterMissing leaves out the block's output script, so checking
	// it against the block shows it is wrong.
	cfhFilterMissing

	// cfhFilterSuperset holds the block's output script and one more, so
	// it matches the block and only a majority of peers can reject it.
	cfhFilterSuperset

	// cfhFilterJunk is a filter hash no filter hashes to. A peer that
	// claims it serves the honest filter when asked.
	cfhFilterJunk
)

// cfhFixture is the chain every run serves: real blocks with one coinbase
// each, their BIP 158 filters, filter headers and checkpoints. It only
// depends on the SimNet genesis block, so it is built once per process.
type cfhFixture struct {
	// blocks holds the block at each height, starting at genesis.
	blocks []*wire.MsgBlock

	// heights maps each block hash to its height.
	heights map[chainhash.Hash]uint32

	// filters, filterHashes and filterHeaders hold the honest filter,
	// its hash and the filter header at each height.
	filters       []*gcs.Filter
	filterHashes  []chainhash.Hash
	filterHeaders []chainhash.Hash

	// checkpoints holds the filter header at every CFCheckptInterval.
	checkpoints []*chainhash.Hash

	// mu guards forged, the forged filters built so far.
	mu     sync.Mutex
	forged map[cfhForgedKey]*gcs.Filter
}

// cfhForgedKey names one forged filter.
type cfhForgedKey struct {
	height uint32
	kind   cfhFilterKind
}

var (
	cfhFixtureOnce sync.Once
	cfhFixtureData *cfhFixture
)

// cfhChain returns the process-wide fixture.
func cfhChain() *cfhFixture {
	cfhFixtureOnce.Do(func() {
		cfhFixtureData = buildCFHFixture()
	})

	return cfhFixtureData
}

// cfhScript returns a distinct P2WPKH script for a tag and a height.
func cfhScript(tag byte, height uint32) []byte {
	var seed [5]byte
	seed[0] = tag
	binary.BigEndian.PutUint32(seed[1:], height)
	hash := chainhash.DoubleHashH(seed[:])

	return append([]byte{0x00, 0x14}, hash[:20]...)
}

// cfhCoinbase returns a coinbase for height that pays each script.
func cfhCoinbase(height uint32, scripts ...[]byte) *wire.MsgTx {
	tx := wire.NewMsgTx(1)
	var push [4]byte
	binary.LittleEndian.PutUint32(push[:], height)
	tx.AddTxIn(&wire.TxIn{
		PreviousOutPoint: wire.OutPoint{Index: wire.MaxPrevOutIndex},
		SignatureScript:  append([]byte{0x04}, push[:]...),
		Sequence:         wire.MaxTxInSequenceNum,
	})
	for _, script := range scripts {
		tx.AddTxOut(wire.NewTxOut(50*btcutil.SatoshiPerBitcoin, script))
	}

	return tx
}

// buildCFHFixture builds the chain, the filters and the filter headers.
func buildCFHFixture() *cfhFixture {
	params := &chaincfg.SimNetParams
	fx := &cfhFixture{
		heights: make(map[chainhash.Hash]uint32, cfhChainHeight+1),
		forged:  make(map[cfhForgedKey]*gcs.Filter),
	}

	genesis := params.GenesisBlock
	prev := genesis.Header
	for height := uint32(0); height <= cfhChainHeight; height++ {
		block := genesis
		if height > 0 {
			coinbase := cfhCoinbase(height, cfhScript('h', height))
			block = &wire.MsgBlock{
				Header: wire.BlockHeader{
					Version:    4,
					PrevBlock:  prev.BlockHash(),
					MerkleRoot: coinbase.TxHash(),
					Timestamp: prev.Timestamp.Add(
						10 * time.Minute,
					),
					Bits: prev.Bits,
				},
				Transactions: []*wire.MsgTx{coinbase},
			}
		}
		prev = block.Header

		filter, err := builder.BuildBasicFilter(block, nil)
		if err != nil {
			panic(err)
		}
		filterHash, err := builder.GetFilterHash(filter)
		if err != nil {
			panic(err)
		}
		var prevHeader chainhash.Hash
		if height > 0 {
			prevHeader = fx.filterHeaders[height-1]
		}
		header, err := builder.MakeHeaderForFilter(filter, prevHeader)
		if err != nil {
			panic(err)
		}

		hash := block.BlockHash()
		if _, dup := fx.heights[hash]; dup {
			panic(fmt.Sprintf("cfh fixture hash collision at %d",
				height))
		}
		fx.heights[hash] = height
		fx.blocks = append(fx.blocks, block)
		fx.filters = append(fx.filters, filter)
		fx.filterHashes = append(fx.filterHashes, filterHash)
		fx.filterHeaders = append(fx.filterHeaders, header)

		if height > 0 && height%wire.CFCheckptInterval == 0 {
			checkpoint := header
			fx.checkpoints = append(fx.checkpoints, &checkpoint)
		}
	}

	return fx
}

// blockHeader returns the block header at height for a header store.
func (fx *cfhFixture) blockHeader(height uint32) headerfs.BlockHeader {
	header := fx.blocks[height].Header

	return headerfs.BlockHeader{BlockHeader: &header, Height: height}
}

// filter returns the filter of the given kind for height. A junk claim has no
// filter, so it gets the honest one.
func (fx *cfhFixture) filter(height uint32,
	kind cfhFilterKind) *gcs.Filter {

	if kind == cfhFilterHonest || kind == cfhFilterJunk {
		return fx.filters[height]
	}

	fx.mu.Lock()
	defer fx.mu.Unlock()

	key := cfhForgedKey{height: height, kind: kind}
	if filter, ok := fx.forged[key]; ok {
		return filter
	}

	// Both forged filters keep the block's header, so they are keyed to
	// the block like the honest one.
	block := &wire.MsgBlock{Header: fx.blocks[height].Header}
	switch kind {
	case cfhFilterMissing:
		block.Transactions = []*wire.MsgTx{
			cfhCoinbase(height, cfhScript('m', height)),
		}

	case cfhFilterSuperset:
		block.Transactions = []*wire.MsgTx{
			fx.blocks[height].Transactions[0],
			cfhCoinbase(height, cfhScript('s', height)),
		}
	}
	filter, err := builder.BuildBasicFilter(block, nil)
	if err != nil {
		panic(err)
	}
	fx.forged[key] = filter

	return filter
}

// filterHash returns the filter hash a peer claims for height with a filter
// of the given kind.
func (fx *cfhFixture) filterHash(height uint32,
	kind cfhFilterKind) chainhash.Hash {

	if kind == cfhFilterJunk {
		var seed [5]byte
		seed[0] = 'j'
		binary.BigEndian.PutUint32(seed[1:], height)

		return chainhash.DoubleHashH(seed[:])
	}

	hash, err := builder.GetFilterHash(fx.filter(height, kind))
	if err != nil {
		panic(err)
	}

	return hash
}

// cfheaders returns the honest cfheaders reply for start through stop.
func (fx *cfhFixture) cfheaders(fType wire.FilterType, start,
	stop uint32) *wire.MsgCFHeaders {

	msg := &wire.MsgCFHeaders{
		FilterType:   fType,
		StopHash:     fx.blocks[stop].BlockHash(),
		FilterHashes: make([]*chainhash.Hash, 0, stop-start+1),
	}
	if start > 0 {
		msg.PrevFilterHeader = fx.filterHeaders[start-1]
	}
	hashes := make([]chainhash.Hash, stop-start+1)
	copy(hashes, fx.filterHashes[start:stop+1])
	for i := range hashes {
		msg.FilterHashes = append(msg.FilterHashes, &hashes[i])
	}

	return msg
}

// cfhRun is one run of the swarm.
type cfhRun struct {
	cfg cfhConfig
	fx  *cfhFixture

	blocks  *memBlockHeaderStore
	filters *memFilterHeaderStore
	bm      *blockManager
	world   *cfhWorld

	// start is when the run began, in virtual time.
	start time.Time

	// effects counts the Syncer effects run, and healEffects those run
	// after the ops ran out.
	effects     int
	healEffects int

	// checked is the highest filter header the oracle has verified.
	checked uint32

	// resolved is set once the Syncer settled on checkpoints.
	resolved bool

	// corruptHeight is the filter tip a corruptTip run starts at, and
	// flagged is set once the cfheaders fetch or checkpoint conflict
	// resolution reported the store disagreeing with the peers during
	// heal.
	corruptHeight uint32
	flagged       bool

	// failure is the first invariant that broke, if any.
	failure string
}

// cfhResult is everything a run did, compared across two runs of a seed.
type cfhResult struct {
	Failure string
	Log     []string
	Bans    []string
	Tip     uint32
	Digest  [32]byte
}

// runCFHSwarm runs one seed in its own synctest bubble.
func runCFHSwarm(t *testing.T, seed []byte) cfhResult {
	var result cfhResult
	synctest.Test(t, func(t *testing.T) {
		result = newCFHRun(t, seed).run()
	})

	return result
}

// newCFHRun builds the stores, the world and the block manager for a seed.
func newCFHRun(t *testing.T, seed []byte) *cfhRun {
	cfg := decodeCFHSeed(seed)
	digest := sha256.Sum256(seed)
	rng := rand.New(rand.NewPCG(
		binary.LittleEndian.Uint64(digest[:8]),
		binary.LittleEndian.Uint64(digest[8:16]),
	))

	r := &cfhRun{cfg: cfg, fx: cfhChain(), start: time.Now()}

	// Pick where the stores stand.
	var filterTip, blockTip uint32
	switch cfg.mode {
	case cfhModeTip:
		filterTip = 2*wire.CFCheckptInterval + uint32(rng.IntN(31))
		blockTip = filterTip + 1 + uint32(rng.IntN(8))

	case cfhModeCheckpoint:
		filterTip = wire.CFCheckptInterval + uint32(rng.IntN(41))
		blockTip = 2*wire.CFCheckptInterval + 1 +
			uint32(rng.IntN(300))
	}

	params := &chaincfg.SimNetParams
	r.blocks = newMemBlockHeaderStore(params)
	headers := make([]headerfs.BlockHeader, 0, blockTip)
	for height := uint32(1); height <= blockTip; height++ {
		headers = append(headers, r.fx.blockHeader(height))
	}
	if err := r.blocks.WriteHeaders(headers...); err != nil {
		t.Fatalf("unable to write block headers: %v", err)
	}

	var err error
	r.filters, err = newMemFilterHeaderStore(params)
	if err != nil {
		t.Fatalf("unable to create filter store: %v", err)
	}
	if r.filters.headers[0].FilterHash != r.fx.filterHeaders[0] {
		t.Fatalf("fixture genesis filter header differs from store")
	}
	filterHeaders := make([]headerfs.FilterHeader, 0, filterTip)
	for height := uint32(1); height <= filterTip; height++ {
		filterHeaders = append(filterHeaders, headerfs.FilterHeader{
			HeaderHash: r.fx.blocks[height].BlockHash(),
			FilterHash: r.fx.filterHeaders[height],
			Height:     height,
		})
	}
	if cfg.corruptTip {
		filterHeaders[filterTip-1].FilterHash = chainhash.Hash{}
		r.corruptHeight = filterTip
	}
	if err := r.filters.WriteHeaders(filterHeaders...); err != nil {
		t.Fatalf("unable to write filter headers: %v", err)
	}
	r.checked = filterTip

	r.world = newCFHWorld(cfg, r.fx, rng)
	r.world.corruptHeight = r.corruptHeight

	bm, err := newBlockManager(&blockManagerCfg{
		ChainParams:      *params,
		BlockHeaders:     r.blocks,
		RegFilterHeaders: r.filters,
		QueryDispatcher:  &mockDispatcher{},
		TimeSource:       blockchain.NewMedianTime(),
		BanPeer:          r.world.banPeer,
		DisconnectPeer:   r.world.disconnectPeer,
		GetBlock:         r.world.getBlock,
		Broadcaster: querysyncwm.NewWorkManager(
			&querysyncwm.Config{Peers: r.world.broadcastPeers},
		),
		CFHeaderPeers: r.world.cfHeaderPeers,
	})
	if err != nil {
		t.Fatalf("unable to create block manager: %v", err)
	}
	r.bm = bm

	// The block header side is outside this test: it's synced, so the
	// Syncer goes on to the uncheckpointed headers once the checkpointed
	// ones are done.
	bm.cfSync.headersSynced = func() bool { return true }

	return r
}

// run plays the filter sync loop for the seed and returns what happened.
func (r *cfhRun) run() cfhResult {
	bm := r.bm

	// Written filter headers send connected notifications.
	go func() {
		for {
			select {
			case <-bm.blockNtfnChan:
			case <-bm.quit:
				return
			}
		}
	}()
	bm.startBlockHandler()
	r.world.startScheduler()

	r.loop()

	r.world.stopScheduler()
	if err := bm.Stop(); err != nil && r.failure == "" {
		r.failure = fmt.Sprintf("stop: %v", err)
	}
	r.world.closeAll()

	return r.result()
}

// loop is filterSyncLoop, one effect at a time, with the oracle run after
// each one. It returns once the run reached its goal or failed.
func (r *cfhRun) loop() {
	syncer := filtersync.NewSyncer(filtersync.Config{
		BlockCheckpoints: r.bm.cfg.ChainParams.Checkpoints,
		RetryDelay:       retryTimeout,
	})

	effects := syncer.Handle(filtersync.Start{
		Tips: r.bm.tipFeed.Snapshot(),
	})
	for len(effects) > 0 {
		var next []filtersync.Effect
		for _, effect := range effects {
			event, done := r.step(effect)
			if done || r.failure != "" {
				return
			}
			if event == nil {
				continue
			}

			next = syncer.Handle(event)
			break
		}

		effects = next
	}

	r.fail("syncer", "the Syncer stopped with work left")
}

// step runs one effect through production and checks the oracle. It returns
// done once the run reached its goal.
func (r *cfhRun) step(effect filtersync.Effect) (filtersync.Event, bool) {
	r.effects++
	if r.effects > cfhMaxEffects {
		r.fail("bounded", "%d effects without reaching the goal",
			r.effects)
		return nil, true
	}
	if healing, since := r.world.healing(); healing {
		r.healEffects++
		healed := time.Since(since)
		if r.healEffects > cfhHealEffects || healed > cfhHealTime {
			r.fail("liveness", "no goal after %d effects and %v "+
				"of heal", r.healEffects, healed)
			return nil, true
		}
	}

	switch e := effect.(type) {
	case filtersync.WaitForTips:
		ready := r.bm.cfSync.filterSyncReady(e.Condition)
		if !ready(r.bm.tipFeed.Snapshot()) && !r.idle() {
			return nil, true
		}

	case filtersync.FetchCheckpointed:
		// The checkpointed fetch goes through the query dispatcher,
		// which this harness doesn't drive. If it has batches to
		// fetch, the run ends with the checkpoints the Syncer
		// settled on.
		r.checkCheckpoints("fetch", e.Checkpoints)
		_, height, err := r.filters.ChainTip()
		if err != nil {
			r.fail("store", "%v", err)
			return nil, true
		}
		if height/wire.CFCheckptInterval <
			uint32(len(e.Checkpoints)) {

			r.resolved = true
			r.world.logf("settled on %d checkpoints",
				len(e.Checkpoints))
			r.checkGoal()

			return nil, true
		}
	}

	event := r.bm.cfSync.runFilterSyncEffect(effect)
	r.observe(effect, event)
	r.check()

	// A corrupted tip can't heal, so the run ends once the peers that
	// healed have reported it.
	if r.cfg.corruptTip && r.flagged && r.failure == "" {
		r.checkGoal()
		return nil, true
	}

	return event, false
}

// idle is called when the Syncer would wait for the block tip to move. While
// ops are left and new blocks may arrive, it waits up to 15 seconds,
// extends the chain and returns true. Otherwise the run is at its goal, which
// it checks, and it returns false.
func (r *cfhRun) idle() bool {
	op, ok := r.world.extendOp()
	if ok {
		_, height, err := r.blocks.ChainTip()
		if err != nil {
			r.fail("store", "%v", err)
			return false
		}
		count := 1 + uint32(op%3)
		if height+count > cfhChainHeight {
			count = cfhChainHeight - height
		}
		if count > 0 {
			// Blocks take a while to arrive, and peers come and go
			// in the meantime.
			time.Sleep(time.Duration(op>>2%16) * time.Second)
			r.extend(height, count)
			return r.failure == ""
		}
	}

	r.checkGoal()

	return false
}

// extend commits count new blocks on top of height through the chain store,
// as block header sync would.
func (r *cfhRun) extend(height, count uint32) {
	parent := r.fx.blocks[height].Header
	headers := make([]headerfs.BlockHeader, 0, count)
	for i := uint32(1); i <= count; i++ {
		headers = append(headers, r.fx.blockHeader(height+i))
	}
	result := r.bm.chainStore.Ask(
		context.Background(), chainstore.BlockCommit{
			ExpectedParent: headerfs.BlockStamp{
				Height:    int32(height),
				Hash:      parent.BlockHash(),
				Timestamp: parent.Timestamp,
			},
			Headers: headers,
		},
	)
	err := result.Err()
	if err == nil {
		err = result.UnwrapOr(chainstore.Reply{}).Err
	}
	if err != nil {
		r.fail("extend", "unable to extend the chain: %v", err)
		return
	}
	r.world.logf("block tip %d -> %d", height, height+count)
}

// observe records an effect and what it yielded, and checks the checkpoints a
// conflict resolution settled on.
func (r *cfhRun) observe(effect filtersync.Effect, event filtersync.Event) {
	name := strings.TrimPrefix(fmt.Sprintf("%T", effect), "filtersync.")
	var outcome string
	switch e := event.(type) {
	case filtersync.ConflictResolved:
		outcome = fmt.Sprintf("good=%d err=%v", len(e.Good), e.Err)
		r.checkCheckpoints("resolve", e.Good)

		// A corrupted tip at a checkpoint height is reported here.
		r.flag(e.Err)

	case filtersync.CheckpointsFetched:
		outcome = fmt.Sprintf("peers=%d", len(e.ByPeer))

	case filtersync.UncheckpointedFetched:
		outcome = fmt.Sprintf("err=%v", e.Err)
		r.flag(e.Err)

	case filtersync.CheckpointedFetched:
		outcome = fmt.Sprintf("err=%v", e.Err)

	case filtersync.BlockTipRead:
		outcome = fmt.Sprintf("height=%d err=%v", e.Height, e.Err)
	}
	r.world.endEffect(name, outcome)
}

// flag records a report of the store disagreeing with the peers, if err is one
// and the run is healing. The goal of a corrupted-tip run is a report once the
// peers healed, not one made while faults could still be in play.
func (r *cfhRun) flag(err error) {
	if !errors.Is(err, errStoreDisagreesWithPeers) {
		return
	}
	if healing, _ := r.world.healing(); healing {
		r.flagged = true
	}
}

// fail records the first broken invariant.
func (r *cfhRun) fail(name, format string, args ...any) {
	if r.failure != "" {
		return
	}
	r.failure = name + ": " + fmt.Sprintf(format, args...)
	r.world.logf("FAIL %s", r.failure)
}

// result snapshots the run for the double-run comparison.
func (r *cfhRun) result() cfhResult {
	r.filters.mtx.RLock()
	defer r.filters.mtx.RUnlock()

	h := sha256.New()
	for _, header := range r.filters.headers {
		h.Write(header.FilterHash[:])
		h.Write(header.HeaderHash[:])
	}
	var digest [32]byte
	copy(digest[:], h.Sum(nil))

	r.world.mu.Lock()
	defer r.world.mu.Unlock()

	return cfhResult{
		Failure: r.failure,
		Log:     slices.Clone(r.world.log),
		Bans:    slices.Clone(r.world.banLog),
		Tip:     uint32(len(r.filters.headers) - 1),
		Digest:  digest,
	}
}

// describe returns the seed's configuration and the end of its log, for a
// failure message.
func (res cfhResult) describe(seed []byte) string {
	cfg := decodeCFHSeed(seed)
	tail := res.Log
	if len(tail) > 60 {
		tail = tail[len(tail)-60:]
	}

	return fmt.Sprintf("seed %x: mode=%v corrupt=%v honest=%d "+
		"byzantine=%d faults=%v ops=%d\n%s\n%s", seed, cfg.mode,
		cfg.corruptTip, cfg.honest, cfg.byzantine, cfg.faults,
		len(cfg.ops), res.Failure,
		strings.Join(tail, "\n"))
}
