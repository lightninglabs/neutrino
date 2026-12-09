package neutrino

// This file holds the simulated world of the filter peer swarm: the peers, the
// connections the work manager broadcasts to, and the scheduler that delivers
// their replies and disconnects them in virtual time. Every random choice is
// drawn on the filter sync goroutine, when production asks who the peers are,
// so the order in which the work manager's goroutines run can't change it.

import (
	"container/heap"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/btcsuite/btcd/btcutil/v2"
	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/banman"
	querysyncwm "github.com/lightninglabs/neutrino/querysync/workmanager"
)

const (
	// cfhHonestFaults is how many times the honest peers of a run may
	// disconnect on their own.
	cfhHonestFaults = 4

	// cfhLagBudget is how many times the honest peers of a run may lack
	// a block, when the lag class is on.
	cfhLagBudget = 4

	// cfhHonestDownSteps is how many ConnectionRetryIntervals an honest
	// peer that disconnected may stay away: up to 20s, as production
	// redials a permanent peer every ConnectionRetryInterval. The quorum
	// assumes an honest peer is back and answering before
	// cfHeaderQuorumHold passes.
	cfhHonestDownSteps = 4
)

// cfhActionKind is what a peer does in one broadcast.
type cfhActionKind uint8

const (
	// cfhAnswer answers every request honestly, or as a byzantine peer
	// claimed before.
	cfhAnswer cfhActionKind = iota

	// cfhForgeReply answers with forged data. Only byzantine peers do.
	cfhForgeReply

	// cfhStaySilent stays connected and never answers.
	cfhStaySilent

	// cfhLeave disconnects without answering and comes back later.
	cfhLeave

	// cfhRejoin disconnects without answering and reconnects at once on
	// a new connection.
	cfhRejoin

	// cfhJoinLate is a peer that is down connecting after we noted who
	// to ask, and answering.
	cfhJoinLate

	// cfhStayDown is a peer that is down staying down.
	cfhStayDown

	// cfhSkipFollowUp misses the follow-up query that comes after a
	// round it answered: the cfheaders query of checkpoint conflict
	// resolution, or the filter query of header mismatch resolution. Only
	// honest peers do, for data they already served.
	cfhSkipFollowUp

	// cfhServeLeave answers, then disconnects a few seconds after the
	// broadcast started, usually after the round ended, and comes back
	// later.
	cfhServeLeave
)

var cfhActionNames = []string{
	"answer", "forge", "silent", "leave", "rejoin", "late", "down",
	"skipfollowup", "serveleave",
}

// cfhAction is what a peer does in one broadcast, and when.
type cfhAction struct {
	kind cfhActionKind

	// delay is how long after a request the reply comes, or how long
	// after the broadcast starts the peer disconnects.
	delay time.Duration

	// down is how long a peer that leaves stays away.
	down time.Duration

	// variant picks how a byzantine peer forges.
	variant uint8
}

// String describes the action.
func (a cfhAction) String() string {
	name := cfhActionNames[a.kind]
	switch a.kind {
	case cfhForgeReply:
		return fmt.Sprintf("%s/%d@%v", name, a.variant, a.delay)

	case cfhLeave:
		return fmt.Sprintf("%s@%v+%v", name, a.delay, a.down)

	case cfhServeLeave:
		return fmt.Sprintf("%s@%v/%d+%v", name, a.delay, a.variant,
			a.down)

	case cfhStaySilent, cfhStayDown, cfhSkipFollowUp:
		return name
	}

	return fmt.Sprintf("%s@%v", name, a.delay)
}

// cfhPeer is one peer address. It can be up on a connection, down, or
// banned for good.
type cfhPeer struct {
	slot   int
	addr   string
	honest bool

	// conn is the current connection, nil while down.
	conn *cfhConn

	// banned is set once production bans the peer.
	banned bool

	// returns counts the scheduled returns, so a stale one is ignored.
	returns int

	// action is what the peer does in the current broadcast.
	action cfhAction

	// claims holds the forged filter a byzantine peer claimed for a
	// height. A height that isn't here was claimed honestly.
	claims map[uint32]cfhFilterKind

	// sent counts the requests queued to the peer, which spreads its
	// replies apart in time.
	sent int
}

// cfhConn is one connection of a peer. It's the querysyncwm.Peer the work
// manager broadcasts to.
type cfhConn struct {
	world *cfhWorld
	peer  *cfhPeer
	id    int32

	// quit is closed when the connection goes down.
	quit   chan struct{}
	closed bool

	// subs are the subscriptions to the messages the peer sends, in the
	// order they were made.
	subs []*cfhSub
}

// cfhSub is one subscription to a connection's messages.
type cfhSub struct {
	ch   chan wire.Message
	quit chan struct{}
	once sync.Once
}

var _ querysyncwm.Peer = (*cfhConn)(nil)

// QueueMessageWithEncoding schedules the peer's reply to a request, if its
// action for the current broadcast has one.
func (c *cfhConn) QueueMessageWithEncoding(msg wire.Message,
	_ chan<- struct{}, _ wire.MessageEncoding) {

	w := c.world
	w.mu.Lock()
	defer w.mu.Unlock()

	p := c.peer
	if c.closed || p.conn != c {
		return
	}
	p.sent++

	switch p.action.kind {
	case cfhStaySilent, cfhLeave, cfhRejoin, cfhStayDown, cfhSkipFollowUp:
		return
	}

	reply := w.reply(p, msg)
	if reply == nil {
		return
	}

	// Each peer's replies land at their own sub-millisecond offset, so
	// no two events in the world happen at the same instant and the
	// order the bubble runs them in is fixed.
	at := time.Now().Add(p.action.delay + w.offset(p))
	w.scheduleLocked(at, func() { c.deliver(reply) })
}

// SubscribeRecvMsg subscribes to the messages the peer sends.
func (c *cfhConn) SubscribeRecvMsg() (<-chan wire.Message, func()) {
	sub := &cfhSub{
		ch:   make(chan wire.Message),
		quit: make(chan struct{}),
	}

	w := c.world
	w.mu.Lock()
	c.subs = append(c.subs, sub)
	w.mu.Unlock()

	return sub.ch, func() {
		w.mu.Lock()
		c.subs = slices.DeleteFunc(c.subs, func(s *cfhSub) bool {
			return s == sub
		})
		w.mu.Unlock()
		sub.once.Do(func() { close(sub.quit) })
	}
}

// Addr returns the peer's address.
func (c *cfhConn) Addr() string { return c.peer.addr }

// LastPingMicros reports no RTT sample.
func (c *cfhConn) LastPingMicros() int64 { return 0 }

// OnDisconnect is closed when the connection goes down.
func (c *cfhConn) OnDisconnect() <-chan struct{} { return c.quit }

// deliver hands a message to each subscriber in turn, as a peer's read loop
// does, waiting for each to take it. It runs on the scheduler goroutine.
func (c *cfhConn) deliver(msg wire.Message) {
	w := c.world
	w.mu.Lock()
	if c.closed {
		w.mu.Unlock()
		return
	}
	subs := slices.Clone(c.subs)
	w.mu.Unlock()

	for _, sub := range subs {
		select {
		case sub.ch <- msg:
		case <-sub.quit:
		case <-c.quit:
			return
		}
	}
}

// cfhEvent is something the world does at a point in virtual time.
type cfhEvent struct {
	at  time.Time
	seq uint64
	fn  func()
}

// cfhEvents is a heap of events, earliest first.
type cfhEvents []*cfhEvent

func (e cfhEvents) Len() int { return len(e) }
func (e cfhEvents) Less(i, j int) bool {
	if !e[i].at.Equal(e[j].at) {
		return e[i].at.Before(e[j].at)
	}
	return e[i].seq < e[j].seq
}
func (e cfhEvents) Swap(i, j int) { e[i], e[j] = e[j], e[i] }
func (e *cfhEvents) Push(x any)   { *e = append(*e, x.(*cfhEvent)) }
func (e *cfhEvents) Pop() any {
	old := *e
	last := old[len(old)-1]
	*e = old[:len(old)-1]
	return last
}

// cfhWorld is everything outside filter sync: the peers and what they do.
type cfhWorld struct {
	cfg cfhConfig
	fx  *cfhFixture

	// rng draws every choice the ops leave open. It's only used on the
	// filter sync goroutine.
	rng *rand.Rand

	mu sync.Mutex

	peers []*cfhPeer
	ids   int32

	// ops is the index of the next op. Once it reaches the end, the run
	// heals, and healStart is when.
	ops       int
	healStart time.Time

	// honestFaults and lag are the honest budgets left.
	honestFaults int
	lag          int

	// planned is set when CFHeaderPeers drew the plan for the next
	// broadcast, and cfhAfter when the next CFHeaderPeers call is the
	// one after a broadcast.
	planned  bool
	cfhAfter bool

	// plans counts the broadcasts.
	plans int

	// corruptHeight is the corrupted filter tip of a corruptTip run. A
	// byzantine peer that forges the previous filter header of cfheaders
	// starting right above it serves the corrupted one, agreeing with
	// our store against the honest peers.
	corruptHeight uint32

	// events, seq, wake and stop drive the scheduler.
	events cfhEvents
	seq    uint64
	wake   chan struct{}
	stop   chan struct{}
	done   chan struct{}
	start  time.Time

	// log records everything that happened, and banLog every ban.
	// effectLog and effectDrops buffer the bans and disconnects of the
	// current effect, which production may make in map order, so they
	// can be applied in slot order when the effect ends.
	log         []string
	banLog      []string
	effectLog   []string
	effectDrops []cfhDrop
}

// cfhDrop is a connection that production cut during an effect. Its log
// line and redial wait for the end of the effect.
type cfhDrop struct {
	p    *cfhPeer
	id   int32
	down time.Duration
	why  string
}

// newCFHWorld creates the peers of a run, all connected. The honest and
// byzantine peers are shuffled over the slots.
func newCFHWorld(cfg cfhConfig, fx *cfhFixture, rng *rand.Rand) *cfhWorld {
	w := &cfhWorld{
		cfg:          cfg,
		fx:           fx,
		rng:          rng,
		honestFaults: cfhHonestFaults,
		lag:          cfhLagBudget,
		wake:         make(chan struct{}, 1),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
		start:        time.Now(),
	}
	if len(cfg.ops) == 0 {
		w.healStart = time.Now()
	}

	n := cfg.honest + cfg.byzantine
	roles := make([]bool, n)
	for i := 0; i < cfg.honest; i++ {
		roles[i] = true
	}
	rng.Shuffle(n, func(i, j int) {
		roles[i], roles[j] = roles[j], roles[i]
	})
	for slot, honest := range roles {
		p := &cfhPeer{
			slot:   slot,
			addr:   fmt.Sprintf("10.0.0.%d:8333", slot+1),
			honest: honest,
			claims: make(map[uint32]cfhFilterKind),
		}
		w.peers = append(w.peers, p)
		w.connectLocked(p)
	}
	w.logLocked("peers %s", w.rolesLocked())

	return w
}

// rolesLocked lists the role of each slot.
func (w *cfhWorld) rolesLocked() string {
	var roles []string
	for _, p := range w.peers {
		role := "byz"
		if p.honest {
			role = "honest"
		}
		roles = append(roles, fmt.Sprintf("%d:%s", p.slot, role))
	}

	return strings.Join(roles, " ")
}

// logf appends to the run's log, stamped with the virtual time.
func (w *cfhWorld) logf(format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.logLocked(format, args...)
}

// logLocked is logf with the lock held.
func (w *cfhWorld) logLocked(format string, args ...any) {
	w.log = append(w.log, fmt.Sprintf("%12v ", time.Since(w.start))+
		fmt.Sprintf(format, args...))
}

// healing reports whether the ops ran out, and since when.
func (w *cfhWorld) healing() (bool, time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()

	return !w.healStart.IsZero(), w.healStart
}

// enabled reports whether a fault class is on.
func (w *cfhWorld) enabled(fault cfhFault) bool {
	return w.cfg.faults&fault != 0
}

// offset is a peer's sub-millisecond offset for its next event.
func (w *cfhWorld) offset(p *cfhPeer) time.Duration {
	return time.Duration((p.slot+1)*1000+p.sent*37%997) * time.Nanosecond
}

// nextOpLocked returns the next op, and whether it came from the seed. After
// the ops run out, it starts the heal.
func (w *cfhWorld) nextOpLocked() (byte, bool) {
	if w.ops < len(w.cfg.ops) {
		op := w.cfg.ops[w.ops]
		w.ops++
		if w.ops == len(w.cfg.ops) {
			w.healStart = time.Now()
			w.logLocked("heal")
		}

		return op, true
	}

	return byte(w.rng.Uint32()), false
}

// extendOp returns an op for new blocks to arrive while the run is idle at
// the tip, if ops are left and the class is on.
func (w *cfhWorld) extendOp() (byte, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if !w.enabled(cfhExtend) || !w.healStart.IsZero() {
		return 0, false
	}

	return w.nextOpLocked()
}

// decideLocked turns an op into what peer p does in the next broadcast, which
// is the uncheckpointed cfheaders one if cfheaders is set. The low three bits
// pick the action and the rest its timing and variant. An op whose fault class
// is off, or whose honest budget ran out, answers.
func (w *cfhWorld) decideLocked(p *cfhPeer, op byte, fromSeed,
	cfheaders bool) cfhAction {

	arg := op >> 3
	answer := cfhAction{
		kind:  cfhAnswer,
		delay: time.Duration(1+int(arg)*53) * time.Millisecond,
	}

	// After the ops, honest peers answer and byzantine peers keep doing
	// whatever their classes allow.
	if !fromSeed && p.honest {
		op &^= 7
	}

	if p.conn == nil {
		if op&7 == 6 && w.enabled(cfhLate) {
			return cfhAction{
				kind:    cfhJoinLate,
				delay:   answer.delay,
				variant: arg,
			}
		}

		return cfhAction{kind: cfhStayDown}
	}

	switch op & 7 {
	case 1:
		// A peer that serves a round and then disconnects, which is
		// the churn a node sees most.
		if w.enabled(cfhDisconnect) && w.spendLocked(p) {
			return cfhAction{
				kind:    cfhServeLeave,
				delay:   answer.delay,
				down:    w.downLocked(p, arg),
				variant: arg,
			}
		}

	case 2:
		if !p.honest && w.enabled(cfhForge) {
			return cfhAction{
				kind:    cfhForgeReply,
				delay:   answer.delay,
				variant: arg,
			}
		}

	case 3:
		if !p.honest && w.enabled(cfhSilent) {
			return cfhAction{kind: cfhStaySilent}
		}

		// An honest peer can fail to answer a follow-up query about
		// data it already served, the cfheaders after its checkpoints
		// or the filter after its cfheaders. It has the data, so this
		// isn't lag, and production drops it for not answering.
		if p.honest && !cfheaders && w.enabled(cfhSilent) &&
			w.spendLocked(p) {

			return cfhAction{kind: cfhSkipFollowUp}
		}
		if p.honest && w.enabled(cfhLag) && w.lag > 0 {
			w.lag--
			return cfhAction{kind: cfhStaySilent}
		}

	case 4:
		if w.enabled(cfhDisconnect) && w.spendLocked(p) {
			return cfhAction{
				kind: cfhLeave,
				delay: time.Duration(1+int(arg%8)*700) *
					time.Millisecond,
				down: w.downLocked(p, arg),
			}
		}

	case 5:
		if w.enabled(cfhReconnect) && w.spendLocked(p) {
			return cfhAction{
				kind: cfhRejoin,
				delay: time.Duration(1+int(arg)*150) *
					time.Millisecond,
			}
		}

	case 7:
		if w.enabled(cfhSlow) {
			answer.delay = time.Duration(2100+int(arg)*120) *
				time.Millisecond
		}
	}

	return answer
}

// downLocked returns how long peer p stays away after it disconnects on its
// own: an honest peer is back within cfhHonestDownSteps redials.
func (w *cfhWorld) downLocked(p *cfhPeer, arg byte) time.Duration {
	if !p.honest {
		return time.Duration(2+3*int(arg)) * time.Second
	}

	return time.Duration(1+int(arg)%cfhHonestDownSteps) *
		ConnectionRetryInterval
}

// spendLocked takes one honest fault from the budget, and reports whether
// there was one. Byzantine peers have no budget.
func (w *cfhWorld) spendLocked(p *cfhPeer) bool {
	if !p.honest {
		return true
	}
	if w.honestFaults == 0 {
		return false
	}
	w.honestFaults--

	return true
}

// planLocked draws what every peer does in the next broadcast and schedules
// the disconnects. It returns the peers that connect late.
func (w *cfhWorld) planLocked(kind string) []*cfhPeer {
	w.plans++
	now := time.Now()

	var (
		late           []*cfhPeer
		actions        []string
		shared         bool
		sharedOp       byte
		sharedFromSeed bool
	)
	for _, p := range w.peers {
		if p.banned {
			continue
		}

		// Correlated honest peers all act on the op the first of them
		// draws in this round.
		op, fromSeed := sharedOp, sharedFromSeed
		if !p.honest || !w.cfg.correlated || !shared {
			op, fromSeed = w.nextOpLocked()
		}
		if p.honest && w.cfg.correlated && !shared {
			shared, sharedOp, sharedFromSeed = true, op, fromSeed
		}
		p.action = w.decideLocked(
			p, op, fromSeed, kind == "quorum",
		)
		actions = append(actions, fmt.Sprintf("%d:%v", p.slot,
			p.action))

		switch p.action.kind {
		case cfhLeave, cfhRejoin, cfhServeLeave:
			conn, down := p.conn, p.action.down
			at := now.Add(p.action.delay + w.offset(p) + 500)
			if p.action.kind == cfhServeLeave {
				extra := 1 + p.action.variant%4
				at = at.Add(time.Duration(extra) * time.Second)
			}
			w.scheduleLocked(at, func() {
				w.mu.Lock()
				defer w.mu.Unlock()
				if p.conn == conn {
					w.dropLocked(p, down, "leave")
				}
			})

		case cfhJoinLate:
			late = append(late, p)
		}
	}
	w.logLocked("plan %d %s %s", w.plans, kind, strings.Join(actions, " "))

	return late
}

// broadcastPeers returns the connections a broadcast goes to. It's the work
// manager's peer source. If CFHeaderPeers didn't draw the plan for this
// broadcast, it draws it now.
func (w *cfhWorld) broadcastPeers() []querysyncwm.Peer {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.planned {
		w.planned = false
	} else {
		for _, p := range w.planLocked("broadcast") {
			w.connectLocked(p)
		}
	}

	var out []querysyncwm.Peer
	for _, p := range w.peers {
		if p.conn != nil {
			out = append(out, p.conn)
		}
	}

	return out
}

// cfHeaderPeers is CFHeaderPeers. It is called before and after each
// uncheckpointed cfheaders broadcast. Before, it draws the plan for the
// broadcast, and the peers that connect late do so once the connections we
// ask have been noted.
func (w *cfhWorld) cfHeaderPeers() []cfHeaderPeer {
	w.mu.Lock()
	defer w.mu.Unlock()

	var late []*cfhPeer
	before := !w.cfhAfter
	if before {
		late = w.planLocked("quorum")
		w.planned = true
	}
	w.cfhAfter = before

	var out []cfHeaderPeer
	var ids []string
	for _, p := range w.peers {
		if p.conn != nil {
			out = append(out, cfHeaderPeer{
				addr: p.addr, id: p.conn.id,
			})
			ids = append(ids, fmt.Sprintf("%d#%d", p.slot,
				p.conn.id))
		}
	}
	stage := "after"
	if before {
		stage = "before"
	}
	w.logLocked("cfheader peers %s [%s]", stage, strings.Join(ids, " "))
	for _, p := range late {
		w.connectLocked(p)
	}

	return out
}

// connectLocked gives peer p a new connection.
func (w *cfhWorld) connectLocked(p *cfhPeer) {
	if p.banned || p.conn != nil {
		return
	}
	w.ids++
	p.conn = &cfhConn{
		world: w,
		peer:  p,
		id:    w.ids,
		quit:  make(chan struct{}),
	}
	w.logLocked("connect %d#%d", p.slot, p.conn.id)
}

// dropLocked takes peer p's connection down. A peer that isn't banned comes
// back after down, or at once if down is zero.
func (w *cfhWorld) dropLocked(p *cfhPeer, down time.Duration, why string) {
	c := w.cutLocked(p)
	if c == nil {
		return
	}
	w.afterDropLocked(p, c.id, down, why)
}

// cutLocked closes peer p's connection and returns it, or nil if p is not
// connected.
func (w *cfhWorld) cutLocked(p *cfhPeer) *cfhConn {
	c := p.conn
	if c == nil {
		return nil
	}
	p.conn = nil
	c.closed = true
	close(c.quit)

	return c
}

// afterDropLocked logs the drop of connection id and schedules the redial.
func (w *cfhWorld) afterDropLocked(p *cfhPeer, id int32,
	down time.Duration, why string) {

	w.logLocked("drop %d#%d %s", p.slot, id, why)

	switch {
	case p.banned:

	case down == 0:
		w.connectLocked(p)

	default:
		// The drop is often what ends a round, so production starts
		// its timers at this instant too. The redial gets the peer's
		// own offset, so it never lands on one of those timers.
		p.returns++
		ret := p.returns
		at := time.Now().Add(down + w.offset(p) + 250)
		w.scheduleLocked(at, func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			if p.returns == ret {
				w.connectLocked(p)
			}
		})
	}
}

// peerByAddr returns the peer with addr.
func (w *cfhWorld) peerByAddr(addr string) *cfhPeer {
	for _, p := range w.peers {
		if p.addr == addr {
			return p
		}
	}

	return nil
}

// banPeer is BanPeer. A banned peer never comes back.
func (w *cfhWorld) banPeer(addr string, reason banman.Reason) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	p := w.peerByAddr(addr)
	if p == nil {
		return fmt.Errorf("unknown peer %v", addr)
	}
	role := "byz"
	if p.honest {
		role = "honest"
	}
	entry := fmt.Sprintf("ban %d(%s) %v", p.slot, role, reason)
	w.effectLog = append(w.effectLog, entry)
	p.banned = true
	w.effectDropLocked(p, 0, "ban")

	return nil
}

// disconnectPeer is DisconnectPeer. The peer is redialed after
// ConnectionRetryInterval, as the connection manager does.
func (w *cfhWorld) disconnectPeer(addr string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	p := w.peerByAddr(addr)
	if p == nil {
		return fmt.Errorf("unknown peer %v", addr)
	}
	w.effectLog = append(w.effectLog, fmt.Sprintf("disconnect %d",
		p.slot))
	w.effectDropLocked(p, ConnectionRetryInterval, "disconnect")

	return nil
}

// getBlock is GetBlock. Blocks come from the honest chain.
func (w *cfhWorld) getBlock(hash chainhash.Hash,
	_ ...QueryOption) (*btcutil.Block, error) {

	height, ok := w.fx.heights[hash]
	if !ok {
		return nil, fmt.Errorf("unknown block %v", hash)
	}

	return btcutil.NewBlock(w.fx.blocks[height]), nil
}

// endEffect logs an effect with the bans and disconnects it made, sorted.
func (w *cfhWorld) endEffect(name, outcome string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	slices.SortStableFunc(w.effectDrops, func(a, b cfhDrop) int {
		return a.p.slot - b.p.slot
	})
	for _, d := range w.effectDrops {
		w.afterDropLocked(d.p, d.id, d.down, d.why)
	}
	w.effectDrops = nil

	slices.Sort(w.effectLog)
	for _, entry := range w.effectLog {
		if strings.HasPrefix(entry, "ban ") {
			w.banLog = append(w.banLog, entry)
		}
	}
	w.logLocked("effect %s %s %s", name, outcome,
		strings.Join(w.effectLog, ", "))
	w.effectLog = nil
}

// effectDropLocked cuts peer p's connection at once, and leaves its log
// line and redial to the end of the effect.
func (w *cfhWorld) effectDropLocked(p *cfhPeer, down time.Duration,
	why string) {

	c := w.cutLocked(p)
	if c == nil {
		return
	}
	w.effectDrops = append(w.effectDrops, cfhDrop{
		p: p, id: c.id, down: down, why: why,
	})
}

// scheduleLocked queues fn to run on the scheduler at the given time.
func (w *cfhWorld) scheduleLocked(at time.Time, fn func()) {
	w.seq++
	heap.Push(&w.events, &cfhEvent{at: at, seq: w.seq, fn: fn})
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// startScheduler starts the goroutine that runs the world's events in time
// order.
func (w *cfhWorld) startScheduler() {
	go func() {
		defer close(w.done)

		for {
			w.mu.Lock()
			var next *cfhEvent
			if len(w.events) > 0 {
				next = w.events[0]
			}
			w.mu.Unlock()

			var timer <-chan time.Time
			if next != nil {
				wait := time.Until(next.at)
				if wait <= 0 {
					w.mu.Lock()
					heap.Pop(&w.events)
					w.mu.Unlock()
					next.fn()

					continue
				}
				timer = time.After(wait)
			}

			select {
			case <-timer:
			case <-w.wake:
			case <-w.stop:
				return
			}
		}
	}()
}

// stopScheduler stops the scheduler and waits for it.
func (w *cfhWorld) stopScheduler() {
	close(w.stop)
	<-w.done
}

// closeAll takes every connection down, so nothing in the bubble waits on
// one.
func (w *cfhWorld) closeAll() {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, p := range w.peers {
		if c := p.conn; c != nil {
			p.conn = nil
			c.closed = true
			close(c.quit)
		}
	}
}

// reply returns what peer p sends back for a request, given its action.
func (w *cfhWorld) reply(p *cfhPeer, msg wire.Message) wire.Message {
	// A byzantine peer that connects late forges too, if it may.
	forge := !p.honest && (p.action.kind == cfhForgeReply ||
		p.action.kind == cfhJoinLate && w.enabled(cfhForge))
	variant := p.action.variant

	switch m := msg.(type) {
	case *wire.MsgGetCFHeaders:
		stop, ok := w.fx.heights[m.StopHash]
		if !ok || m.StartHeight > stop {
			return nil
		}
		reply := w.fx.cfheaders(m.FilterType, m.StartHeight, stop)
		for h := m.StartHeight; h <= stop; h++ {
			delete(p.claims, h)
		}
		if forge {
			w.forgeHeaders(p, reply, m.StartHeight, variant)
		}

		return reply

	case *wire.MsgGetCFilters:
		height, ok := w.fx.heights[m.StopHash]
		if !ok {
			return nil
		}
		kind := p.claims[height]
		if forge {
			// Serve a filter that doesn't match the claim.
			if kind == cfhFilterHonest {
				kind = cfhFilterMissing
			} else {
				kind = cfhFilterHonest
			}
		}
		data, err := w.fx.filter(height, kind).NBytes()
		if err != nil {
			return nil
		}

		return &wire.MsgCFilter{
			FilterType: m.FilterType,
			BlockHash:  m.StopHash,
			Data:       data,
		}

	case *wire.MsgGetCFCheckpt:
		stop, ok := w.fx.heights[m.StopHash]
		if !ok {
			return nil
		}
		n := int(stop / wire.CFCheckptInterval)
		checkpoints := slices.Clone(w.fx.checkpoints[:n])
		if forge && n > 0 {
			if variant%4 == 3 {
				// A list of the wrong length.
				checkpoints = append(checkpoints,
					w.fx.checkpoints[0])
			} else {
				i := int(variant>>2) % n
				forged := w.forgedHash('c', p, uint32(i))
				checkpoints[i] = &forged
			}
		}

		return &wire.MsgCFCheckpt{
			FilterType:    m.FilterType,
			StopHash:      m.StopHash,
			FilterHeaders: checkpoints,
		}
	}

	return nil
}

// forgeHeaders forges a cfheaders reply: either its previous filter header,
// or the filter hash at one height, recording what filter peer p then
// claims there.
func (w *cfhWorld) forgeHeaders(p *cfhPeer, reply *wire.MsgCFHeaders,
	start uint32, variant uint8) {

	n := len(reply.FilterHashes)
	if variant%4 == 3 {
		reply.PrevFilterHeader = w.forgedHash('p', p, start)
		if w.cfg.corruptTip && start == w.corruptHeight+1 {
			reply.PrevFilterHeader = chainhash.Hash{}
		}

		return
	}

	kind := cfhFilterKind(1 + variant%4)
	var i int
	switch variant >> 2 % 3 {
	case 0:
		i = n - 1

	case 1:
		i = 0

	default:
		i = int(variant>>4) * 131 % n
	}
	height := start + uint32(i)
	hash := w.fx.filterHash(height, kind)
	reply.FilterHashes[i] = &hash
	p.claims[height] = kind
}

// forgedHash returns a hash peer p forges for a tag and a height.
func (w *cfhWorld) forgedHash(tag byte, p *cfhPeer,
	height uint32) chainhash.Hash {

	return chainhash.DoubleHashH([]byte(fmt.Sprintf("%c/%d/%d", tag,
		p.slot, height)))
}
