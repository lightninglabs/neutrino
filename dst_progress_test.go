package neutrino

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// dstProgressBound is how long the durable tip may stay put while a connected
// peer that never misbehaved can serve headers past it. A tip that is not
// current with nothing in flight is asked about again within one
// headerTipProbeInterval, by the connected peer that advertises the most.
// That peer may stall, and production then drops it at its request deadline,
// dstRequestTimeout in the DST, and waits for the next probe. So each peer
// slot may cost one probe interval plus one deadline before a probe reaches
// an honest peer. Every longer wait production takes on purpose is named by
// an excuse.
const dstProgressBound = dstPeerSlots *
	(headerTipProbeInterval + dstRequestTimeout)

// dstProgressExcuse names a state in which the tip may stay put even though a
// connected peer can serve past it.
type dstProgressExcuse string

const (
	// dstExcuseFaulted means every connected peer that can serve past the
	// tip misbehaved or stalled earlier in the run. Nothing obliges
	// production to trust such a peer again.
	dstExcuseFaulted dstProgressExcuse = "faulted"

	// dstExcuseQuorum means the run's anchor policy needs more matching
	// observations than there are connected peers that never misbehaved,
	// so anchor discovery waits for another peer. Only the frontier2
	// mode's policy asks for more than one; production asks for one.
	dstExcuseQuorum dstProgressExcuse = "quorum"

	// dstExcuseStoreDown means the header store refuses every write, so
	// no header can become durable until it recovers.
	dstExcuseStoreDown dstProgressExcuse = "store_down"
)

// dstProgressExcuses counts, across every run in the process, the windows
// that ran past dstProgressBound and passed only because of an excuse. A
// swarm campaign prints it, so a growing excuse is visible.
var dstProgressExcuses = struct {
	sync.Mutex
	counts map[dstProgressExcuse]int

	// worst is the longest unexcused wait of any run, and worstSeed the
	// seed of that run, so a campaign shows how close it came to the
	// bound.
	worst     time.Duration
	worstSeed []byte

	// emptyDwells counts dwells that ended with no peer connected, in
	// which the monitor had nothing to check.
	emptyDwells int
}{counts: make(map[dstProgressExcuse]int)}

// dstProgressRunDone records the worst wait of a run whose dwell finished,
// and whether the dwell ended with no peer connected.
func dstProgressRunDone(d *dstRun, seed []byte) {
	dstProgressExcuses.Lock()
	defer dstProgressExcuses.Unlock()

	if d.current == [dstPeerSlots]*ServerPeer{} {
		dstProgressExcuses.emptyDwells++
	}

	if d.inv.prog.worst > dstProgressExcuses.worst {
		dstProgressExcuses.worst = d.inv.prog.worst
		dstProgressExcuses.worstSeed = seed
	}
}

// dstProgressExcuseReport renders the excuse counts.
func dstProgressExcuseReport() string {
	dstProgressExcuses.Lock()
	defer dstProgressExcuses.Unlock()

	names := make([]string, 0, len(dstProgressExcuses.counts))
	for excuse, count := range dstProgressExcuses.counts {
		names = append(names, fmt.Sprintf("%s=%d", excuse, count))
	}
	sort.Strings(names)

	return fmt.Sprintf("excused=[%s] empty_dwells=%d worst=%v "+
		"bound=%v seed=%x", strings.Join(names, " "),
		dstProgressExcuses.emptyDwells, dstProgressExcuses.worst,
		dstProgressBound, dstProgressExcuses.worstSeed)
}

// dstProgress is the bounded-progress liveness monitor. It is checked after
// every event while faults are active, which is where a stall hides: the heal
// phase replaces the peers a stall needs, and a peer that is still catching up
// stops being behind once it reaches the target.
//
// A window opens when some connected peer can serve headers past the durable
// tip, and closes when the tip moves or no connected peer can. The tip must
// move within dstProgressBound of the window opening, or of the last moment an
// excuse applied.
type dstProgress struct {
	// on is set while the run checks progress. The heal phase turns it
	// off: it sleeps for minutes without handling messages, so production
	// could not have moved the tip in that time.
	on bool

	// tip is the durable tip the current window started from.
	tip uint32

	// since is when the current window opened, or zero with none open.
	since time.Time

	// excusedAt is the latest moment an excuse applied in the window.
	excusedAt time.Time

	// excuse is the most recent excuse that applied in the window.
	excuse dstProgressExcuse

	// counted is set once the window's excuse was counted.
	counted bool

	// worst is the longest unexcused wait the run has seen.
	worst time.Duration
}

// close ends the current window.
func (p *dstProgress) close(tip uint32) {
	*p = dstProgress{on: p.on, tip: tip, worst: p.worst}
}

// progress checks the bounded-progress invariant.
func (v *dstInvariants) progress(event string) {
	d := v.d
	p := &v.prog
	if !p.on {
		p.close(v.lastTip)
		return
	}
	if v.lastTip != p.tip {
		// The wait that just ended counts too, or a stall that ends
		// between two checks would never be measured.
		v.progressWait(event, time.Now())
		p.close(v.lastTip)
	}

	// All simulated peers serve the same chain, so every connected peer
	// can serve past the tip or none can. A peer below the minimum chain
	// work answers every request with nothing.
	var serving []*ServerPeer
	if d.transport.best > v.lastTip && !d.belowMinWork() {
		for _, peer := range d.current {
			if peer != nil {
				serving = append(serving, peer)
			}
		}
	}
	if len(serving) == 0 {
		v.progressWait(event, time.Now())
		p.close(v.lastTip)
		return
	}

	now := time.Now()
	if p.since.IsZero() {
		p.since = now
	}
	if excuse := v.progressExcuse(serving); excuse != "" {
		p.excuse = excuse
		p.excusedAt = now
	}

	v.progressWait(event, now)
	if now.Sub(p.since) > dstProgressBound && !p.counted {
		p.counted = true
		dstProgressExcuses.Lock()
		dstProgressExcuses.counts[p.excuse]++
		dstProgressExcuses.Unlock()
	}
}

// progressExcuse returns the excuse that applies now to the peers serving past
// the tip, if any.
func (v *dstInvariants) progressExcuse(
	serving []*ServerPeer) dstProgressExcuse {

	d := v.d
	if d.store.mode == dstStoreDown {
		return dstExcuseStoreDown
	}

	honest := 0
	for _, peer := range serving {
		if d.faulted[peer.Addr()] == "" {
			honest++
		}
	}

	switch {
	case honest == 0:
		return dstExcuseFaulted

	case honest < d.headerConfig().AnchorConfirmationsRequired:
		return dstExcuseQuorum
	}

	return ""
}

// progressWait fails the run when the current window has waited past the
// bound since it opened or since an excuse last applied.
func (v *dstInvariants) progressWait(event string, now time.Time) {
	p := &v.prog
	if p.since.IsZero() {
		return
	}

	start := p.since
	if p.excusedAt.After(start) {
		start = p.excusedAt
	}
	stuck := now.Sub(start)
	if stuck > p.worst {
		p.worst = stuck
	}
	if stuck > dstProgressBound {
		v.fail(event, "durable tip stuck at %d for %v while a peer "+
			"that never misbehaved can serve to %d (last excuse "+
			"%q)", p.tip, stuck, v.d.transport.best, p.excuse)
	}
}
