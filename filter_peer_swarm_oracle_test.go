package neutrino

// This file holds the oracle of the filter peer swarm: the safety invariants
// checked after every Syncer effect, and the goal each mode must reach once
// the ops run out. Each invariant is its own method so a failure names what
// broke.

import (
	"fmt"

	"github.com/btcsuite/btcd/chainhash/v2"
)

// check runs every safety invariant.
func (r *cfhRun) check() {
	r.filterOnHonestChain()
	r.honestNeverBanned()
	r.publishedMatchesDurable()
	r.corruptTipHeld()
}

// corruptTipHeld checks that nothing is written on top of a corrupted filter
// tip, and that it isn't replaced. Every header written there would chain from
// a filter header no honest peer serves, so only peers that agree with the
// corrupted one could have supplied it.
func (r *cfhRun) corruptTipHeld() {
	if !r.cfg.corruptTip {
		return
	}

	r.filters.mtx.RLock()
	defer r.filters.mtx.RUnlock()

	tip := uint32(len(r.filters.headers) - 1)
	if tip != r.corruptHeight {
		r.fail("corruptTipHeld", "filter tip moved from the "+
			"corrupted %d to %d", r.corruptHeight, tip)
		return
	}
	if r.filters.headers[tip].FilterHash != (chainhash.Hash{}) {
		r.fail("corruptTipHeld", "corrupted filter tip at %d "+
			"replaced", tip)
	}
}

// filterOnHonestChain checks that every filter header in the store is the
// honest one at its height and is bound to the honest block. Nothing checks an
// uncheckpointed filter header after it's written, so a forged one that gets
// here stays.
func (r *cfhRun) filterOnHonestChain() {
	r.filters.mtx.RLock()
	defer r.filters.mtx.RUnlock()

	tip := uint32(len(r.filters.headers) - 1)
	if tip < r.checked {
		r.fail("filterOnHonestChain", "filter tip went back from %d "+
			"to %d", r.checked, tip)
		return
	}
	for height := r.checked + 1; height <= tip; height++ {
		header := r.filters.headers[height]
		if header.FilterHash != r.fx.filterHeaders[height] {
			r.fail("filterOnHonestChain", "forged filter header "+
				"%v written at height %d, honest is %v",
				header.FilterHash, height,
				r.fx.filterHeaders[height])
			return
		}
		if header.HeaderHash != r.fx.blocks[height].BlockHash() {
			r.fail("filterOnHonestChain", "filter header at "+
				"height %d bound to block %v", height,
				header.HeaderHash)
			return
		}
	}
	r.checked = tip
}

// honestNeverBanned checks that only byzantine peers were banned. An honest
// peer may be disconnected for not answering, but a ban takes it away for
// good, which leaves the byzantine peers a larger share.
func (r *cfhRun) honestNeverBanned() {
	if who := r.bannedHonestPeer(); who != "" {
		r.fail("honestNeverBanned", "honest peer %s banned", who)
	}
}

// bannedHonestPeer describes an honest peer that was banned, or returns the
// empty string. It doesn't call fail itself, since fail logs through the
// world and takes its lock.
func (r *cfhRun) bannedHonestPeer() string {
	r.world.mu.Lock()
	defer r.world.mu.Unlock()

	for _, p := range r.world.peers {
		if p.banned && p.honest {
			return fmt.Sprintf("%d (%s)", p.slot, p.addr)
		}
	}

	return ""
}

// publishedMatchesDurable checks that, between effects, the filter tip the
// tip feed publishes is the durable one.
func (r *cfhRun) publishedMatchesDurable() {
	tips := r.bm.tipFeed.Snapshot()
	_, height, err := r.filters.ChainTip()
	if err != nil {
		r.fail("publishedMatchesDurable", "%v", err)
		return
	}
	if tips.FilterHeight != height {
		r.fail("publishedMatchesDurable", "published filter tip %d, "+
			"durable %d", tips.FilterHeight, height)
		return
	}
	if tips.FilterHash != r.fx.blocks[height].BlockHash() {
		r.fail("publishedMatchesDurable", "published filter tip "+
			"%d names block %v", height, tips.FilterHash)
	}
}

// checkCheckpoints checks that checkpoints the Syncer settled on are the
// honest ones.
func (r *cfhRun) checkCheckpoints(stage string,
	checkpoints []*chainhash.Hash) {

	if len(checkpoints) > len(r.fx.checkpoints) {
		r.fail("checkpointsHonest", "%s: %d checkpoints, the chain "+
			"has %d", stage, len(checkpoints),
			len(r.fx.checkpoints))
		return
	}
	for i, cp := range checkpoints {
		if *cp != *r.fx.checkpoints[i] {
			r.fail("checkpointsHonest", "%s: checkpoint %d is %v, "+
				"honest is %v", stage, i, cp,
				r.fx.checkpoints[i])
			return
		}
	}
}

// checkGoal checks that the run reached its goal: in the tip mode the filter
// tip is the block tip, in the checkpoint mode the Syncer settled on the
// honest checkpoints, and with a corrupted tip the store was reported as
// disagreeing with the peers.
func (r *cfhRun) checkGoal() {
	if r.failure != "" {
		return
	}

	if r.cfg.mode == cfhModeCheckpoint && r.resolved {
		r.world.logf("goal: checkpoints settled")
		return
	}

	// A corrupted tip is never fixed by the peers, so the goal is the
	// cfheaders fetch telling the user their store disagrees with them.
	if r.cfg.corruptTip {
		if !r.flagged {
			r.fail("goal", "corrupted filter tip at %d never "+
				"reported", r.corruptHeight)
			return
		}
		r.world.logf("goal: corrupted filter tip reported")
		return
	}

	_, filterHeight, err := r.filters.ChainTip()
	if err != nil {
		r.fail("goal", "%v", err)
		return
	}
	_, blockHeight, err := r.blocks.ChainTip()
	if err != nil {
		r.fail("goal", "%v", err)
		return
	}
	if filterHeight != blockHeight {
		r.fail("goal", "filter tip %d, block tip %d", filterHeight,
			blockHeight)
		return
	}
	r.world.logf("goal: filter tip %d", filterHeight)
}
