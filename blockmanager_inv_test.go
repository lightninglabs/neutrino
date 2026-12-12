package neutrino

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/btcsuite/btcd/wire/v2"
	"github.com/stretchr/testify/require"
)

// TestHeaderTransportInvRequestLost announces a new tip the way Bitcoin Core
// does, by an inv from every peer, and loses the getheaders the first inv
// drew: its peer is evicted, or it drops the request and stays connected.
// Every other peer announced the block while that request was in flight, so
// no inv will ask for it again, and the node must still fetch it. Two
// matching observations per anchor keep the frontier2 node from learning the
// tip from the peer the heal phase connects alone.
func TestHeaderTransportInvRequestLost(t *testing.T) {
	modes := []dstMode{dstModeFrontier1, dstModeFrontier2}
	for _, mode := range modes {
		for _, evict := range []bool{true, false} {
			name := fmt.Sprintf("%s/evict=%v", mode, evict)
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					runInvRequestLost(t, mode, evict)
				})
			})
		}
	}
}

func runInvRequestLost(t *testing.T, mode dstMode, evict bool) {
	d := newDSTRun(t, dstConfig{mode: mode})
	d.heal()
	require.NoError(t, d.quiescent(), d.describe())

	// Pick an announcer that is not the sync peer, so losing it does not
	// restart sync through the done-peer path.
	first := -1
	for slot, peer := range d.current {
		if peer != nil && peer != d.bm.SyncPeer() {
			first = slot
			break
		}
	}
	require.GreaterOrEqual(t, first, 0, d.describe())

	fixture := dstChains()
	best := uint32(len(fixture.honest) - 1)
	d.transport.best = best
	d.target = best
	d.transport.cap = dstWireCap
	tip := fixture.honest[best].BlockHash()
	announce := func(slot int) {
		inv := wire.NewMsgInv()
		require.NoError(t, inv.AddInvVect(
			wire.NewInvVect(wire.InvTypeBlock, &tip),
		))
		d.bm.QueueInv(inv, d.current[slot])
		d.pump()
	}
	announce(first)
	peer := d.current[first]
	require.True(t, d.transport.queuedFor(peer),
		"inv drew no getheaders\n%s", d.describe())

	// The other peers announce the same block while the request is in
	// flight.
	for slot, other := range d.current {
		if other != nil && slot != first {
			announce(slot)
		}
	}

	// Lose the request: evict its peer before it answers, or let the
	// peer drop it, as Bitcoin Core does while it reindexes, and wait
	// out the request's deadline.
	d.fault(peer, "lost")
	if evict {
		d.disconnect(first)
	} else {
		d.transport.take(peer)
		time.Sleep(dstStall)
	}
	d.pump()

	// Another peer that announced the block must be asked at once,
	// rather than the heal phase's new peers rescuing the run.
	asked := false
	for slot, other := range d.current {
		if other != nil && slot != first &&
			d.transport.queuedFor(other) {

			asked = true
		}
	}
	require.True(t, asked, "no other announcer was asked\n%s",
		d.describe())

	d.heal()
	require.NoError(t, d.quiescent(), d.describe())
}
