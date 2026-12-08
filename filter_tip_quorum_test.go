package neutrino

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/banman"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

// quorumPeerAddr returns the address of the i-th peer in the quorum tests.
func quorumPeerAddr(i int) string {
	return fmt.Sprintf("10.0.0.%d:8333", i+1)
}

// quorumRole is what a peer other than the one that answers does in a quorum
// test round.
type quorumRole int

const (
	// roleGone disconnects during the round without answering.
	roleGone quorumRole = iota

	// roleSilent stays connected and never answers.
	roleSilent

	// roleReconnect disconnects without answering and reconnects under the
	// same address before the round ends.
	roleReconnect
)

// TestUncheckpointedNeedsQuorum checks when headers served by one peer get
// written. The one reply agrees with our tip but carries a filter hash no
// other peer confirmed. A peer that disconnects during the round counts toward
// the quorum, even if it reconnects before the round ends, so the lone reply
// isn't written while one does. Peers that stay connected without answering
// don't count, so they can't hold sync back.
func TestUncheckpointedNeedsQuorum(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		others  []quorumRole
		written bool
	}{
		{
			name:    "silent peers",
			others:  []quorumRole{roleSilent, roleSilent},
			written: true,
		},
		{
			name:   "a peer disconnects",
			others: []quorumRole{roleGone, roleSilent},
		},
		{
			name:   "a peer reconnects",
			others: []quorumRole{roleReconnect, roleSilent},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			testUncheckpointedNeedsQuorum(
				t, test.others, test.written,
			)
		})
	}
}

func testUncheckpointedNeedsQuorum(t *testing.T, others []quorumRole,
	written bool) {

	bm, hdrStore, cfStore, err := setupBlockManager(t)
	require.NoError(t, err)

	genesisBlockHeader, _, err := hdrStore.ChainTip()
	require.NoError(t, err)
	genesisFilterHeader, _, err := cfStore.ChainTip()
	require.NoError(t, err)
	headers, err := generateHeaders(
		genesisBlockHeader, genesisFilterHeader, nil,
	)
	require.NoError(t, err)

	// One block above a filter tip at height five.
	const blockTip, filterTip = 6, 5
	require.NoError(t, hdrStore.WriteHeaders(
		headers.blockHeaders[1:blockTip+1]...,
	))
	require.NoError(t, cfStore.WriteHeaders(
		headers.cfHeaders[1:filterTip+1]...,
	))
	require.NoError(t, bm.ResetHeaderState())

	// The lone reply chains from our tip, so nothing about it looks
	// wrong, but its filter hash for the new block is one only it vouches
	// for.
	forged := chainhash.Hash{0xf0}
	lone := &wire.MsgCFHeaders{
		FilterType:       wire.GCSFilterRegular,
		StopHash:         headers.blockHeaders[blockTip].BlockHash(),
		PrevFilterHeader: headers.cfHeaders[filterTip].FilterHash,
		FilterHashes:     []*chainhash.Hash{&forged},
	}
	scripts := map[string][]wire.Message{quorumPeerAddr(0): {lone}}
	before := []cfHeaderPeer{{addr: quorumPeerAddr(0), id: 1}}
	after := before
	for i, role := range others {
		peer := cfHeaderPeer{
			addr: quorumPeerAddr(i + 1), id: int32(i + 2),
		}
		before = append(before, peer)
		switch role {
		case roleGone:
			continue

		case roleSilent:
			scripts[peer.addr] = nil

		case roleReconnect:
			peer.id += 100
		}
		after = append(after, peer)
	}
	bm.cfg.Broadcaster = newScriptedBroadcaster(scripts)

	var (
		mu                   sync.Mutex
		calls                int
		banned, disconnected []string
	)
	bm.cfg.CFHeaderPeers = func() []cfHeaderPeer {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls == 1 {
			return before
		}
		return after
	}
	bm.cfg.BanPeer = func(addr string, _ banman.Reason) error {
		mu.Lock()
		defer mu.Unlock()
		banned = append(banned, addr)
		return nil
	}
	bm.cfg.DisconnectPeer = func(addr string) error {
		mu.Lock()
		defer mu.Unlock()
		disconnected = append(disconnected, addr)
		return nil
	}

	// A written header sends a connected notification.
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
	t.Cleanup(func() { require.NoError(t, bm.Stop()) })

	err = bm.cfSync.getUncheckpointedCFHeaders(wire.GCSFilterRegular)

	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, banned)
	require.Empty(t, disconnected)

	tip, height, tipErr := cfStore.ChainTip()
	require.NoError(t, tipErr)
	if written {
		require.NoError(t, err)
		require.Equal(t, uint32(blockTip), height)

		// A write leaves no quorum held for the next round.
		require.True(t, bm.cfSync.quorumHeldUntil.IsZero())
		return
	}

	require.ErrorContains(t, err, "need 2")
	require.Equal(t, uint32(filterTip), height)
	require.Equal(t, headers.cfHeaders[filterTip].FilterHash, *tip)
}

// TestUncheckpointedQuorumHoldsAcrossRetries has the other peers disconnect
// during a round in which only one peer answers, so that round needs two
// agreeing replies and fails. When the round is retried for the same stop
// block, the lone peer is all that's left, and its reply must still not be
// written: the retry has to keep the quorum the first round required.
func TestUncheckpointedQuorumHoldsAcrossRetries(t *testing.T) {
	t.Parallel()

	bm, hdrStore, cfStore, err := setupBlockManager(t)
	require.NoError(t, err)

	genesisBlockHeader, _, err := hdrStore.ChainTip()
	require.NoError(t, err)
	genesisFilterHeader, _, err := cfStore.ChainTip()
	require.NoError(t, err)
	headers, err := generateHeaders(
		genesisBlockHeader, genesisFilterHeader, nil,
	)
	require.NoError(t, err)

	const blockTip, filterTip = 6, 5
	require.NoError(t, hdrStore.WriteHeaders(
		headers.blockHeaders[1:blockTip+1]...,
	))
	require.NoError(t, cfStore.WriteHeaders(
		headers.cfHeaders[1:filterTip+1]...,
	))
	require.NoError(t, bm.ResetHeaderState())

	forged := chainhash.Hash{0xf0}
	lone := &wire.MsgCFHeaders{
		FilterType:       wire.GCSFilterRegular,
		StopHash:         headers.blockHeaders[blockTip].BlockHash(),
		PrevFilterHeader: headers.cfHeaders[filterTip].FilterHash,
		FilterHashes:     []*chainhash.Hash{&forged},
	}

	// The first time we note who to ask, three peers are connected. The
	// other two are gone by the time the round ends, and stay gone.
	var (
		mu    sync.Mutex
		calls int
	)
	all := []cfHeaderPeer{
		{addr: quorumPeerAddr(0), id: 1},
		{addr: quorumPeerAddr(1), id: 2},
		{addr: quorumPeerAddr(2), id: 3},
	}
	bm.cfg.CFHeaderPeers = func() []cfHeaderPeer {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls == 1 {
			return all
		}
		return all[:1]
	}
	bm.cfg.BanPeer = func(string, banman.Reason) error { return nil }
	bm.cfg.DisconnectPeer = func(string) error { return nil }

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
	t.Cleanup(func() { require.NoError(t, bm.Stop()) })

	for round := 0; round < 2; round++ {
		bm.cfg.Broadcaster = newScriptedBroadcaster(
			map[string][]wire.Message{quorumPeerAddr(0): {lone}},
		)
		err := bm.cfSync.getUncheckpointedCFHeaders(
			wire.GCSFilterRegular,
		)
		require.ErrorContains(t, err, "need 2", "round %d", round)

		_, height, err := cfStore.ChainTip()
		require.NoError(t, err)
		require.Equal(t, uint32(filterTip), height, "round %d", round)
	}
}

// TestCFHeaderQuorum checks the quorum rule for any set of peers: a peer that
// answered counts, a peer that disconnected counts even if it reconnected, a
// peer still connected that didn't answer doesn't, and one reply is never
// enough while another peer counts.
func TestCFHeaderQuorum(t *testing.T) {
	t.Parallel()

	rapid.Check(t, func(t *rapid.T) {
		var before, after []cfHeaderPeer
		answered := make(map[string]struct{})
		counted := 0

		numPeers := rapid.IntRange(0, 8).Draw(t, "peers")
		for i := 0; i < numPeers; i++ {
			peer := cfHeaderPeer{
				addr: quorumPeerAddr(i), id: int32(i),
			}
			before = append(before, peer)

			// A peer is still up, gone, or back on a new
			// connection.
			state := rapid.IntRange(0, 2).Draw(t, "state")
			switch state {
			case 0:
				after = append(after, peer)

			case 2:
				peer.id += 100
				after = append(after, peer)
			}

			switch {
			case rapid.Bool().Draw(t, "answered"):
				answered[peer.addr] = struct{}{}
				counted++

			case state != 0:
				counted++
			}
		}

		// A peer that connected after we noted who to ask can still
		// answer, and counts.
		if rapid.Bool().Draw(t, "late") {
			answered["late:8333"] = struct{}{}
			counted++
		}

		need := cfHeaderQuorum(before, after, answered)
		require.Equal(t, counted/2+1, need)
		if counted > 1 {
			require.Greater(t, need, 1)
		}
	})
}

// TestCFHeaderQuorumUnknownPeers checks that without a peer source the peers
// that answered are taken to be every peer asked.
func TestCFHeaderQuorumUnknownPeers(t *testing.T) {
	t.Parallel()

	answered := map[string]struct{}{"a": {}, "b": {}, "c": {}}
	require.Equal(t, 2, cfHeaderQuorum(nil, nil, answered))

	cfg := &blockManagerCfg{}
	require.Nil(t, cfg.cfHeaderPeers())
}

// TestHoldQuorum checks that a round's quorum binds the rounds after it until
// a round writes or the hold lapses, whatever stop block they're for, and that
// rounds needing no more don't extend it.
func TestHoldQuorum(t *testing.T) {
	t.Parallel()

	c := &cfHeaderSync{}

	// A failed round needing three holds later rounds at three, and those
	// rounds don't move the deadline.
	require.Equal(t, 3, c.holdQuorum(3))
	until := c.quorumHeldUntil
	require.Equal(t, 3, c.holdQuorum(1))
	require.Equal(t, 3, c.holdQuorum(3))
	require.Equal(t, until, c.quorumHeldUntil)

	// A round needing more raises the hold and starts it again.
	require.Equal(t, 4, c.holdQuorum(4))
	require.True(t, c.quorumHeldUntil.After(until))

	// Once the hold lapses, a round starts from its own quorum.
	c.quorumHeldUntil = time.Now().Add(-time.Second)
	require.Equal(t, 1, c.holdQuorum(1))

	// A write releases the hold at once.
	require.Equal(t, 2, c.holdQuorum(2))
	c.releaseQuorum()
	require.Equal(t, 1, c.holdQuorum(1))
}
