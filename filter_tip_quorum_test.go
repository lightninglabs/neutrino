package neutrino

import (
	"fmt"
	"sync"
	"testing"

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

// TestUncheckpointedNeedsQuorum checks that uncheckpointed filter headers
// served by one peer are not written while other peers that have the stop
// block stay silent. The one reply agrees with our tip but carries a filter
// hash the other peers never confirmed, so writing it would let the first peer
// to answer pick our filter header for the new block. The silent peers are
// disconnected and nobody is banned. Peers that announced a height below the
// stop block can't answer, so they don't hold the write back.
func TestUncheckpointedNeedsQuorum(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name string

		// silentHeight is the height the silent peers announced,
		// relative to the stop block.
		silentHeight int32

		// written is whether the lone reply gets written.
		written bool
	}{
		{name: "silent peers have the block", silentHeight: 0},
		{
			name:         "silent peers are behind",
			silentHeight: -1,
			written:      true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			testUncheckpointedNeedsQuorum(
				t, test.silentHeight, test.written,
			)
		})
	}
}

func testUncheckpointedNeedsQuorum(t *testing.T, silentHeight int32,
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
	peers := []cfHeaderPeer{{addr: quorumPeerAddr(0), height: blockTip}}
	for i := 1; i <= 2; i++ {
		scripts[quorumPeerAddr(i)] = nil
		peers = append(peers, cfHeaderPeer{
			addr:   quorumPeerAddr(i),
			height: blockTip + silentHeight,
		})
	}
	bm.cfg.Broadcaster = newScriptedBroadcaster(scripts)
	bm.cfg.CFHeaderPeers = func() []cfHeaderPeer { return peers }

	var (
		mu                   sync.Mutex
		banned, disconnected []string
	)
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

	tip, height, tipErr := cfStore.ChainTip()
	require.NoError(t, tipErr)
	if written {
		require.NoError(t, err)
		require.Empty(t, disconnected)
		require.Equal(t, uint32(blockTip), height)
		return
	}

	require.ErrorContains(t, err, "need 2")
	require.ElementsMatch(
		t, []string{quorumPeerAddr(1), quorumPeerAddr(2)},
		disconnected,
	)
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
		{addr: quorumPeerAddr(0), height: blockTip},
		{addr: quorumPeerAddr(1), height: blockTip},
		{addr: quorumPeerAddr(2), height: blockTip},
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
// answered or disconnected always counts, a peer still connected counts only
// if it announced the stop block, only counted peers that didn't answer are
// dropped, and one reply is never enough while another peer counts.
func TestCFHeaderQuorum(t *testing.T) {
	t.Parallel()

	rapid.Check(t, func(t *rapid.T) {
		const stopHeight = 100

		var before, after []cfHeaderPeer
		answered := make(map[string]struct{})
		counted := 0
		var wantSilent []string

		numPeers := rapid.IntRange(0, 8).Draw(t, "peers")
		for i := 0; i < numPeers; i++ {
			addr := quorumPeerAddr(i)
			height := int32(rapid.IntRange(
				stopHeight-2, stopHeight+2,
			).Draw(t, "height"))
			peer := cfHeaderPeer{addr: addr, height: height}
			before = append(before, peer)

			gone := rapid.Bool().Draw(t, "gone")
			if !gone {
				after = append(after, peer)
			}

			switch {
			case rapid.Bool().Draw(t, "answered"):
				answered[addr] = struct{}{}
				counted++

			case gone:
				counted++

			case height >= stopHeight:
				counted++
				wantSilent = append(wantSilent, addr)
			}
		}

		// A peer that connected after we noted who to ask can still
		// answer, and counts.
		if rapid.Bool().Draw(t, "late") {
			answered["late:8333"] = struct{}{}
			counted++
		}

		need, silent := cfHeaderQuorum(
			before, after, answered, stopHeight,
		)
		require.Equal(t, counted/2+1, need)
		require.ElementsMatch(t, wantSilent, silent)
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
	need, silent := cfHeaderQuorum(nil, nil, answered, 10)
	require.Equal(t, 2, need)
	require.Empty(t, silent)

	cfg := &blockManagerCfg{}
	require.Nil(t, cfg.cfHeaderPeers())
}
