package neutrino

import (
	"sync"
	"testing"
	"testing/synctest"

	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/banman"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

// cfHeadersFrom returns the honest cfheaders reply for the given heights, as a
// peer would serve it for a query starting at from.
func cfHeadersFrom(headers *headers, from, to uint32) *wire.MsgCFHeaders {
	msg := &wire.MsgCFHeaders{
		FilterType: wire.GCSFilterRegular,
		StopHash:   headers.blockHeaders[to].BlockHash(),
	}
	if from > 0 {
		msg.PrevFilterHeader = headers.cfHeaders[from-1].FilterHash
	}
	for h := from; h <= to; h++ {
		msg.FilterHashes = append(
			msg.FilterHashes, &headers.filterHashes[h],
		)
	}

	return msg
}

// TestResolveConflictBansSelfContradiction has one peer serve a checkpoint
// that differs from an honest peer's at one index, then answer the follow-up
// cfheaders query either with the honest headers or with a different
// PrevFilterHeader. Either way its headers don't reproduce its own
// checkpoints, so it must be banned and the conflict resolved to the honest
// checkpoints, rather than the round ending in an error with every peer kept.
func TestResolveConflictBansSelfContradiction(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name string

		// badPrev makes the peer answer with a different
		// PrevFilterHeader rather than the honest headers.
		badPrev bool

		// unchecked adds a third peer that served no checkpoints and
		// answers with a different PrevFilterHeader too.
		unchecked bool
	}{
		{name: "honest headers"},
		{name: "wrong prev header", badPrev: true},
		{name: "unchecked peer", badPrev: true, unchecked: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			testResolveConflictBansSelfContradiction(
				t, test.badPrev, test.unchecked,
			)
		})
	}
}

func testResolveConflictBansSelfContradiction(t *testing.T, badPrev,
	unchecked bool) {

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
	require.NoError(t, hdrStore.WriteHeaders(headers.blockHeaders[1:]...))
	require.NoError(t, bm.ResetHeaderState())

	// The two peers' checkpoints differ only at index one, which is the
	// checkpoint at height 2000. The follow-up query starts at height
	// 1000 and asks for a full message.
	const k = 1
	honestCPs := headers.checkpoints
	badCPs := make([]*chainhash.Hash, len(honestCPs))
	copy(badCPs, honestCPs)
	badCPs[k] = &chainhash.Hash{0xba, 0xd}

	from := uint32(k * wire.CFCheckptInterval)
	honest := cfHeadersFrom(
		headers, from, from+wire.MaxCFHeadersPerMsg-1,
	)
	reply := honest
	if badPrev {
		other := *honest
		other.PrevFilterHeader = chainhash.Hash{0xbe, 0xef}
		reply = &other
	}

	const honestPeer, badPeer = "10.0.0.1:8333", "10.0.0.2:8333"
	scripts := map[string][]wire.Message{
		honestPeer: {honest}, badPeer: {reply},
	}
	if unchecked {
		scripts["10.0.0.3:8333"] = []wire.Message{reply}
	}
	bm.cfg.Broadcaster = newScriptedBroadcaster(scripts)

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

	good, err := bm.cfSync.resolveConflict(
		map[string][]*chainhash.Hash{
			honestPeer: honestCPs, badPeer: badCPs,
		}, cfStore, wire.GCSFilterRegular,
	)
	require.NoError(t, err)
	require.Equal(t, honestCPs, good)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{badPeer}, banned)
	require.Empty(t, disconnected)
}

// TestServesOwnCheckpoints checks, for any conflict index, that an honest
// reply reproduces its checkpoints, and that changing the checkpoint it starts
// from, the checkpoint one interval in, or its PrevFilterHeader makes it fail.
func TestServesOwnCheckpoints(t *testing.T) {
	t.Parallel()

	_, hdrStore, cfStore, err := setupBlockManager(t)
	require.NoError(t, err)
	genesisBlockHeader, _, err := hdrStore.ChainTip()
	require.NoError(t, err)
	genesisFilterHeader, _, err := cfStore.ChainTip()
	require.NoError(t, err)
	headers, err := generateHeaders(
		genesisBlockHeader, genesisFilterHeader, nil,
	)
	require.NoError(t, err)
	cps := headers.checkpoints

	rapid.Check(t, func(t *rapid.T) {
		genesis := *genesisFilterHeader
		k := rapid.IntRange(0, len(cps)-2).Draw(t, "k")
		from := uint32(k * wire.CFCheckptInterval)
		msg := cfHeadersFrom(
			headers, from, from+wire.MaxCFHeadersPerMsg-1,
		)
		require.True(t, servesOwnCheckpoints(msg, cps, k, genesis))

		mine := make([]*chainhash.Hash, len(cps))
		copy(mine, cps)
		bad := &chainhash.Hash{0xba, 0xd}

		switch rapid.IntRange(0, 2).Draw(t, "change") {
		case 0:
			if k == 0 {
				genesis = *bad
			} else {
				mine[k-1] = bad
			}

		case 1:
			mine[k] = bad

		case 2:
			changed := *msg
			changed.PrevFilterHeader = *bad
			msg = &changed
		}
		require.False(t, servesOwnCheckpoints(msg, mine, k, genesis))
	})
}

// TestResolveConflictKeepsSilentPeersList has two peers serve checkpoint lists
// that differ at one index. The peer with the forged list answers the
// follow-up cfheaders query with headers that reproduce it, and the honest
// peer doesn't answer at all. The forged list is the only one backed by
// headers, but a missing answer doesn't show the honest list to be wrong, so
// resolution must not return the forged list. It must return an error, ban
// nobody, and disconnect the silent peer.
func TestResolveConflictKeepsSilentPeersList(t *testing.T) {
	t.Parallel()

	// The silent peer makes the follow-up query wait out its timeout, so
	// we run in a bubble.
	synctest.Test(t, testResolveConflictKeepsSilentPeersList)
}

func testResolveConflictKeepsSilentPeersList(t *testing.T) {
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
	require.NoError(t, hdrStore.WriteHeaders(headers.blockHeaders[1:]...))
	require.NoError(t, bm.ResetHeaderState())

	// The forged reply changes one filter hash between checkpoints zero
	// and one, and the forged list carries the checkpoint at index one
	// that the changed hash leads to.
	const k = 1
	from := uint32(k * wire.CFCheckptInterval)
	forged := cfHeadersFrom(headers, from, from+wire.MaxCFHeadersPerMsg-1)
	forged.FilterHashes = append(
		[]*chainhash.Hash(nil), forged.FilterHashes...,
	)
	forged.FilterHashes[5] = &chainhash.Hash{0xba, 0xd}

	header := forged.PrevFilterHeader
	for _, hash := range forged.FilterHashes[:wire.CFCheckptInterval+1] {
		header = chainhash.DoubleHashH(append(hash[:], header[:]...))
	}

	honestCPs := headers.checkpoints
	forgedCPs := make([]*chainhash.Hash, len(honestCPs))
	copy(forgedCPs, honestCPs)
	forgedCPs[k] = &header

	const honestPeer, forgedPeer = "10.0.0.1:8333", "10.0.0.2:8333"
	require.True(t, servesOwnCheckpoints(
		forged, forgedCPs, k, *genesisFilterHeader,
	))
	bm.cfg.Broadcaster = newScriptedBroadcaster(map[string][]wire.Message{
		honestPeer: nil, forgedPeer: {forged},
	})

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

	good, err := bm.cfSync.resolveConflict(
		map[string][]*chainhash.Hash{
			honestPeer: honestCPs, forgedPeer: forgedCPs,
		}, cfStore, wire.GCSFilterRegular,
	)
	require.ErrorContains(t, err, "got mismatched checkpoints")
	require.Empty(t, good)

	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, banned)
	require.Equal(t, []string{honestPeer}, disconnected)
}
