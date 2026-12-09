package neutrino

import (
	"sync"
	"testing"
	"testing/synctest"

	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/banman"
	"github.com/stretchr/testify/require"
)

// TestCheckpointsNeedQuorum checks that a checkpoint round only returns the
// checkpoints peers served once a majority of the peers that took part
// answered. One peer answers each time. When the other peers disconnect during
// the round, the lone answer isn't returned, and it still isn't on the retry
// while those peers are away. When they stay connected without answering,
// they don't count, and the lone answer is returned.
func TestCheckpointsNeedQuorum(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name string

		// leave makes the other peers disconnect during the round.
		leave bool
	}{
		{name: "others leave", leave: true},
		{name: "others stay silent"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			// Silent peers make each round wait out the query
			// timeout, so we run in a bubble.
			synctest.Test(t, func(t *testing.T) {
				testCheckpointsNeedQuorum(t, test.leave)
			})
		})
	}
}

func testCheckpointsNeedQuorum(t *testing.T, leave bool) {
	stop := chainhash.Hash{0x51}
	lone := quorumPeerAddr(0)
	reply := &wire.MsgCFCheckpt{
		FilterType:    wire.GCSFilterRegular,
		StopHash:      stop,
		FilterHeaders: []*chainhash.Hash{{0x01}, {0x02}},
	}

	all := []cfHeaderPeer{
		{addr: lone, id: 1},
		{addr: quorumPeerAddr(1), id: 2},
		{addr: quorumPeerAddr(2), id: 3},
	}
	var (
		mu    sync.Mutex
		calls int
	)
	cfg := &blockManagerCfg{
		CFHeaderPeers: func() []cfHeaderPeer {
			mu.Lock()
			defer mu.Unlock()

			// The first time we note who to ask, every peer is
			// connected. If they leave, they stay away after.
			calls++
			if leave && calls > 1 {
				return all[:1]
			}
			return all
		},
	}
	c := &cfHeaderSync{cfg: cfg}

	for round := 0; round < 2; round++ {
		scripts := map[string][]wire.Message{lone: {reply}}
		if !leave {
			scripts[quorumPeerAddr(1)] = nil
			scripts[quorumPeerAddr(2)] = nil
		}
		cfg.Broadcaster = newScriptedBroadcaster(scripts)

		got := c.getCheckpts(&stop, wire.GCSFilterRegular)
		if leave {
			require.Empty(t, got, "round %d", round)
			continue
		}
		require.Equal(
			t, map[string][]*chainhash.Hash{
				lone: reply.FilterHeaders,
			}, got, "round %d", round,
		)
	}
}

// TestCheckpointsCountPeersDroppedInResolution has two peers serve checkpoint
// lists that conflict. One answers the follow-up cfheaders query and the other
// doesn't, so conflict resolution disconnects it without a ban. The next
// checkpoint round runs before it's back, with only the peer that answered
// connected. That round must not return the lone answer: the dropped peer
// still counts as having left.
func TestCheckpointsCountPeersDroppedInResolution(t *testing.T) {
	t.Parallel()

	// The silent peer makes the follow-up query wait out its timeout, so
	// we run in a bubble.
	synctest.Test(t, testCheckpointsCountPeersDroppedInResolution)
}

func testCheckpointsCountPeersDroppedInResolution(t *testing.T) {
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

	// The lists differ at index one, so the follow-up query starts at
	// height 1000. The peer that answers serves the honest headers there.
	const k = 1
	from := uint32(k * wire.CFCheckptInterval)
	to := from + wire.MaxCFHeadersPerMsg - 1
	reply := &wire.MsgCFHeaders{
		FilterType:       wire.GCSFilterRegular,
		StopHash:         headers.blockHeaders[to].BlockHash(),
		PrevFilterHeader: headers.cfHeaders[from-1].FilterHash,
	}
	for h := from; h <= to; h++ {
		reply.FilterHashes = append(
			reply.FilterHashes, &headers.filterHashes[h],
		)
	}

	otherCPs := make([]*chainhash.Hash, len(headers.checkpoints))
	copy(otherCPs, headers.checkpoints)
	otherCPs[k] = &chainhash.Hash{0xba, 0xd}

	lone, silent := quorumPeerAddr(0), quorumPeerAddr(1)
	bm.cfg.Broadcaster = newScriptedBroadcaster(map[string][]wire.Message{
		lone: {reply}, silent: nil,
	})
	bm.cfg.DisconnectPeer = func(string) error { return nil }
	bm.cfg.BanPeer = func(string, banman.Reason) error { return nil }

	_, _ = bm.cfSync.resolveConflict(
		map[string][]*chainhash.Hash{
			lone: headers.checkpoints, silent: otherCPs,
		}, cfStore, wire.GCSFilterRegular,
	)

	// The next round runs with only the peer that answered.
	stop := headers.blockHeaders[len(headers.blockHeaders)-1].BlockHash()
	bm.cfg.CFHeaderPeers = func() []cfHeaderPeer {
		return []cfHeaderPeer{{addr: lone, id: 1}}
	}
	bm.cfg.Broadcaster = newScriptedBroadcaster(map[string][]wire.Message{
		lone: {&wire.MsgCFCheckpt{
			FilterType:    wire.GCSFilterRegular,
			StopHash:      stop,
			FilterHeaders: headers.checkpoints,
		}},
	})
	require.Empty(t, bm.cfSync.getCheckpts(&stop, wire.GCSFilterRegular))
}

// TestCheckpointsCountPeersGoneBetweenRounds has three peers serve the same
// checkpoints, and then two of them disconnect before the next checkpoint
// round. The lone answer of that round must not be returned: the peers of the
// last round still count, even though they answered it and left between
// rounds.
func TestCheckpointsCountPeersGoneBetweenRounds(t *testing.T) {
	t.Parallel()

	stop := chainhash.Hash{0x51}
	reply := &wire.MsgCFCheckpt{
		FilterType:    wire.GCSFilterRegular,
		StopHash:      stop,
		FilterHeaders: []*chainhash.Hash{{0x01}, {0x02}},
	}
	all := []cfHeaderPeer{
		{addr: quorumPeerAddr(0), id: 1},
		{addr: quorumPeerAddr(1), id: 2},
		{addr: quorumPeerAddr(2), id: 3},
	}
	var (
		mu     sync.Mutex
		second bool
	)
	cfg := &blockManagerCfg{
		CFHeaderPeers: func() []cfHeaderPeer {
			mu.Lock()
			defer mu.Unlock()
			if second {
				return all[:1]
			}
			return all
		},
	}
	c := &cfHeaderSync{cfg: cfg}

	scripts := make(map[string][]wire.Message)
	for _, peer := range all {
		scripts[peer.addr] = []wire.Message{reply}
	}
	cfg.Broadcaster = newScriptedBroadcaster(scripts)
	require.Len(t, c.getCheckpts(&stop, wire.GCSFilterRegular), 3)

	mu.Lock()
	second = true
	mu.Unlock()
	cfg.Broadcaster = newScriptedBroadcaster(
		map[string][]wire.Message{quorumPeerAddr(0): {reply}},
	)
	require.Empty(t, c.getCheckpts(&stop, wire.GCSFilterRegular))
}
