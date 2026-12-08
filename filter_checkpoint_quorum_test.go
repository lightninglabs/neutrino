package neutrino

import (
	"sync"
	"testing"
	"testing/synctest"

	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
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
