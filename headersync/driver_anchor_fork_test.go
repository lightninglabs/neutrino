package headersync

import (
	"errors"
	"testing"
	"time"

	"github.com/btcsuite/btcd/blockchain"
	"github.com/btcsuite/btcd/chaincfg/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/headerfs"
	"github.com/lightninglabs/neutrino/headerlist"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// forkFixture is a driver whose store holds a five header chain, with an
// anchor request in flight from each peer that starts at the durable tip.
type forkFixture struct {
	driver *Driver
	chain  []*wire.BlockHeader
}

// branchFrom returns count connected headers that build on parent and are not
// part of the stored chain.
func branchFrom(parent *wire.BlockHeader, count int) []*wire.BlockHeader {
	headers := make([]*wire.BlockHeader, 0, count)
	prev := parent.BlockHash()
	for i := 0; i < count; i++ {
		header := wire.BlockHeader{
			PrevBlock: prev, Nonce: uint32(1000 + i),
		}
		headers = append(headers, &header)
		prev = header.BlockHash()
	}

	return headers
}

func newForkFixture(t *testing.T, peers ...string) *forkFixture {
	t.Helper()

	chain := serialHeaderChain(5)
	tipHeight := uint32(len(chain) - 1)

	store := &headerfs.MockBlockHeaderStore{}
	store.On("ChainTip").Return(chain[tipHeight], tipHeight, nil)
	for height, header := range chain {
		hash := header.BlockHash()
		store.On("FetchHeader", &hash).Return(
			header, uint32(height), nil,
		)
		store.On("FetchHeaderByHeight", uint32(height)).Return(
			header, nil,
		)
	}
	store.On("FetchHeader", mock.Anything).Return(
		nil, uint32(0), errors.New("header not found"),
	)

	tipCfg := TipConfig{
		Params:              &chaincfg.SimNetParams,
		BlocksPerRetarget:   2016,
		MinRetargetTimespan: 302400,
		MaxRetargetTimespan: 4838400,
		TimeSource:          blockchain.NewMedianTime,
		BlockHeaders: func() headerfs.BlockHeaderStore {
			return store
		},
	}
	tip := NewTipState(tipCfg)
	tip.Reset(headerlist.Node{
		Header: *chain[tipHeight], Height: int32(tipHeight),
	})

	session := NewSession()
	for _, peer := range peers {
		session.TrackAnchor(peer, AnchorRequest{
			StartHeight: tipHeight,
			StartHash:   chain[tipHeight].BlockHash(),
			StopHeight:  tipHeight + 10,
		})
	}

	fsm := NewHeaderSyncFSM(
		tipHeight, chain[tipHeight].BlockHash(), DefaultConfig(),
	)
	runtime := &Runtime{manager: NewManager(fsm), session: session}

	return &forkFixture{
		driver: newDriver(runtime, session, tip, DriverConfig{
			Tip: tipCfg,
		}),
		chain: chain,
	}
}

// TestAnchorReplyForks checks which unmatched replies are read as a fork of
// the durable tip.
func TestAnchorReplyForks(t *testing.T) {
	t.Parallel()

	f := newForkFixture(t, "peer")
	chain := f.chain

	// A branch off the parent of the tip, as a peer sends it when it
	// finds the fork point from a full locator.
	fromForkPoint := branchFrom(chain[3], 3)

	// The same branch as a peer that does not know our tip sends it: the
	// whole chain from the first block, then the branch.
	fromGenesis := append(
		append([]*wire.BlockHeader{}, chain[1:4]...), fromForkPoint...,
	)

	unconnected := []*wire.BlockHeader{fromForkPoint[1], fromForkPoint[0]}

	tests := []struct {
		name    string
		peer    string
		headers []*wire.BlockHeader
		forks   bool
	}{
		{"fork point reply", "peer", fromForkPoint, true},
		{"reply from genesis", "peer", fromGenesis, true},
		{"deeper fork", "peer", branchFrom(chain[1], 4), true},
		{"extends the tip", "peer", branchFrom(chain[4], 2), false},
		{"only known headers", "peer", chain[1:], false},
		{"unknown parent", "peer", branchFrom(
			&wire.BlockHeader{Nonce: 77}, 2,
		), false},
		{"unconnected headers", "peer", unconnected, false},
		{"empty reply", "peer", nil, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			reply := f.driver.replyAgainstStore(
				t.Context(), test.headers,
			)
			require.Equal(t, test.forks, reply.forks)
		})
	}
}

// TestAnchorForkReplyIsJudged checks that a fork reply consumes only the
// sender's discovery request and is judged by the serial path, without making
// the sender the sync peer before its branch has won.
func TestAnchorForkReplyIsJudged(t *testing.T) {
	t.Parallel()

	f := newForkFixture(t, "a", "b")
	session := f.driver.session

	// The branch has no proof of work, so the serial path rejects it and
	// asks for the sender to be disconnected. That shows the reply reached
	// fork validation rather than being ignored as a foreign peer's.
	effects, handled := f.driver.handleAnchorHeaders(
		t.Context(), View{}, "a", branchFrom(f.chain[3], 3),
	)
	require.True(t, handled)
	require.Equal(
		t, []DriverEffect{DisconnectTipPeer{PeerID: "a"}}, effects,
	)

	// Only the sender's request is gone, and nobody was promoted.
	require.False(t, session.AnchorActive("a"))
	require.True(t, session.AnchorActive("b"))
	require.False(t, f.driver.runtime.manager.TrustsTipPeer("a"))
}

// TestSessionDropRequestsAbove checks that only the discovery and range
// requests that start above the given height are dropped, and that each is
// left stale so its late reply is absorbed.
func TestSessionDropRequestsAbove(t *testing.T) {
	t.Parallel()

	session := NewSession()
	session.TrackAnchor("a", AnchorRequest{StartHeight: 5})
	session.TrackAnchor("b", AnchorRequest{StartHeight: 4})
	session.TrackAnchor("c", AnchorRequest{StartHeight: 3})
	session.TrackRange("d", RangeRequest{
		Assignment: RangeAssignment{StartHeight: 4},
	})
	session.TrackRange("e", RangeRequest{
		Assignment: RangeAssignment{StartHeight: 3},
	})

	require.Equal(t, 3, session.DropRequestsAbove(3, time.Now()))
	require.False(t, session.AnchorActive("a"))
	require.False(t, session.AnchorActive("b"))
	require.True(t, session.AnchorActive("c"))
	_, ok := session.ActiveRange("d")
	require.False(t, ok)
	_, ok = session.ActiveRange("e")
	require.True(t, ok)

	for _, peer := range []string{"a", "b", "d"} {
		stale, ok := session.PopStale(peer)
		require.True(t, ok, peer)
		require.Greater(t, stale.Assignment.StartHeight, uint32(3))
	}
	for _, peer := range []string{"c", "e"} {
		_, ok := session.PopStale(peer)
		require.False(t, ok, peer)
	}
}

// TestUnmatchedAnchorReplyStillDropped checks that an unmatched reply that is
// not a fork keeps its request in flight, as before.
func TestUnmatchedAnchorReplyStillDropped(t *testing.T) {
	t.Parallel()

	f := newForkFixture(t, "a")

	effects, handled := f.driver.handleAnchorHeaders(
		t.Context(), View{}, "a", f.chain[1:],
	)
	require.True(t, handled)
	require.Empty(t, effects)
	require.True(t, f.driver.session.AnchorActive("a"))
	require.False(t, f.driver.runtime.manager.TrustsTipPeer("a"))
}
