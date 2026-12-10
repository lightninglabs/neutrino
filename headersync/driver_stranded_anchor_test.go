package headersync

import (
	"time"

	"testing"

	"github.com/lightninglabs/neutrino/headerfs"
	"github.com/lightninglabs/neutrino/headerlist"
	"github.com/stretchr/testify/require"
)

// anchorsByHeight returns the manager's anchors keyed by height.
func anchorsByHeight(t *testing.T, d *Driver) map[uint32]Anchor {
	t.Helper()

	anchors, err := d.runtime.manager.Anchors(t.Context())
	require.NoError(t, err)

	byHeight := make(map[uint32]Anchor, len(anchors))
	for _, anchor := range anchors {
		byHeight[anchor.Height] = anchor
	}

	return byHeight
}

// withController gives a vector driver the controller that production uses
// to reach the manager, so tip moves and rejections reach the FSM and the
// session.
func withController(d *Driver) *Driver {
	d.runtime.controller = NewController(
		d.runtime.manager, d.session, DefaultConfig(),
	)
	d.cfg.RequestTimeout = func() time.Duration { return time.Minute }

	return d
}

// TestReorgDropsAnchorsAboveFork checks that a winning reorg drops the
// anchors discovered on the branch it replaced, even when the new tip is
// higher than the old one, and leaves the discovery request from such an
// anchor stale. Before, the anchor at orphan 6 outlived a reorg from orphan 4
// to honest 5. An honest answer to the request from it starts at the fork and
// lies at or below the new tip, so it was dropped, and the request timed out
// on the honest peer.
func TestReorgDropsAnchorsAboveFork(t *testing.T) {
	t.Parallel()

	sc := vectorScenario{
		ForkOrphan: 3,
		ForkBogus:  5,
		Store:      vectorBlock{Branch: "orphan", Height: 4},
		Anchors:    []vectorAnchor{{Branch: "orphan", Height: 6}},
	}
	chains := newVectorChains(sc.ForkOrphan, sc.ForkBogus)
	d := withController(newVectorDriver(t, sc, chains))

	block := func(branch string, height uint32) headerlist.Node {
		return headerlist.Node{
			Header: *chains.header(t, vectorBlock{
				Branch: branch, Height: height,
			}),
			Height: int32(height),
		}
	}

	// One request starts at the orphaned anchor, one at the old tip, and
	// one below the fork, which the reorg does not touch.
	orphan6 := block("orphan", 6)
	orphan4 := block("orphan", 4)
	d.session.TrackAnchor("a", AnchorRequest{
		StartHeight: 6, StartHash: orphan6.Header.BlockHash(),
		StopHeight: 8,
	})
	d.session.TrackAnchor("b", AnchorRequest{
		StartHeight: 4, StartHash: orphan4.Header.BlockHash(),
		StopHeight: 6,
	})
	d.session.TrackAnchor("c", AnchorRequest{StartHeight: 2})
	d.session.TrackRange("d", RangeRequest{
		Assignment: RangeAssignment{
			StartHeight: 6, StartHash: orphan6.Header.BlockHash(),
			StopHeight: 8,
		},
	})

	d.handleReorgCommitted(t.Context(), ReorgCommitted{
		PeerID: "a",
		Reorg: SerialReorg{
			ExpectedTip: headerfs.BlockStamp{
				Height: 4, Hash: orphan4.Header.BlockHash(),
			},
			Fork: block("honest", 3),
		},
		Nodes: []headerlist.Node{
			block("honest", 4), block("honest", 5),
		},
	})

	// The orphaned anchor is gone, and the FSM's tip is the new one.
	anchors := anchorsByHeight(t, d)
	require.NotContains(t, anchors, uint32(6))
	honest5 := chains.header(t, vectorBlock{Branch: "honest", Height: 5})
	require.Equal(t, honest5.BlockHash(), anchors[5].Hash)

	// The requests above the fork are stale, so their late answers are
	// absorbed, and the one below it is untouched.
	for _, peer := range []string{"a", "b"} {
		require.False(t, d.session.AnchorActive(peer), peer)
		_, ok := d.session.PopStale(peer)
		require.True(t, ok, peer)
	}
	_, ok := d.session.ActiveRange("d")
	require.False(t, ok)
	_, ok = d.session.PopStale("d")
	require.True(t, ok)
	require.True(t, d.session.AnchorActive("c"))
}

// TestCheckpointRollbackDropsRequestsAbove checks that a rollback to a
// checkpoint drops the anchors above it and leaves the requests that start
// above it stale. A reply to one of them from an honest peer connects at or
// below the checkpoint, so it would otherwise be dropped and time out.
func TestCheckpointRollbackDropsRequestsAbove(t *testing.T) {
	t.Parallel()

	sc := vectorScenario{
		ForkOrphan: 3,
		ForkBogus:  5,
		Store:      vectorBlock{Branch: "orphan", Height: 6},
		Anchors:    []vectorAnchor{{Branch: "orphan", Height: 8}},
	}
	chains := newVectorChains(sc.ForkOrphan, sc.ForkBogus)
	d := withController(newVectorDriver(t, sc, chains))

	orphan8 := chains.header(t, vectorBlock{Branch: "orphan", Height: 8})
	d.session.TrackAnchor("a", AnchorRequest{
		StartHeight: 8, StartHash: orphan8.BlockHash(), StopHeight: 10,
	})
	d.session.TrackAnchor("b", AnchorRequest{StartHeight: 2})

	honest3 := chains.header(t, vectorBlock{Branch: "honest", Height: 3})
	d.handleCheckpointRolledBack(t.Context(), CheckpointRolledBack{
		PeerID: "x",
		Node:   headerlist.Node{Header: *honest3, Height: 3},
	})

	require.NotContains(t, anchorsByHeight(t, d), uint32(8))
	require.False(t, d.session.AnchorActive("a"))
	_, ok := d.session.PopStale("a")
	require.True(t, ok)
	require.True(t, d.session.AnchorActive("b"))
}

// TestRejectAnchorAndAbove checks that rejecting a contradicted anchor also
// rejects the untrusted anchors discovered above it, and that a trusted
// anchor is neither rejected itself nor starts a cascade. Before, a contradicted range stop at bogus 5 was rejected
// alone, and bogus 7, built on it, stayed live where no honest reply could
// reach it.
func TestRejectAnchorAndAbove(t *testing.T) {
	t.Parallel()

	sc := vectorScenario{
		ForkOrphan: 3,
		ForkBogus:  3,
		Store:      vectorBlock{Branch: "honest", Height: 3},
		Anchors: []vectorAnchor{
			{Branch: "bogus", Height: 5},
			{Branch: "bogus", Height: 7},
			{Branch: "honest", Height: 9, Trusted: true},
		},
	}
	chains := newVectorChains(sc.ForkOrphan, sc.ForkBogus)
	d := withController(newVectorDriver(t, sc, chains))
	ctx := t.Context()

	bogus5 := chains.header(t, vectorBlock{Branch: "bogus", Height: 5})
	honest9 := chains.header(t, vectorBlock{Branch: "honest", Height: 9})

	// A trusted anchor is not rejected, and neither is anything above
	// or below it.
	require.False(t, d.rejectAnchorAndAbove(
		ctx, "test", 9, honest9.BlockHash(), time.Minute,
	))
	for height, anchor := range anchorsByHeight(t, d) {
		require.False(t, anchor.Rejected, height)
	}

	require.True(t, d.rejectAnchorAndAbove(
		ctx, "test", 5, bogus5.BlockHash(), time.Minute,
	))
	anchors := anchorsByHeight(t, d)
	require.True(t, anchors[5].Rejected)
	require.True(t, anchors[7].Rejected)
	require.False(t, anchors[9].Rejected)
}

// TestConflictAnchorRejectsAbove checks that a discovery reply conflicting
// with an untrusted anchor rejects the anchors discovered above it too.
func TestConflictAnchorRejectsAbove(t *testing.T) {
	t.Parallel()

	sc := vectorScenario{
		ForkOrphan: 3,
		ForkBogus:  3,
		Store:      vectorBlock{Branch: "honest", Height: 3},
		Anchors: []vectorAnchor{
			{Branch: "bogus", Height: 5},
			{Branch: "bogus", Height: 7},
		},
	}
	chains := newVectorChains(sc.ForkOrphan, sc.ForkBogus)
	d := withController(newVectorDriver(t, sc, chains))

	bogus5 := chains.header(t, vectorBlock{Branch: "bogus", Height: 5})
	honest3 := chains.header(t, vectorBlock{Branch: "honest", Height: 3})
	d.conflictAnchor(t.Context(), View{}, "a", AnchorRequest{
		StartHeight: 3, StartHash: honest3.BlockHash(), StopHeight: 6,
	}, Anchor{Height: 5, Hash: bogus5.BlockHash()})

	anchors := anchorsByHeight(t, d)
	require.True(t, anchors[5].Rejected)
	require.True(t, anchors[7].Rejected)
}
