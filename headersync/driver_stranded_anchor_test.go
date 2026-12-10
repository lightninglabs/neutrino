package headersync

import (
	"time"

	"testing"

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

// TestRejectAnchorAndAbove checks that rejecting a contradicted anchor also
// rejects the untrusted anchors discovered above it, and that a trusted
// anchor stops it. Before, a contradicted range stop at bogus 5 was rejected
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
