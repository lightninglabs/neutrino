package headersync

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestControllerPlansCheckpointRanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	manager := NewManager(newTestFSM())
	manager.Start(ctx)
	defer manager.Stop()

	session := NewSession()
	controller := NewController(manager, session, DefaultConfig())

	plan, err := controller.PlanCheckpointRanges(
		ctx,
		ChainPoint{Height: 0, Hash: testHash(100)},
		ChainPoint{Height: 10, Hash: testHash(110)},
		10,
	)
	require.NoError(t, err)
	require.False(t, plan.WaitingForAnchors)
	require.Len(t, plan.Ranges, 1)
	require.EqualValues(t, 1, plan.Ranges[0].ID)
	require.EqualValues(t, 2, session.NextRangeID())

	plan, err = controller.PlanCheckpointRanges(
		ctx,
		ChainPoint{Height: 0, Hash: testHash(100)},
		ChainPoint{Height: 10, Hash: testHash(110)},
		10,
	)
	require.NoError(t, err)
	require.Empty(t, plan.Ranges)
	require.False(t, plan.WaitingForAnchors)
	require.EqualValues(t, 2, session.NextRangeID())
}

func TestControllerReportsAnchorDiscoveryNeeded(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	cfg := DefaultConfig()
	cfg.MaxRangeHeaders = 5

	manager := NewManager(
		NewHeaderSyncFSM(0, testHash(100), cfg),
	)
	manager.Start(ctx)
	defer manager.Stop()

	controller := NewController(manager, NewSession(), cfg)
	plan, err := controller.PlanCheckpointRanges(
		ctx,
		ChainPoint{Height: 0, Hash: testHash(100)},
		ChainPoint{Height: 10, Hash: testHash(110)},
		10,
	)
	require.NoError(t, err)
	require.Empty(t, plan.Ranges)
	require.True(t, plan.WaitingForAnchors)
	require.EqualValues(t, 10, plan.Span)
	require.EqualValues(t, 5, plan.MaxRangeHeaders)

	span, ok, err := controller.AnchorDiscoverySpan(
		ctx,
		ChainPoint{Height: 0, Hash: testHash(100)},
		ChainPoint{Height: 10, Hash: testHash(110)},
		10,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.EqualValues(t, 0, span.StartHeight)
	require.EqualValues(t, 10, span.StopHeight)
}

func TestControllerAnchorDiscoveryStartsAtFurthestConfirmedAnchor(
	t *testing.T) {

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	cfg := DefaultConfig()
	cfg.MaxRangeHeaders = 5

	manager := NewManager(
		NewHeaderSyncFSM(0, testHash(100), cfg),
	)
	manager.Start(ctx)
	defer manager.Stop()

	session := NewSession()
	session.TrackRange("busy", RangeRequest{
		Assignment: RangeAssignment{RangeID: 1},
	})
	controller := NewController(manager, session, cfg)

	_, ok, err := manager.AddAnchor(ctx, 5, testHash(105), false)
	require.NoError(t, err)
	require.True(t, ok)
	_, ok, err = manager.AddAnchor(ctx, 5, testHash(105), false)
	require.NoError(t, err)
	require.True(t, ok)

	span, ok, err := controller.AnchorDiscoverySpan(
		ctx,
		ChainPoint{Height: 0, Hash: testHash(100)},
		ChainPoint{Height: 20, Hash: testHash(120)},
		20,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.EqualValues(t, 5, span.StartHeight)
	require.Equal(t, testHash(105), span.StartHash)
	require.EqualValues(t, 20, span.StopHeight)
}

func TestControllerFrontierDiscoverySpan(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	cfg := DefaultConfig()
	cfg.MaxRangeHeaders = 5

	manager := NewManager(
		NewHeaderSyncFSM(0, testHash(100), cfg),
	)
	manager.Start(ctx)
	defer manager.Stop()

	controller := NewController(manager, NewSession(), cfg)
	_, ok, err := manager.AddAnchor(ctx, 5, testHash(105), false)
	require.NoError(t, err)
	require.True(t, ok)
	_, ok, err = manager.AddAnchor(ctx, 5, testHash(105), false)
	require.NoError(t, err)
	require.True(t, ok)

	span, ok, err := controller.FrontierDiscoverySpan(
		ctx, ChainPoint{Height: 0, Hash: testHash(100)}, 20,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.EqualValues(t, 5, span.StartHeight)
	require.Equal(t, testHash(105), span.StartHash)
	require.EqualValues(t, 10, span.StopHeight)
	require.Equal(t, Hash{}, span.StopHash)
}

// TestControllerFrontierDiscoveryDoneAtBestHeight checks that a confirmed
// anchor at the best height ends frontier discovery. Skipping it used to
// re-request the final span forever, which kept every peer busy with
// discovery and starved queued gap ranges below the staged frontier.
func TestControllerFrontierDiscoveryDoneAtBestHeight(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	cfg := DefaultConfig()
	cfg.MaxRangeHeaders = 5

	manager := NewManager(
		NewHeaderSyncFSM(0, testHash(100), cfg),
	)
	manager.Start(ctx)
	defer manager.Stop()

	controller := NewController(manager, NewSession(), cfg)
	for _, height := range []uint32{5, 10} {
		for i := 0; i < 2; i++ {
			_, ok, err := manager.AddAnchor(
				ctx, height, testHash(100+byte(height)), false,
			)
			require.NoError(t, err)
			require.True(t, ok)
		}
	}

	_, ok, err := controller.FrontierDiscoverySpan(
		ctx, ChainPoint{Height: 0, Hash: testHash(100)}, 10,
	)
	require.NoError(t, err)
	require.False(t, ok, "discovery requested past a confirmed best "+
		"height anchor")
}

func TestControllerPlanFrontierRangesFillsGapBeforeStagedRanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	manager := NewManager(newTestFSM())
	manager.Start(ctx)
	defer manager.Stop()

	addManagerAnchor(t, ctx, manager, 20, 120)
	addManagerAnchor(t, ctx, manager, 30, 130)
	_, ok, err := manager.StageDiscoveredRange(
		ctx, 1, "peer-a", 20, 30, time.Now(),
	)
	require.NoError(t, err)
	require.True(t, ok)

	session := NewSession()
	session.SetNextRangeID(2)
	controller := NewController(manager, session, DefaultConfig())
	plan, err := controller.PlanFrontierRanges(
		ctx, ChainPoint{Height: 10, Hash: testHash(110)}, 30,
	)
	require.NoError(t, err)
	require.Len(t, plan.Ranges, 1)
	require.EqualValues(t, 10, plan.Ranges[0].StartHeight)
	require.EqualValues(t, 20, plan.Ranges[0].StopHeight)
	require.EqualValues(t, 3, session.NextRangeID())

	commit, err := manager.CommitReadyRanges(ctx)
	require.NoError(t, err)
	require.Empty(t, commit.Committed)
	require.EqualValues(t, 10, commit.TipHeight)
}

func TestControllerFrontierLookaheadSpan(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxRangeHeaders = 5

	controller := NewController(nil, NewSession(), cfg)
	span, ok := controller.FrontierLookaheadSpan(
		ChainPoint{
			Height: 10,
			Hash:   testHash(110),
		},
		20,
	)
	require.True(t, ok)
	require.EqualValues(t, 10, span.StartHeight)
	require.Equal(t, testHash(110), span.StartHash)
	require.EqualValues(t, 15, span.StopHeight)
	require.Equal(t, Hash{}, span.StopHash)

	span, ok = controller.FrontierLookaheadSpan(
		ChainPoint{
			Height: 15,
			Hash:   testHash(115),
		},
		18,
	)
	require.True(t, ok)
	require.EqualValues(t, 15, span.StartHeight)
	require.EqualValues(t, 18, span.StopHeight)

	_, ok = controller.FrontierLookaheadSpan(
		ChainPoint{
			Height: 18,
			Hash:   testHash(118),
		},
		18,
	)
	require.False(t, ok)
}

func TestControllerPlanAnchorRequestsFiltersPeers(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AnchorConfirmationsRequired = 2

	session := NewSession()
	session.TrackAnchor("active", AnchorRequest{
		StartHeight: 0,
		StartHash:   testHash(100),
		StopHeight:  10,
		StopHash:    testHash(110),
	})
	session.TrackRange("busy", RangeRequest{
		Assignment: RangeAssignment{RangeID: 1},
	})

	controller := NewController(nil, session, cfg)
	plan := controller.PlanAnchorRequests(
		AnchorRequest{
			StartHeight: 0,
			StartHash:   testHash(100),
			StopHeight:  10,
			StopHash:    testHash(110),
		},
		[]PeerCandidate{
			{ID: "short", Height: 9},
			{ID: "excluded", Height: 10},
			{ID: "busy", Height: 10},
			{ID: "next", Height: 10},
			{ID: "extra", Height: 10},
		},
		"excluded",
	)

	require.Equal(t, 1, plan.ActivePeers)
	require.Equal(t, 2, plan.EligiblePeers)
	require.Equal(t, 2, plan.RequiredPeers)
	require.Len(t, plan.Peers, 1)
	require.Equal(t, "extra", plan.Peers[0].ID)
	require.True(t, plan.Active())
}

func TestControllerPlanAnchorRequestsStartsPartialDiscovery(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AnchorConfirmationsRequired = 2

	controller := NewController(nil, NewSession(), cfg)
	plan := controller.PlanAnchorRequests(
		AnchorRequest{
			StartHeight: 0,
			StartHash:   testHash(100),
			StopHeight:  10,
			StopHash:    testHash(110),
		},
		[]PeerCandidate{
			{ID: "only-peer", Height: 10},
		},
	)

	require.Equal(t, 1, plan.EligiblePeers)
	require.Equal(t, 2, plan.RequiredPeers)
	require.True(t, plan.Deferred)
	require.Len(t, plan.Peers, 1)
	require.Equal(t, "only-peer", plan.Peers[0].ID)
	require.True(t, plan.Active())
}

func TestControllerPlanAnchorRequestsHedgesBeyondConfirmationCount(
	t *testing.T,
) {

	cfg := DefaultConfig()
	cfg.AnchorConfirmationsRequired = 1
	cfg.AnchorRequestFanout = 3

	controller := NewController(nil, NewSession(), cfg)
	plan := controller.PlanAnchorRequests(
		AnchorRequest{
			StartHeight: 0,
			StartHash:   testHash(100),
			StopHeight:  10,
			StopHash:    testHash(110),
		},
		[]PeerCandidate{
			{ID: "peer-1", Height: 10},
			{ID: "peer-2", Height: 10},
			{ID: "peer-3", Height: 10},
			{ID: "peer-4", Height: 10},
		},
	)

	require.Equal(t, 4, plan.EligiblePeers)
	require.Equal(t, 1, plan.RequiredPeers)
	require.Len(t, plan.Peers, 3)
	require.Equal(t, "peer-1", plan.Peers[0].ID)
	require.Equal(t, "peer-2", plan.Peers[1].ID)
	require.Equal(t, "peer-3", plan.Peers[2].ID)
}

func TestControllerPlanAnchorRequestsSortsByRankAndRTT(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AnchorConfirmationsRequired = 1
	cfg.AnchorRequestFanout = 3

	controller := NewController(nil, NewSession(), cfg)
	plan := controller.PlanAnchorRequests(
		AnchorRequest{
			StartHeight: 0,
			StartHash:   testHash(100),
			StopHeight:  10,
			StopHash:    testHash(110),
		},
		[]PeerCandidate{
			{
				ID:     "unknown-rtt",
				Height: 10,
				Rank:   0,
			},
			{
				ID:     "low-rank",
				Height: 10,
				Rank:   -1,
				RTT:    300 * time.Millisecond,
			},
			{
				ID:     "fast",
				Height: 10,
				Rank:   0,
				RTT:    50 * time.Millisecond,
			},
			{
				ID:     "slow",
				Height: 10,
				Rank:   0,
				RTT:    250 * time.Millisecond,
			},
		},
	)

	require.Len(t, plan.Peers, 3)
	require.Equal(t, "low-rank", plan.Peers[0].ID)
	require.Equal(t, "fast", plan.Peers[1].ID)
	require.Equal(t, "slow", plan.Peers[2].ID)
}

func TestControllerFinishAnchorHeadersConfirmsDiscovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	cfg := DefaultConfig()
	cfg.AnchorConfirmationsRequired = 2

	start := testHash(100)
	headers := makeTestHeaders(start, 2)
	request := AnchorRequest{
		StartHeight: 0,
		StartHash:   start,
		StopHeight:  10,
		StopHash:    testHash(110),
	}

	manager := NewManager(NewHeaderSyncFSM(0, start, cfg))
	manager.Start(ctx)
	defer manager.Stop()
	_, ok, err := manager.AddAnchor(ctx, 0, start, true)
	require.NoError(t, err)
	require.True(t, ok)

	session := NewSession()
	session.TrackAnchor("peer-a", request)
	controller := NewController(manager, session, cfg)

	result, ok, err := controller.FinishAnchorHeaders(
		ctx, "peer-a", headers, DefaultMaxRangeHeaders,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, result.Rejected)
	require.False(t, result.Response.Trusted)
	require.False(t, result.Confirmed)
	require.EqualValues(t, 2, result.Response.Height)
	require.Equal(t, headers[1].BlockHash(), result.Response.Hash)
	require.False(t, session.AnchorActive("peer-a"))

	session.TrackAnchor("peer-b", request)
	result, ok, err = controller.FinishAnchorHeaders(
		ctx, "peer-b", headers, DefaultMaxRangeHeaders,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, result.Rejected)
	require.True(t, result.Confirmed)
	require.Equal(t, 2, result.Anchor.Confirmations)
	require.True(t, result.Staged)
	require.EqualValues(t, 1, result.Range.ID)
	require.EqualValues(t, 0, result.Range.StartHeight)
	require.EqualValues(t, 2, result.Range.StopHeight)
	require.Equal(t, RangeStaged, result.Range.State)
}

func TestControllerFinishAnchorHeadersRejectsInvalidResponse(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	start := testHash(100)
	manager := NewManager(newTestFSM())
	manager.Start(ctx)
	defer manager.Stop()

	session := NewSession()
	session.TrackAnchor("peer-a", AnchorRequest{
		StartHeight: 0,
		StartHash:   start,
		StopHeight:  10,
		StopHash:    testHash(110),
	})
	controller := NewController(manager, session, DefaultConfig())

	_, ok, err := controller.FinishAnchorHeaders(
		ctx, "peer-a", makeTestHeaders(testHash(101), 1),
		DefaultMaxRangeHeaders,
	)
	require.NoError(t, err)
	require.False(t, ok)
	require.True(t, session.AnchorActive("peer-a"),
		"unmatched reply consumed a newer discovery request")

	// An empty reply carries no claim and has no identity, so it neither
	// matches nor consumes the request.
	_, ok, err = controller.FinishAnchorHeaders(
		ctx, "peer-a", nil, DefaultMaxRangeHeaders,
	)
	require.NoError(t, err)
	require.False(t, ok)
	require.True(t, session.AnchorActive("peer-a"),
		"empty reply consumed a discovery request")

	// A disconnected chain from the right start is still the peer's fault.
	headers := makeTestHeaders(start, 2)
	headers[1].PrevBlock = testHash(200)
	result, ok, err := controller.FinishAnchorHeaders(
		ctx, "peer-a", headers, DefaultMaxRangeHeaders,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, result.Rejected)
	require.ErrorIs(t, result.Err, ErrRangeDisconnected)
	require.Contains(t, result.Reason, ErrRangeDisconnected.Error())
	require.False(t, session.AnchorActive("peer-a"))
}

func TestControllerAssignQueuedRangesHonorsControllerLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	manager := NewManager(newTestFSM())
	manager.Start(ctx)
	defer manager.Stop()

	addManagerAnchor(t, ctx, manager, 0, 100)
	addManagerAnchor(t, ctx, manager, 10, 110)
	addManagerAnchor(t, ctx, manager, 20, 120)
	addManagerAnchor(t, ctx, manager, 30, 130)
	require.NoError(t, manager.AddPeer(ctx, PeerSnapshot{
		ID:    "peer",
		State: PeerReady,
	}))
	mustManagerPlan(t, ctx, manager, 1, 0, 10)
	mustManagerPlan(t, ctx, manager, 2, 10, 20)
	mustManagerPlan(t, ctx, manager, 3, 20, 30)

	cfg := DefaultConfig()
	cfg.MaxPeerOutstandingRanges = 2
	controller := NewController(manager, NewSession(), cfg)

	assignments, err := controller.AssignQueuedRanges(ctx, 1)
	require.NoError(t, err)
	require.Len(t, assignments, 2)
	require.EqualValues(t, 1, assignments[0].RangeID)
	require.EqualValues(t, 2, assignments[1].RangeID)
}

func TestControllerCommitReadyPrunesObsoleteAnchors(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	manager := NewManager(newTestFSM())
	manager.Start(ctx)
	defer manager.Stop()

	addManagerAnchor(t, ctx, manager, 0, 100)
	addManagerAnchor(t, ctx, manager, 10, 110)
	require.NoError(t, manager.AddPeer(ctx, PeerSnapshot{
		ID:    "peer",
		State: PeerReady,
	}))
	mustManagerPlan(t, ctx, manager, 1, 0, 10)
	_, ok, err := manager.AssignNextQueuedRange(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	assignment, ok, err := manager.StartPeerRange(ctx, "peer")
	require.NoError(t, err)
	require.True(t, ok)
	_, err = manager.CompleteRange(
		ctx, "peer", assignment.RangeID, assignment.LeaseEpoch, true,
		time.Now(),
	)
	require.NoError(t, err)

	session := NewSession()
	session.TrackAnchor("obsolete", AnchorRequest{
		StartHeight: 0,
		StartHash:   testHash(100),
		StopHeight:  10,
		StopHash:    testHash(110),
	})
	session.TrackAnchor("future", AnchorRequest{
		StartHeight: 10,
		StartHash:   testHash(110),
		StopHeight:  20,
		StopHash:    testHash(120),
	})

	controller := NewController(manager, session, DefaultConfig())
	result, err := controller.CommitReadyRanges(ctx)
	require.NoError(t, err)
	require.Equal(t, []RangeID{1}, result.Commit.Committed)
	require.EqualValues(t, 10, result.Commit.TipHeight)
	require.Equal(t, 1, result.PrunedAnchors)
	require.False(t, session.AnchorActive("obsolete"))
	require.True(t, session.AnchorActive("future"))
}

func TestControllerReplanRangeAllocatesSessionID(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	manager := NewManager(newTestFSM())
	manager.Start(ctx)
	defer manager.Stop()

	addManagerAnchor(t, ctx, manager, 0, 100)
	addManagerAnchor(t, ctx, manager, 10, 110)
	require.NoError(t, manager.AddPeer(ctx, PeerSnapshot{
		ID:    "peer",
		State: PeerReady,
	}))
	mustManagerPlan(t, ctx, manager, 1, 0, 10)
	_, ok, err := manager.AssignNextQueuedRange(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	assignment, ok, err := manager.StartPeerRange(ctx, "peer")
	require.NoError(t, err)
	require.True(t, ok)
	_, err = manager.CompleteRange(
		ctx, "peer", assignment.RangeID, assignment.LeaseEpoch, false,
		time.Now(),
	)
	require.NoError(t, err)

	failedRange, ok, err := manager.SnapshotRange(ctx, 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, RangeFailed, failedRange.State)

	session := NewSession()
	session.SetNextRangeID(2)
	controller := NewController(manager, session, DefaultConfig())
	result, err := controller.ReplanRange(ctx, failedRange)
	require.NoError(t, err)
	require.True(t, result.OK)
	require.EqualValues(t, 2, result.ID)
	require.EqualValues(t, 3, session.NextRangeID())
}

// TestControllerDropRevokedRanges checks that only the range requests whose
// lease the FSM revoked are dropped and left stale. A rewind to the committed
// tip itself revokes nothing, so every request stays in flight; dropping them
// by height left their ranges active with nothing requested.
func TestControllerDropRevokedRanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	manager := NewManager(newTestFSM())
	manager.Start(ctx)
	defer manager.Stop()

	addManagerAnchor(t, ctx, manager, 0, 100)
	addManagerAnchor(t, ctx, manager, 10, 110)
	addManagerAnchor(t, ctx, manager, 20, 120)
	for _, peer := range []string{"a", "b"} {
		require.NoError(t, manager.AddPeer(ctx, PeerSnapshot{
			ID:    peer,
			State: PeerReady,
		}))
	}
	mustManagerPlan(t, ctx, manager, 1, 0, 10)
	mustManagerPlan(t, ctx, manager, 2, 10, 20)

	session := NewSession()
	for range 2 {
		_, ok, err := manager.AssignNextQueuedRange(ctx)
		require.NoError(t, err)
		require.True(t, ok)
	}
	for _, peer := range []string{"a", "b"} {
		assignment, ok, err := manager.StartPeerRange(ctx, peer)
		require.NoError(t, err)
		require.True(t, ok, peer)
		session.TrackRange(peer, RangeRequest{Assignment: assignment})
	}

	controller := NewController(manager, session, DefaultConfig())
	staleUntil := time.Now().Add(time.Minute)

	// Rewinding to the committed tip revokes no lease.
	require.NoError(t, controller.AdvanceCommittedTip(ctx, ChainPoint{
		Height: 0, Hash: testHash(100),
	}))
	dropped, err := controller.DropRevokedRanges(ctx, staleUntil)
	require.NoError(t, err)
	require.Zero(t, dropped)
	require.Equal(t, 2, session.ActiveRangeCount())

	// Replacing the committed tip revokes every lease above it.
	require.NoError(t, controller.AdvanceCommittedTip(ctx, ChainPoint{
		Height: 0, Hash: testHash(200),
	}))
	dropped, err = controller.DropRevokedRanges(ctx, staleUntil)
	require.NoError(t, err)
	require.Equal(t, 2, dropped)
	require.Zero(t, session.ActiveRangeCount())
	for _, peer := range []string{"a", "b"} {
		stale, ok := session.PopStale(peer)
		require.True(t, ok, peer)
		require.Equal(t, staleUntil, stale.ExpiresAt)
	}
}
