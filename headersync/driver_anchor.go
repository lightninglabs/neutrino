package headersync

// This file holds the follow-up to an anchor discovery reply: what the node
// discovers, plans and commits once a peer has named a boundary, and what it
// does when the reply is stale, rejected, or contradicts a recorded anchor.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/btcsuite/btcd/wire/v2"
)

// DropCandidate asks the executor to drop a peer from the sync candidates
// without disconnecting it.
type DropCandidate struct {
	// PeerID is the address of the peer.
	PeerID string
}

func (DropCandidate) driverEffect() {}

// anchorPipelined follows the frontier discovery that an anchor reply
// overlapped with its commit, once its requests are written.
type anchorPipelined struct {
	PeerID   string
	Finished AnchorHeadersResult
	Round    DiscoveryOutcome
}

func (anchorPipelined) driverEvent() {}

// anchorPlanned follows the dispatch of the ranges an anchor reply planned.
type anchorPlanned struct {
	PeerID   string
	Finished AnchorHeadersResult
	Planned  int
}

func (anchorPlanned) driverEvent() {}

// anchorWaiting follows a discovery round that continues a span, once its
// requests are written.
type anchorWaiting struct {
	Round    DiscoveryOutcome
	Span     AnchorRequest
	Excluded string
}

func (anchorWaiting) driverEvent() {}

// anchorReplanned follows the discovery round that replaces a rejected anchor
// reply, once its requests are written.
type anchorReplanned struct {
	Round DiscoveryOutcome
}

func (anchorReplanned) driverEvent() {}

// handleAnchorHeaders finishes the anchor request a headers message answers
// and carries on from what the reply named. It reports whether the message
// was for anchor discovery.
func (d *Driver) handleAnchorHeaders(ctx context.Context, view View,
	peerID string, headers []*wire.BlockHeader) ([]DriverEffect, bool) {

	var effects []DriverEffect

	finished, ok, err := d.runtime.controller.FinishAnchorHeaders(
		ctx, peerID, headers, DefaultMaxRangeHeaders,
	)

	// Check the error before the match flag, so a manager failure is never
	// mistaken for an unmatched reply. The request is already finished, so
	// keep sync moving: otherwise nothing is in flight and nothing ever
	// schedules the next request.
	if err != nil {
		log.Warnf("headersync unable to add discovered anchor "+
			"peer=%s "+
			"height=%d hash=%s: %v", peerID,
			finished.Response.Height, finished.Response.Hash, err)

		// The reply is consumed, so keep sync moving.
		effects = append(effects, ScheduleCommitRetry{})
		effects = append(effects, then(Continue{}))

		return effects, true
	}
	if !ok {
		request, active := d.session.ActiveAnchor(peerID)
		if !active {
			return effects, false
		}

		return d.handleUnmatchedAnchor(
			ctx, view, peerID, request, headers,
		), true
	}

	request := finished.Request
	if finished.Rejected {
		if errors.Is(finished.Err, ErrRangeStartMismatch) {
			log.Infof("headersync stale_anchor_mismatch peer=%s "+
				"start_height=%d stop_height=%d reason=%s",
				peerID, request.StartHeight, request.StopHeight,
				finished.Reason)

			effects = append(effects, d.waitForAnchor(ctx,
				view, request, request.StartHeight,
				request.StartHash, "",
			)...)

			return effects, true
		}

		if finished.Conflict {
			effects = append(effects, d.conflictAnchor(
				ctx, view, peerID, request, finished.Anchor,
			)...)

			return effects, true
		}

		effects = append(effects, d.rejectAnchor(
			ctx, view, peerID, request, finished.Reason,
		)...)

		return effects, true
	}

	_, tipHeight, tipErr := d.tip.StoreTip()
	if tipErr != nil {
		log.Warnf("headersync unable to check tip for anchor "+
			"response "+
			"peer=%s start_height=%d stop_height=%d: %v", peerID,
			request.StartHeight, request.StopHeight, tipErr)
	} else if !finished.Staged && finished.Response.Height <= tipHeight {
		pruned := d.session.PruneAnchorsAtOrBefore(tipHeight)
		log.Infof("headersync stale_anchor_completion peer=%s "+
			"start_height=%d response_height=%d stop_height=%d "+
			"tip_height=%d pruned_anchors=%d", peerID,
			request.StartHeight, finished.Response.Height,
			request.StopHeight, tipHeight, pruned)

		if !d.session.HasActiveWork() {
			effects = append(effects, then(Continue{}))
		}

		return effects, true
	}

	log.Infof("headersync anchor_discovered peer=%s height=%d hash=%s "+
		"trusted=%v confirmations=%d confirmed=%v start_height=%d "+
		"stop_height=%d", peerID, finished.Response.Height,
		finished.Response.Hash, finished.Anchor.Trusted,
		finished.Anchor.Confirmations, finished.Confirmed,
		request.StartHeight, request.StopHeight)

	// The reply proves the peer holds the chain up to the anchor, which
	// may be past the height it advertised when it connected: a peer that
	// is itself still syncing announces nothing as it catches up. Raise
	// its height, so the next plan aims at what the peer can serve rather
	// than asking again for a span the reply already went past.
	effects = append(effects, UpdatePeerHeight{
		PeerID: peerID,
		Height: int32(finished.Response.Height),
	})

	if finished.Staged {
		d.session.StageRange(finished.Range.ID, headers, peerID)
		log.Infof("headersync range_staged_from_anchor peer=%s "+
			"range_id=%d start_height=%d stop_height=%d "+
			"header_count=%d", peerID, finished.Range.ID,
			finished.Range.StartHeight, finished.Range.StopHeight,
			len(headers))

		commitEffects, submitted, err := d.commitReadyRanges(ctx)
		effects = append(effects, commitEffects...)
		if err != nil {
			log.Warnf("headersync failed to commit anchor-backed "+
				"range_id=%d: %v", finished.Range.ID, err)

			rejectEffects, rejected := d.rejectInvalidCommit(
				ctx, view, err,
			)
			effects = append(effects, rejectEffects...)
			if rejected {
				return effects, true
			}
		}

		// Discover the span above the boundary while the span below
		// it commits, once the chain is past its checkpoints.
		if finished.Confirmed && d.tip.NextCheckpoint() == nil {
			pipeEffects, round := d.pipelineFrontier(ctx,
				view, finished.Response,
			)
			effects = append(effects, pipeEffects...)
			effects = append(effects, then(anchorPipelined{
				PeerID:   peerID,
				Finished: finished,
				Round:    round,
			}))

			return effects, true
		}

		// The commit in flight owns the durable tip, so planning waits
		// for its result and Continue plans once it lands. Discovery of
		// the rest of the span reads no tip, so it goes on now. Waiting
		// for the commit instead leaves the rest of the span to the
		// range planned after it, which is often assigned to a peer
		// whose hedged anchor request for this span is still in
		// flight, and sits there until that request answers or times
		// out.
		if d.commitPending || submitted {
			spanEffects, _ := d.continueAnchorSpan(
				ctx, view, finished,
			)
			effects = append(effects, spanEffects...)

			return effects, true
		}
	}

	effects = append(effects, d.planAfterAnchor(
		ctx, view, peerID, finished,
	)...)

	return effects, true
}

// handleAnchorPipelined notes the overlapped discovery, then plans the ranges
// the anchor made possible. The view is fresh, so it tells whether the commit
// of the staged range is in flight: planning then waits for its result, and
// only the rest of the span is discovered.
func (d *Driver) handleAnchorPipelined(ctx context.Context,
	event anchorPipelined, view View) []DriverEffect {

	var effects []DriverEffect

	if d.discoveryActive(event.Round) {
		log.Debugf("headersync frontier_discovery_overlapped "+
			"range_id=%d stop_height=%d", event.Finished.Range.ID,
			event.Finished.Range.StopHeight)
	}

	if d.commitPending {
		spanEffects, _ := d.continueAnchorSpan(
			ctx, view, event.Finished,
		)
		effects = append(effects, spanEffects...)

		return effects
	}

	effects = append(effects, d.planAfterAnchor(
		ctx, view, event.PeerID, event.Finished,
	)...)

	return effects
}

// planAfterAnchor plans the ranges a confirmed anchor made possible and
// dispatches them, or keeps discovering while the anchor waits for
// confirmation.
func (d *Driver) planAfterAnchor(ctx context.Context, view View, peerID string,
	finished AnchorHeadersResult) []DriverEffect {

	var effects []DriverEffect

	request := finished.Request
	if !finished.Confirmed {
		effects = append(effects, d.waitForAnchor(ctx,
			view, request, request.StartHeight, request.StartHash,
			peerID,
		)...)

		return effects
	}

	planned, err := d.planRanges(ctx, request.StopHeight)
	if err != nil {
		log.Warnf("headersync unable to plan ranges after anchor "+
			"height=%d: %v", finished.Response.Height, err)
	} else if planned > 0 {
		effects = append(effects, then(DispatchWork{}, anchorPlanned{
			PeerID: peerID, Finished: finished, Planned: planned,
		}))

		return effects
	}

	effects = append(effects, d.finishAnchorPlan(ctx,
		view, finished, planned,
	)...)

	return effects
}

// handleAnchorPlanned carries on once the planned ranges are dispatched.
func (d *Driver) handleAnchorPlanned(ctx context.Context,
	event anchorPlanned,
	view View) []DriverEffect {

	var effects []DriverEffect

	effects = append(effects, d.finishAnchorPlan(ctx,
		view, event.Finished, event.Planned,
	)...)

	return effects
}

// finishAnchorPlan keeps discovering the rest of the span, or starts over
// when the anchor finished the span and nothing is in flight.
func (d *Driver) finishAnchorPlan(ctx context.Context, view View,
	finished AnchorHeadersResult,
	planned int) []DriverEffect {

	var effects []DriverEffect

	spanEffects, more := d.continueAnchorSpan(ctx, view, finished)
	effects = append(effects, spanEffects...)
	if more {
		return effects
	}

	if planned == 0 && !d.session.HasActiveWork() {
		effects = append(effects, d.restartSync()...)
	}

	return effects
}

// continueAnchorSpan discovers the rest of the request's span when the reply
// stopped short of it, from the boundary the reply named. It reports whether
// there was anything left to discover.
func (d *Driver) continueAnchorSpan(ctx context.Context, view View,
	finished AnchorHeadersResult) ([]DriverEffect, bool) {

	var effects []DriverEffect

	request := finished.Request
	response := finished.Response
	if response.Height >= request.StopHeight {
		return effects, false
	}

	effects = append(effects, d.waitForAnchor(ctx,
		view, request, response.Height, response.Hash, "",
	)...)

	return effects, true
}

// waitForAnchor discovers the rest of the span from the start, leaving the
// excluded peer out of the round.
func (d *Driver) waitForAnchor(ctx context.Context, view View,
	request AnchorRequest,
	startHeight uint32, startHash Hash,
	excludePeerID string) []DriverEffect {

	var effects []DriverEffect

	span := AnchorRequest{
		StartHeight: startHeight,
		StartHash:   startHash,
		StopHeight:  request.StopHeight,
		StopHash:    request.StopHash,
	}
	var excluded []string
	if excludePeerID != "" {
		excluded = []string{excludePeerID}
	}

	discoverEffects, round := d.discoverFrom(
		ctx, span, view.Peers, excluded,
	)
	effects = append(effects, discoverEffects...)
	effects = append(effects, then(anchorWaiting{
		Round: round, Span: span, Excluded: excludePeerID,
	}))

	return effects
}

// handleAnchorWaiting gives the sync peer up when the span has nothing in
// flight. The serial networks start over; the others wait for a peer that
// can answer.
func (d *Driver) handleAnchorWaiting(event anchorWaiting) []DriverEffect {
	var effects []DriverEffect

	if d.discoveryActive(event.Round) {
		return effects
	}

	if d.session.HasActiveWork() {
		return effects
	}

	effects = append(effects, SetSyncPeer{})

	if d.cfg.SerialFallback {
		effects = append(effects, StartSync{})

		return effects
	}

	log.Debugf("headersync anchor_discovery_waiting start_height=%d "+
		"stop_height=%d excluded_peer=%s", event.Span.StartHeight,
		event.Span.StopHeight, event.Excluded)

	return effects
}

// rejectAnchor punishes a peer whose discovery reply was malformed, and
// discovers the span again without it.
func (d *Driver) rejectAnchor(ctx context.Context, view View, peerID string,
	request AnchorRequest, reason string) []DriverEffect {

	var effects []DriverEffect

	log.Warnf("headersync anchor_rejected peer=%s start_height=%d "+
		"stop_height=%d reason=%s", peerID, request.StartHeight,
		request.StopHeight, reason)

	effects = append(effects, d.quarantinePeer(ctx, peerID)...)
	effects = append(effects, DropCandidate{PeerID: peerID})

	effects = append(effects, d.replanAnchor(
		ctx, view, request, []string{peerID},
	)...)

	return effects
}

// conflictAnchor handles a well formed discovery reply that names a different
// boundary than the anchor already recorded at its height. Nothing proves
// which reporter lied, and the earlier one may well be the liar, so neither
// is punished: the reporter is neither quarantined nor held back. The
// recorded anchor is rejected along with the unstaged work built on it, and
// the span is discovered again. Commit-time contextual validation of any
// staged payload finds the liar.
//
// A conflict against a trusted anchor, say a committed boundary after a short
// reorg in frontier mode, rejects nothing and so replans nothing. It is not
// punished either.
//
// A fast liar that always answers first can repeat this under a policy that
// needs two observations, since each round rejects the honest anchor again.
// The production policy needs one, so the first reply for a span is staged
// and committed whatever a later conflict does to the anchor, and the loop
// cannot stall it. We accept the loop for the stricter test-only policy.
func (d *Driver) conflictAnchor(ctx context.Context, view View, peerID string,
	request AnchorRequest, anchor Anchor) []DriverEffect {

	var effects []DriverEffect

	log.Warnf("headersync anchor_conflict peer=%s start_height=%d "+
		"stop_height=%d anchor_height=%d recorded_hash=%s",
		peerID, request.StartHeight, request.StopHeight,
		anchor.Height, anchor.Hash)

	rejected := d.rejectAnchorAndAbove(
		ctx, "anchor_rejected_by_conflict", anchor.Height, anchor.Hash,
		d.cfg.RequestTimeout(),
	)
	if !rejected {
		if !d.session.HasActiveWork() {
			effects = append(effects, then(Continue{}))
		}

		return effects
	}

	effects = append(effects, d.replanAnchor(ctx, view, request, nil)...)

	return effects
}

// replanAnchor discovers the span of a rejected anchor reply again, leaving
// the excluded peers out of the new round, and falls back to the regular sync
// start when no other peer can answer.
func (d *Driver) replanAnchor(ctx context.Context, view View,
	request AnchorRequest,
	excluded []string) []DriverEffect {

	var effects []DriverEffect

	discoverEffects, round := d.discoverFrom(
		ctx, request, view.Peers, excluded,
	)
	effects = append(effects, discoverEffects...)
	effects = append(effects, then(anchorReplanned{Round: round}))

	return effects
}

// handleAnchorReplanned starts over when no peer took the span.
func (d *Driver) handleAnchorReplanned(event anchorReplanned) []DriverEffect {
	var effects []DriverEffect

	if d.discoveryActive(event.Round) {
		return effects
	}

	if d.session.ActiveAnchorCount() == 0 {
		effects = append(effects, SetSyncPeer{})
	}

	effects = append(effects, StartSync{})

	return effects
}

// handleUnmatchedAnchor handles a reply to a discovery request that does not
// start at the request's start hash. Requests name the known anchors above
// our tip and then our stored chain in the locator, so a peer that does not
// know the start answers from the newest of those it does know, and where
// that reply lands says why:
//
//   - It leaves our stored chain at or below the tip. Our tip is not on the
//     peer's chain, and no discovery reply from it can ever match. The reply
//     goes to the serial path as a fork to judge, and the chain store reorgs
//     onto it only if it has more work.
//   - It holds a different header than a known anchor at that anchor's
//     height. The peer does not have the anchor, and the request may start
//     at it or above it. As with any conflicting anchor, the untrusted
//     anchor is rejected, along with the anchors discovered above it, and
//     neither side is punished, since nothing proves which one lied. A reply
//     that contradicts a trusted anchor is a lie, and the peer is rejected.
//
// Anything else, such as a late answer to an earlier request, is dropped and
// the request stays tracked, so its timeout moves the work along. An honest
// reply holds only honest headers, so it never contradicts an honest anchor.
func (d *Driver) handleUnmatchedAnchor(ctx context.Context, view View,
	peerID string, request AnchorRequest,
	headers []*wire.BlockHeader) []DriverEffect {

	var effects []DriverEffect

	reply := d.replyAgainstStore(ctx, headers)
	if reply.forks {
		d.session.FinishAnchor(peerID)

		log.Infof("headersync anchor_fork peer=%s start_height=%d "+
			"fork_height=%d tip_height=%d; syncing serially from "+
			"the fork point", peerID, request.StartHeight,
			reply.forkHeight, reply.tipHeight)

		effects = append(effects, d.followFork(peerID, headers)...)
		if !d.session.HasActiveWork() {
			effects = append(effects, then(Continue{}))
		}

		return effects
	}

	anchor, ok := d.contradictedAnchor(ctx, headers, reply)
	if !ok {
		return effects
	}

	d.session.FinishAnchor(peerID)
	if anchor.Trusted {
		effects = append(effects, d.rejectAnchor(
			ctx, view, peerID, request, fmt.Sprintf(
				"contradicts trusted anchor height=%d",
				anchor.Height,
			),
		)...)

		return effects
	}

	log.Warnf("headersync anchor_unknown peer=%s start_height=%d "+
		"anchor_height=%d anchor_hash=%s reply_from=%d", peerID,
		request.StartHeight, anchor.Height, anchor.Hash,
		reply.prevHeight)

	// The span to discover again starts below the rejected anchor, so
	// planning starts over rather than replanning this request. Requests
	// still in flight from the same anchors land here too, and the last
	// one to finish moves sync along.
	d.rejectAnchorsFrom(
		ctx, "anchor_rejected_unknown", anchor.Height,
		d.cfg.RequestTimeout(),
	)
	if !d.session.HasActiveWork() {
		effects = append(effects, then(Continue{}))
	}

	return effects
}

// followFork passes a reply that leaves our stored chain to the serial path as
// a fork to judge. The serial path checks the branch and its checkpoints, and
// the chain store switches to it only if it has more work. Requests to other
// peers stay in flight, and the sender becomes the sync peer only if its
// branch wins, in handleReorgCommitted. The caller still moves sync along,
// since a fork that loses leaves nothing in flight. If the fork wins, the
// work planned from the replaced tip is dropped when the reorg commits.
func (d *Driver) followFork(peerID string,
	headers []*wire.BlockHeader) []DriverEffect {

	return d.handleTipHeaders(TipHeaders{
		PeerID:       peerID,
		Headers:      headers,
		answersProbe: true,
	})
}

// contradictedAnchor returns the lowest known anchor above the stored tip that
// headers, placed by reply, hold a different header than at its height.
// Heights at or below the tip are judged against the store, which
// replyAgainstStore already did. Anchors there can be stale: a reorg that
// replaces the tip leaves the orphaned commit boundaries in place, and a late
// honest reply would otherwise read as contradicting them.
func (d *Driver) contradictedAnchor(ctx context.Context,
	headers []*wire.BlockHeader, reply storeRelation) (Anchor, bool) {

	if !reply.connects {
		return Anchor{}, false
	}
	anchors, err := d.runtime.manager.Anchors(ctx)
	if err != nil {
		return Anchor{}, false
	}
	byHeight := make(map[uint32]Anchor, len(anchors))
	for _, anchor := range anchors {
		if !anchor.Rejected {
			byHeight[anchor.Height] = anchor
		}
	}

	height := reply.prevHeight
	for _, header := range headers {
		height++
		if header == nil {
			return Anchor{}, false
		}
		if height <= reply.tipHeight {
			continue
		}
		anchor, ok := byHeight[height]
		if ok && anchor.Hash != header.BlockHash() {
			return anchor, true
		}
	}

	return Anchor{}, false
}

// rejectAnchorsFrom rejects every untrusted anchor at or above height.
// Discovery continues from the highest anchor, so the anchors above a rejected
// one were almost always discovered by building on it, and no honest reply can
// reach them while it is gone. Two short replies from one start can record
// anchors that don't build on each other; rejecting both then costs only
// rediscovery, since rejection punishes no peer.
func (d *Driver) rejectAnchorsFrom(ctx context.Context, tag string,
	height uint32, timeout time.Duration) {

	anchors, err := d.runtime.manager.Anchors(ctx)
	if err != nil {
		log.Warnf("headersync unable to read anchors to reject: %v",
			err)

		return
	}
	for _, anchor := range anchors {
		if anchor.Height < height || anchor.Trusted ||
			anchor.Rejected {

			continue
		}
		d.rejectUntrustedAnchor(
			ctx, tag, anchor.Height, anchor.Hash, timeout,
		)
	}
}

// storeRelation is where a headers reply lands against the stored chain.
type storeRelation struct {
	// connects is set when the first header's parent is stored.
	connects bool

	// prevHeight is the height of that parent.
	prevHeight uint32

	// forks is set when a header at or below the stored tip differs from
	// the stored header at its height.
	forks bool

	// forkHeight is the height of the first such header.
	forkHeight uint32

	// tipHeight is the stored tip height.
	tipHeight uint32
}

// replyAgainstStore places headers against the stored chain and the known
// anchors above it. A reply that cannot be placed, because the store failed
// or its first header's parent is unknown, connects to nothing and forks
// nothing.
func (d *Driver) replyAgainstStore(ctx context.Context,
	headers []*wire.BlockHeader) storeRelation {

	var rel storeRelation
	if len(headers) == 0 || headers[0] == nil {
		return rel
	}

	_, tipHeight, err := d.tip.StoreTip()
	if err != nil {
		return rel
	}
	prevHeight, ok := d.knownHeight(ctx, headers[0].PrevBlock)
	if !ok {
		return rel
	}
	rel.connects = true
	rel.prevHeight = prevHeight
	rel.tipHeight = tipHeight

	height := prevHeight
	for _, header := range headers {
		height++
		if header == nil || height > tipHeight {
			break
		}

		stored, err := d.tip.FetchHeaderByHeight(height)
		if err != nil {
			break
		}
		if stored.BlockHash() != header.BlockHash() {
			rel.forks = true
			rel.forkHeight = height

			break
		}
	}

	return rel
}

// knownHeight returns the height of a stored header or of a known anchor that
// has not been rejected.
func (d *Driver) knownHeight(ctx context.Context, hash Hash) (uint32, bool) {
	if _, height, err := d.tip.FetchHeader(&hash); err == nil {
		return height, true
	}

	anchors, err := d.runtime.manager.Anchors(ctx)
	if err != nil {
		return 0, false
	}
	for _, anchor := range anchors {
		if anchor.Hash == hash && !anchor.Rejected {
			return anchor.Height, true
		}
	}

	return 0, false
}
