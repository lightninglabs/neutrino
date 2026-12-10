package headersync

// This file holds the follow-up to an anchor discovery reply: what the node
// discovers, plans and commits once a peer has named a boundary, and what it
// does when the reply is stale, rejected, or contradicts a recorded anchor.

import (
	"context"
	"errors"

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
		// A reply that attaches below our durable tip means the tip
		// is not on the peer's chain. Discovery can never match such
		// a reply, so hand it to the serial path, which validates the
		// fork and lets the chain store reorg on greater work.
		if d.anchorReplyForks(peerID, headers) {
			return d.followAnchorFork(peerID, headers), true
		}

		// Keep unmatched replies out of the compatibility path while
		// discovery waits for a different locator response.
		return effects, d.session.AnchorActive(peerID)
	}

	request := finished.Request
	if finished.Rejected {
		if errors.Is(finished.Err, ErrRangeStartMismatch) {
			log.Infof("headersync stale_anchor_mismatch peer=%s "+
				"start_height=%d stop_height=%d reason=%s",
				peerID, request.StartHeight, request.StopHeight,
				finished.Reason)

			effects = append(effects, d.waitForAnchor(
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
			pipeEffects, round := d.pipelineFrontier(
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
			spanEffects, _ := d.continueAnchorSpan(view, finished)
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
		spanEffects, _ := d.continueAnchorSpan(view, event.Finished)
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
		effects = append(effects, d.waitForAnchor(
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

	effects = append(effects, d.finishAnchorPlan(
		view, finished, planned,
	)...)

	return effects
}

// handleAnchorPlanned carries on once the planned ranges are dispatched.
func (d *Driver) handleAnchorPlanned(event anchorPlanned,
	view View) []DriverEffect {

	var effects []DriverEffect

	effects = append(effects, d.finishAnchorPlan(
		view, event.Finished, event.Planned,
	)...)

	return effects
}

// finishAnchorPlan keeps discovering the rest of the span, or starts over
// when the anchor finished the span and nothing is in flight.
func (d *Driver) finishAnchorPlan(view View, finished AnchorHeadersResult,
	planned int) []DriverEffect {

	var effects []DriverEffect

	spanEffects, more := d.continueAnchorSpan(view, finished)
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
func (d *Driver) continueAnchorSpan(view View,
	finished AnchorHeadersResult) ([]DriverEffect, bool) {

	var effects []DriverEffect

	request := finished.Request
	response := finished.Response
	if response.Height >= request.StopHeight {
		return effects, false
	}

	effects = append(effects, d.waitForAnchor(
		view, request, response.Height, response.Hash, "",
	)...)

	return effects, true
}

// waitForAnchor discovers the rest of the span from the start, leaving the
// excluded peer out of the round.
func (d *Driver) waitForAnchor(view View, request AnchorRequest,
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

	discoverEffects, round := d.discoverFrom(span, view.Peers, excluded)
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
		view, request, []string{peerID},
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

	rejected := d.rejectUntrustedAnchor(
		ctx, "anchor_rejected_by_conflict", anchor.Height, anchor.Hash,
		d.cfg.RequestTimeout(),
	)
	if !rejected {
		if !d.session.HasActiveWork() {
			effects = append(effects, then(Continue{}))
		}

		return effects
	}

	effects = append(effects, d.replanAnchor(view, request, nil)...)

	return effects
}

// replanAnchor discovers the span of a rejected anchor reply again, leaving
// the excluded peers out of the new round, and falls back to the regular sync
// start when no other peer can answer.
func (d *Driver) replanAnchor(view View, request AnchorRequest,
	excluded []string) []DriverEffect {

	var effects []DriverEffect

	discoverEffects, round := d.discoverFrom(
		request, view.Peers, excluded,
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

// anchorReplyForks reports whether an unmatched reply to the peer's discovery
// request shows that our durable tip is not on the peer's chain. That is the
// case when the request started at the durable tip, and the first header of
// the reply we do not know builds on a header we store below that tip.
func (d *Driver) anchorReplyForks(peerID string,
	headers []*wire.BlockHeader) bool {

	startHash, ok := d.session.AnchorStartHash(peerID)
	if !ok || len(headers) == 0 || !HeadersConnected(headers) {
		return false
	}

	// Only a request anchored at the durable tip can be answered by a
	// fork of it. A lookahead request starts above the durable tip, and
	// an unmatched reply to it says nothing about the tip.
	tipHeader, tipHeight, err := d.tip.StoreTip()
	if err != nil || tipHeader.BlockHash() != startHash {
		return false
	}

	for _, header := range headers {
		hash := header.BlockHash()
		if _, _, err := d.tip.FetchHeader(&hash); err == nil {
			continue
		}

		// This is the first header we do not know. It is a fork of
		// our chain only if its parent is stored below the tip.
		_, parentHeight, err := d.tip.FetchHeader(&header.PrevBlock)
		if err != nil {
			return false
		}

		return header.PrevBlock != startHash && parentHeight < tipHeight
	}

	return false
}

// followAnchorFork takes the reply as the answer to the peer's discovery
// request, and passes it to the serial path as a fork to judge. The serial
// path checks the branch and its checkpoints, and the chain store only
// switches to it if it has more work. The requests of the other peers stay in
// flight, and the sender only becomes the sync peer if its branch wins.
func (d *Driver) followAnchorFork(peerID string,
	headers []*wire.BlockHeader) []DriverEffect {

	request, _ := d.session.FinishAnchor(peerID)

	log.Infof("headersync anchor_reply_forks peer=%s start_height=%d "+
		"header_count=%d: durable tip %s is not on the peer's chain, "+
		"judging the fork on the serial path", peerID,
		request.StartHeight, len(headers), request.StartHash)

	return d.handleTipHeaders(TipHeaders{
		PeerID:       peerID,
		Headers:      headers,
		answersProbe: true,
	})
}
