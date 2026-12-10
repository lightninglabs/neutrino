package headersync

import (
	"cmp"
	"context"
	"slices"
)

// DiscoveryOutcome is what a discovery round leaves for the follow-up that
// judges it once its requests are written.
type DiscoveryOutcome struct {
	// Settled is set when the round decided the outcome without asking for
	// any request. Active then tells whether discovery is running or
	// waiting on peers that are. Otherwise the effects hold the requests
	// to send, and ActivePeers counts the requests already in flight, so
	// that the follow-up can tell once it knows how many sends succeeded.
	Settled     bool
	Active      bool
	ActivePeers int

	// Span is the span the requests ask about.
	Span AnchorRequest
}

// discoverAnchors plans the discovery of the next checkpoint's anchors in the
// span between the durable tip and the checkpoint.
func (d *Driver) discoverAnchors(ctx context.Context, tip, stop ChainPoint,
	bestHeight uint32,
	peers []PeerCandidate) ([]DriverEffect, DiscoveryOutcome) {

	span, ok, err := d.runtime.controller.AnchorDiscoverySpan(
		ctx, tip, stop, bestHeight,
	)
	if err != nil {
		log.Warnf("headersync unable to plan anchor discovery: %v", err)

		return nil, DiscoveryOutcome{Settled: true}
	}
	if !ok {
		return nil, DiscoveryOutcome{Settled: true}
	}

	return d.discoverFrom(ctx, span, peers, nil)
}

// discoverFrontier plans the discovery of the next boundary above the durable
// tip, once there is no checkpoint left to aim at.
func (d *Driver) discoverFrontier(ctx context.Context, tip ChainPoint,
	bestHeight uint32,
	peers []PeerCandidate) ([]DriverEffect, DiscoveryOutcome) {

	span, ok, err := d.runtime.controller.FrontierDiscoverySpan(
		ctx, tip, bestHeight,
	)
	if err != nil {
		log.Warnf(
			"headersync unable to plan frontier discovery: %v",
			err,
		)

		return nil, DiscoveryOutcome{Settled: true}
	}
	if !ok {
		return nil, DiscoveryOutcome{Settled: true}
	}

	log.Debugf("headersync frontier_discovery_needed height=%d "+
		"target_height=%d start_height=%d stop_height=%d",
		tip.Height, bestHeight, span.StartHeight, span.StopHeight)

	return d.discoverFrom(ctx, span, peers, nil)
}

// pipelineFrontier plans the discovery of the span above a boundary that was
// just learned, overlapping that discovery with the commit of the span below
// it.
func (d *Driver) pipelineFrontier(ctx context.Context, view View,
	after AnchorResponse) ([]DriverEffect, DiscoveryOutcome) {

	bestHeight := view.bestHeight()
	span, ok := d.runtime.controller.FrontierLookaheadSpan(
		ChainPoint{Height: after.Height, Hash: after.Hash}, bestHeight,
	)
	if !ok {
		return nil, DiscoveryOutcome{Settled: true}
	}

	log.Debugf("headersync frontier_discovery_pipelined "+
		"start_height=%d stop_height=%d target_height=%d",
		span.StartHeight, span.StopHeight, bestHeight)

	return d.discoverFrom(ctx, span, view.Peers, nil)
}

// discoverFrom asks every peer the plan selects for the anchor at the end of
// the span, leaving the excluded peers out of the round.
func (d *Driver) discoverFrom(ctx context.Context, span AnchorRequest,
	peers []PeerCandidate,
	excluded []string) ([]DriverEffect, DiscoveryOutcome) {

	var effects []DriverEffect

	plan := d.runtime.controller.PlanAnchorRequests(
		span, peers, excluded...,
	)
	if plan.Deferred && len(plan.Peers) == 0 {
		log.Debugf(
			"headersync anchor_discovery_deferred "+
				"eligible_peers=%d "+
				"active_peers=%d required_peers=%d "+
				"start_height=%d "+
				"stop_height=%d",
			plan.EligiblePeers,
			plan.ActivePeers,
			plan.RequiredPeers,
			span.StartHeight,
			span.StopHeight,
		)

		return effects, DiscoveryOutcome{
			Settled: true,
			Active:  plan.Active(),
		}
	}

	locator := d.anchorLocator(ctx, span.StartHeight)
	for _, peer := range plan.Peers {
		effects = append(effects, SendGetHeaders{
			PeerID:      peer.ID,
			Kind:        RequestAnchor,
			Locator:     locator,
			StartHeight: span.StartHeight,
			StartHash:   span.StartHash,
			StopHeight:  span.StopHeight,
			StopHash:    span.StopHash,
		})
	}

	return effects, DiscoveryOutcome{
		ActivePeers: plan.ActivePeers,
		Span:        span,
	}
}

// maxLocatorAnchors caps the anchors a discovery request names below its
// start.
const maxLocatorAnchors = 8

// anchorLocator returns the hashes of the newest confirmed anchors between the
// tip and height, newest first. A request names them after its start hash,
// so a peer that does not have the start answers from the nearest anchor it
// does have. Its reply then reaches the start height and shows which header
// the peer has there.
//
// Anchors at or below the tip, such as the checkpoints every node seeds, are
// left to the stored chain's locator. Named first, they would draw an answer
// from the last checkpoint to a node whose tip is orphaned, and a reply from
// there never reaches the fork.
func (d *Driver) anchorLocator(ctx context.Context, height uint32) []Hash {
	anchors, err := d.runtime.manager.Anchors(ctx)
	if err != nil {
		return nil
	}

	var tipHeight uint32
	if tip := d.tip.Tip(); tip != nil {
		tipHeight = uint32(tip.Height)
	}

	var below []Anchor
	for _, anchor := range anchors {
		if anchor.Height > tipHeight && anchor.Height < height &&
			!anchor.Rejected {

			below = append(below, anchor)
		}
	}
	slices.SortFunc(below, func(a, b Anchor) int {
		return cmp.Compare(b.Height, a.Height)
	})

	var locator []Hash
	for _, anchor := range below[:min(len(below), maxLocatorAnchors)] {
		locator = append(locator, anchor.Hash)
	}

	return locator
}
