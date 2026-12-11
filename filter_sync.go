package neutrino

// This file holds the filter side of the sync: the cfHeaderSync executor. It
// runs the filtersync.Syncer's effects, the checkpointed and uncheckpointed
// query paths, and the resolution of conflicts between peers. The header side
// lives in the blockmanager*.go files.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/btcsuite/btcd/btcutil/v2/gcs"
	"github.com/btcsuite/btcd/btcutil/v2/gcs/builder"
	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/banman"
	"github.com/lightninglabs/neutrino/chainstore"
	"github.com/lightninglabs/neutrino/chainsync"
	"github.com/lightninglabs/neutrino/filtersync"
	"github.com/lightninglabs/neutrino/headerfs"
	querysyncwm "github.com/lightninglabs/neutrino/querysync/workmanager"
)

// cfHeaderSync is the executor for regular filter header sync. Its loop feeds
// events to a filtersync.Syncer and performs the effects the Syncer returns,
// which include the network rounds that fetch and cross check filter headers.
// It shares nothing with the block header executor except the configuration,
// the chain store client, the tip feed and the quit signals, all of which are
// handed to it at construction.
type cfHeaderSync struct {
	// cfg is the configuration shared with the block manager. It is read on
	// each use because the stores and callbacks it holds can be replaced
	// after construction.
	cfg *blockManagerCfg

	// chainStore is the client for the chain store actor, through which
	// every filter header write is submitted.
	chainStore *chainstore.Client

	// tipFeed holds the block header tip and the filter header tip that the
	// chain store has made visible. It is owned by the block manager, and
	// this executor only waits on it and reads snapshots.
	tipFeed *chainstore.TipFeed

	// headersSynced reports whether the block headers are synced with the
	// connected peers. It is the block manager's BlockHeadersSynced.
	headersSynced func() bool

	// genesisHeader is the filter header of the genesis block. It is the
	// previous header of the first checkpoint interval.
	genesisHeader chainhash.Hash

	// quit is closed on shutdown. The block manager closes it, and this
	// executor only receives from it.
	quit chan struct{}

	// quitCtx is cancelled on shutdown, so a pending chain store request
	// returns at once.
	quitCtx context.Context

	// departed maps each peer that disconnected during an uncheckpointed
	// cfheaders round to when it stops counting toward the quorum. It's
	// cleared on a write and only touched by the filter sync goroutine.
	departed map[string]time.Time

	// lastRound holds the connections of the last round that counted
	// peers for the quorum, the ones we asked and the ones up once it
	// ended, and lastRoundAt when it ended. A write doesn't clear them, so
	// a peer that left after the round that wrote still counts in the
	// next. Only the filter sync goroutine touches them.
	lastRound   []cfHeaderPeer
	lastRoundAt time.Time

	// offChain holds the peers the block handler disconnected for headers
	// that fork below a checkpoint. It's shared with the block handler.
	offChain offChainPeers
}

// offChainPeers records the peers whose headers forked below a checkpoint
// we've synchronized past. Such a peer is on a chain we'll never accept, so it
// can't answer for any block on ours, and its departure or silence says
// nothing about our filter headers. The block handler marks a peer when it
// disconnects it, and the filter sync goroutine reads the marks.
type offChainPeers struct {
	mu    sync.Mutex
	until map[string]time.Time
}

// mark records that the peer at addr was found on a chain the checkpoints
// rule out at now. The mark lasts as long as a departure counts toward the
// quorum, and a peer that comes back on the same chain is marked again when
// it's disconnected again.
func (o *offChainPeers) mark(addr string, now time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.until == nil {
		o.until = make(map[string]time.Time)
	}
	o.until[addr] = now.Add(cfHeaderQuorumHold)
}

// live returns the addresses whose marks haven't expired at now, and drops
// the expired ones. A round filters every list it counts from this one
// snapshot, so a mark that lands mid-count can't apply to one list and not
// another.
func (o *offChainPeers) live(now time.Time) map[string]struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()

	live := make(map[string]struct{}, len(o.until))
	for addr, until := range o.until {
		if !now.Before(until) {
			delete(o.until, addr)
			continue
		}
		live[addr] = struct{}{}
	}

	return live
}

// filterSyncLoop runs regular filter header sync. It must be run as a
// goroutine. It feeds events to a filtersync.Syncer, which decides what to do
// next, and performs the effects the Syncer returns on this goroutine: the
// tip feed waits, the retry delays and the network rounds. The network rounds
// block this goroutine for as long as they take, which is fine because nothing
// else sends to it and the tip feed is level-triggered, so a tip change that
// lands during a round is seen by the next wait.
func (c *cfHeaderSync) filterSyncLoop() {
	defer log.Trace("Committed filter header handler done")

	syncer := filtersync.NewSyncer(filtersync.Config{
		BlockCheckpoints: c.cfg.ChainParams.Checkpoints,
		RetryDelay:       retryTimeout,
	})

	// Each batch of effects ends with one that yields an event, and the
	// Syncer returns no effects once it has stopped, so the loop ends when
	// a batch is empty.
	effects := syncer.Handle(filtersync.Start{Tips: c.tipFeed.Snapshot()})
	for len(effects) > 0 {
		var next []filtersync.Effect
		for _, effect := range effects {
			event := c.runFilterSyncEffect(effect)
			if event == nil {
				continue
			}

			next = syncer.Handle(event)
			break
		}

		effects = next
	}
}

// runFilterSyncEffect performs one effect of the filter sync loop and returns
// the event it yields, or nil for a PollQuit that found the quit channel open.
func (c *cfHeaderSync) runFilterSyncEffect(
	effect filtersync.Effect) filtersync.Event {

	store := c.cfg.RegFilterHeaders

	switch e := effect.(type) {
	case filtersync.WaitForTips:
		tips, ok := c.tipFeed.Wait(
			c.quit, c.filterSyncReady(e.Condition),
		)
		if !ok {
			return filtersync.Quit{}
		}

		return filtersync.TipsChanged{Tips: tips}

	case filtersync.ReadBlockTip:
		lastHeader, lastHeight, err := c.cfg.BlockHeaders.ChainTip()
		if err != nil {
			return filtersync.BlockTipRead{Err: err}
		}

		return filtersync.BlockTipRead{
			Hash:   lastHeader.BlockHash(),
			Height: lastHeight,
			Tips:   c.tipFeed.Snapshot(),
		}

	case filtersync.FetchCheckpoints:
		return filtersync.CheckpointsFetched{
			ByPeer: c.getCheckpts(&e.StopHash, e.FilterType),
		}

	case filtersync.ResolveConflict:
		good, err := c.resolveConflict(
			e.Checkpoints, store, e.FilterType,
		)

		return filtersync.ConflictResolved{Good: good, Err: err}

	case filtersync.FetchCheckpointed:
		err := c.getCheckpointedCFHeaders(e, store)
		if err != nil {
			return filtersync.CheckpointedFetched{Err: err}
		}

		return filtersync.CheckpointedFetched{
			HeadersSynced: c.headersSynced(),
			Tips:          c.tipFeed.Snapshot(),
		}

	case filtersync.FetchUncheckpointed:
		return filtersync.UncheckpointedFetched{
			Err: c.getUncheckpointedCFHeaders(e.FilterType),
		}

	case filtersync.RetryAfter:
		select {
		case <-time.After(e.Delay):
			return filtersync.RetryElapsed{
				Tips: c.tipFeed.Snapshot(),
			}

		case <-c.quit:
			return filtersync.Quit{}
		}

	case filtersync.PollQuit:
		select {
		case <-c.quit:
			return filtersync.Quit{}
		default:
			return nil
		}
	}

	log.Errorf("Filter sync got unknown effect %T", effect)

	return filtersync.Quit{}
}

// filterSyncReady returns the tip feed predicate for a wait condition.
func (c *cfHeaderSync) filterSyncReady(
	cond filtersync.WaitCondition) func(chainstore.Tips) bool {

	if cond == filtersync.WaitTipMismatch {
		return func(tips chainstore.Tips) bool {
			return tips.FilterHash != tips.BlockHash
		}
	}

	return func(tips chainstore.Tips) bool {
		return tips.FilterHeight+wire.CFCheckptInterval <=
			tips.BlockHeight || c.headersSynced()
	}
}

// getUncheckpointedCFHeaders gets the next batch of cfheaders from the
// network, if it can, and resolves any conflicts between them. It then writes
// any verified headers to the store.
func (c *cfHeaderSync) getUncheckpointedCFHeaders(
	fType wire.FilterType) error {

	// Reconcile and capture a consistent filter and block query plan.
	snapshot, err := c.submitCFHeaderReconciliation()
	if err != nil {
		return err
	}
	filterTip := snapshot.FilterTip
	filtHeight := snapshot.FilterHeight
	blockHeight := snapshot.BlockHeight

	// If the block height is somehow before the filter height, then this
	// means that we may still be handling a re-org, so we'll bail our so
	// we can retry after a timeout.
	if blockHeight < filtHeight {
		return fmt.Errorf("reorg in progress, waiting to get "+
			"uncheckpointed cfheaders (block height %d, filter "+
			"height %d", blockHeight, filtHeight)
	}

	// If the heights match, then we're fully synced, so we don't need to
	// do anything from there.
	if blockHeight == filtHeight {
		log.Tracef("cfheaders already caught up to blocks")

		// The owner snapshot already reconciled any durable prefix.
		return nil
	}

	log.Infof("Attempting to fetch set of un-checkpointed filters "+
		"at height=%v, hash=%v", blockHeight, snapshot.BlockHash)

	// Query all peers for the responses. We note who we asked first, so
	// we know who disconnected during the round.
	asked := c.cfg.cfHeaderPeers()
	startHeight := filtHeight + 1
	headers, numHeaders := c.getCFHeadersForAllPeersAt(
		startHeight, fType, snapshot.StopHash, snapshot.StopHeight,
	)
	answered := make(map[string]struct{}, len(headers))
	for peer := range headers {
		answered[peer] = struct{}{}
	}

	// Work out how many agreeing replies we need now, while the set of
	// peers still reflects the round. Nothing checks these headers after
	// we write them, so we only write once a majority of the peers that
	// can answer stand behind them. Otherwise whichever peer answered
	// first would decide our filter tip on its own.
	need := c.quorum(asked, c.cfg.cfHeaderPeers(), answered, time.Now())

	// Ban any peer that responds with the wrong prev filter header, as
	// long as more peers agree with our tip than disagree.
	wrong, err := checkPrevFilterHeaders(headers, filterTip, filtHeight)
	if errors.Is(err, errStoreDisagreesWithPeers) {
		// The Syncer retries this quietly, so say it once here where
		// the user will see it.
		log.Warnf("Uncheckpointed cfheaders fetch: %v", err)
	}
	if err != nil {
		return err
	}
	for _, peer := range wrong {
		err := c.cfg.BanPeer(peer, banman.InvalidFilterHeader)
		if err != nil {
			log.Errorf("Unable to ban peer %v: %v", peer, err)
		}
		delete(headers, peer)
	}

	if len(headers) == 0 {
		return fmt.Errorf("couldn't get cfheaders from peers")
	}

	if err := c.resolveCFHeaderMismatches(
		headers, nil, startHeight, numHeaders, fType,
	); err != nil {
		return err
	}

	// Every reply left now agrees, and we need enough of them.
	if len(headers) < need {
		return fmt.Errorf("only %d peers agree on the cfheaders "+
			"above height %d, need %d", len(headers), filtHeight,
			need)
	}

	// Get the longest filter hash chain and write it to the store.
	key, maxLen := "", 0
	for peer, msg := range headers {
		if len(msg.FilterHashes) > maxLen {
			key, maxLen = peer, len(msg.FilterHashes)
		}
	}

	// We'll now fetch the set of pristine headers from the map. If ALL the
	// peers were banned, then we won't have a set of headers at all. We'll
	// return nil so we can go to the top of the loop and fetch from a new
	// set of peers.
	pristineHeaders, ok := headers[key]
	if !ok {
		return fmt.Errorf("all peers served bogus headers, retrying " +
			"with new set")
	}

	_, _, err = c.submitCFHeaders(
		[]*wire.MsgCFHeaders{pristineHeaders},
	)
	if err == nil {
		clear(c.departed)
	}

	return err
}

// checkpointedCFHeadersQuery holds all information necessary to perform and
// handle a query for checkpointed filter headers.
type checkpointedCFHeadersQuery struct {
	cfSync      *cfHeaderSync
	msgs        []wire.Message
	checkpoints []*chainhash.Hash
	stopHashes  map[chainhash.Hash]uint32
	headerChan  chan *wire.MsgCFHeaders
}

// requests creates the query.Requests for this CF headers query.
func (c *checkpointedCFHeadersQuery) requests() []*querysyncwm.Request {
	reqs := make([]*querysyncwm.Request, len(c.msgs))
	for idx, m := range c.msgs {
		reqs[idx] = &querysyncwm.Request{
			Req:        m,
			HandleResp: c.handleResponse,
		}
	}
	return reqs
}

// handleResponse is the internal response handler used for requests for this
// CFHeaders query.
func (c *checkpointedCFHeadersQuery) handleResponse(req, resp wire.Message,
	peerAddr string) querysyncwm.Progress {

	r, ok := resp.(*wire.MsgCFHeaders)
	if !ok {
		// We are only looking for cfheaders messages.
		return querysyncwm.Progress{
			Finished:   false,
			Progressed: false,
		}
	}

	q, ok := req.(*wire.MsgGetCFHeaders)
	if !ok {
		// We sent a getcfheaders message, so that's what we should be
		// comparing against.
		return querysyncwm.Progress{
			Finished:   false,
			Progressed: false,
		}
	}

	// The response doesn't match the query.
	if q.FilterType != r.FilterType || q.StopHash != r.StopHash {
		return querysyncwm.Progress{
			Finished:   false,
			Progressed: false,
		}
	}

	checkPointIndex, ok := c.stopHashes[r.StopHash]
	if !ok {
		// We never requested a matching stop hash.
		return querysyncwm.Progress{
			Finished:   false,
			Progressed: false,
		}
	}

	// Use either the genesis header or the previous checkpoint index as
	// the previous checkpoint when verifying that the filter headers in
	// the response match up.
	prevCheckpoint := &c.cfSync.genesisHeader
	if checkPointIndex > 0 {
		prevCheckpoint = c.checkpoints[checkPointIndex-1]
	}

	// The index of the next checkpoint will depend on whether the query
	// was able to allocate maxCFCheckptsPerQuery.
	nextCheckPointIndex := checkPointIndex + maxCFCheckptsPerQuery - 1
	if nextCheckPointIndex >= uint32(len(c.checkpoints)) {
		nextCheckPointIndex = uint32(len(c.checkpoints)) - 1
	}
	nextCheckpoint := c.checkpoints[nextCheckPointIndex]

	// The response doesn't match the checkpoint.
	if !filtersync.VerifyCheckpoint(prevCheckpoint, nextCheckpoint, r) {
		log.Warnf("Checkpoints at index %v don't match response!!!",
			checkPointIndex)

		// If the peer gives us a header that doesn't match what we
		// know to be the best checkpoint, then we'll ban the peer so
		// we can re-allocate the query elsewhere.
		err := c.cfSync.cfg.BanPeer(
			peerAddr, banman.InvalidFilterHeaderCheckpoint,
		)
		if err != nil {
			log.Errorf("Unable to ban peer %v: %v", peerAddr, err)
		}

		return querysyncwm.Progress{
			Finished:   false,
			Progressed: false,
		}
	}

	// At this point, the response matches the query, and the relevant
	// checkpoint we got earlier, so we'll deliver the verified headers on
	// the headerChan. We'll also return a Progress indicating the query
	// finished, that the peer looking for the answer to this query can
	// move on to the next query.
	select {
	case c.headerChan <- r:
	case <-c.cfSync.quit:
		return querysyncwm.Progress{
			Finished:   false,
			Progressed: false,
		}
	}

	return querysyncwm.Progress{
		Finished:   true,
		Progressed: true,
	}
}

// getCheckpointedCFHeaders catches a filter header store up with the
// checkpoints we got from the network. It assumes that the filter header store
// matches the checkpoints up to the tip of the store. A store or response
// error is returned rather than panicking, since a transient SQL failure must
// not crash the host process; the caller retries.
//
// The checkpoints were served for the chain that ends at fetch.TipHash, and a
// response that doesn't match them gets its peer banned. So every query must
// stop at a block of that chain: if the tip was replaced, an honest peer
// answers the queries for the new chain with headers that can't match, and
// we'd ban it for that.
func (c *cfHeaderSync) getCheckpointedCFHeaders(
	fetch filtersync.FetchCheckpointed,
	store headerfs.FilterHeaderStore) error {

	checkpoints, fType := fetch.Checkpoints, fetch.FilterType

	// We keep going until we've caught up the filter header store with the
	// latest known checkpoint.
	curHeader, curHeight, err := store.ChainTip()
	if err != nil {
		return fmt.Errorf("failed getting chaintip from filter "+
			"store: %w", err)
	}

	initialFilterHeader := curHeader

	log.Infof("Fetching set of checkpointed cfheaders filters from "+
		"height=%v, hash=%v", curHeight, curHeader)

	// The starting interval is the checkpoint index that we'll be starting
	// from based on our current height in the filter header index.
	startingInterval := curHeight / wire.CFCheckptInterval

	log.Infof("Starting to query for cfheaders from "+
		"checkpoint_interval=%v, checkpoints=%v", startingInterval,
		len(checkpoints))

	// We'll determine how many queries we'll make based on our starting
	// interval and our set of checkpoints. Each query will attempt to
	// fetch maxCFCheckptsPerQuery intervals worth of filter headers. If
	// maxCFCheckptsPerQuery is not a factor of the number of checkpoint
	// intervals to fetch, then an additional query will exist that spans
	// the remaining checkpoint intervals.
	//
	// The checkpoints are meant to cover the store's tip. If they don't,
	// the subtraction below would wrap, so we refuse rather than size the
	// batch from it.
	if uint32(len(checkpoints)) < startingInterval {
		return fmt.Errorf("%d checkpoints don't reach the filter "+
			"header tip at height %d", len(checkpoints), curHeight)
	}
	numCheckpts := uint32(len(checkpoints)) - startingInterval
	numQueries := (numCheckpts + maxCFCheckptsPerQuery - 1) /
		maxCFCheckptsPerQuery
	queryMsgs := make([]wire.Message, 0, numQueries)

	// We'll also create an additional set of maps that we'll use to
	// re-order the responses as we get them in.
	queryResponses := make(map[uint32]*wire.MsgCFHeaders, numQueries)
	stopHashes := make(map[chainhash.Hash]uint32, numQueries)

	// Generate all of the requests we'll be batching and space to store
	// the responses. Also make a map of stophash to index to make it
	// easier to match against incoming responses.
	//
	// TODO(roasbeef): extract to func to test
	currentInterval := startingInterval
	for currentInterval < uint32(len(checkpoints)) {
		// Each checkpoint is spaced wire.CFCheckptInterval after the
		// prior one, so we'll fetch headers in batches using the
		// checkpoints as a guide. Our queries will consist of
		// maxCFCheckptsPerQuery unless we don't have enough
		// checkpoints to do so. In that case, our query will consist
		// of whatever is left.
		startHeightRange :=
			(currentInterval * wire.CFCheckptInterval) + 1

		nextInterval := currentInterval + maxCFCheckptsPerQuery
		if nextInterval > uint32(len(checkpoints)) {
			nextInterval = uint32(len(checkpoints))
		}
		endHeightRange := nextInterval * wire.CFCheckptInterval

		log.Tracef("Checkpointed cfheaders request start_range=%v, "+
			"end_range=%v", startHeightRange, endHeightRange)

		// In order to fetch the range, we'll need the block header for
		// the end of the height range.
		stopHeader, err := c.cfg.BlockHeaders.FetchHeaderByHeight(
			endHeightRange,
		)
		if err != nil {
			return fmt.Errorf("failed getting block header at "+
				"height %v: %w", endHeightRange, err)
		}
		stopHash := stopHeader.BlockHash()

		// Once we have the stop hash, we can construct the query
		// message itself.
		queryMsg := wire.NewMsgGetCFHeaders(
			fType, startHeightRange, &stopHash,
		)

		// We'll mark that the ith interval is queried by this message,
		// and also map the stop hash back to the index of this
		// message.
		queryMsgs = append(queryMsgs, queryMsg)
		stopHashes[stopHash] = currentInterval

		// With the query starting at the current interval constructed,
		// we'll move onto the next one.
		currentInterval = nextInterval
	}

	// With nothing left to fetch, make sure everything durable is
	// published; a failed write may have landed. A read error here is
	// returned so the caller retries.
	batchesCount := len(queryMsgs)
	if batchesCount == 0 {
		_, err := c.submitCFHeaderReconciliation()
		return err
	}

	// The stop hashes were read by height, so they're only on the chain
	// the checkpoints were served for if the pass's tip is still at its
	// height now that we've read them all. A reorg below the tip before
	// or during the reads replaces it. This doesn't catch a reorg that
	// is undone again before this read, which we accept.
	if err := c.checkFetchTip(fetch); err != nil {
		return err
	}

	log.Infof("Attempting to query for %v cfheader batches", batchesCount)

	// We'll track the next interval we expect to receive headers for.
	currentInterval = startingInterval

	// With the set of messages constructed, we'll now request the batch
	// all at once. This message will distributed the header requests
	// amongst all active peers, effectively sharding each query
	// dynamically.
	headerChan := make(chan *wire.MsgCFHeaders, len(queryMsgs))
	q := checkpointedCFHeadersQuery{
		cfSync:      c,
		msgs:        queryMsgs,
		checkpoints: checkpoints,
		stopHashes:  stopHashes,
		headerChan:  headerChan,
	}

	// Hand the queries to the work manager, and consume the verified
	// responses as they come back.
	//
	// A cfheader batch can hold hundreds of sub-requests (one per
	// CFCheckptInterval; growing with chain length), so we bound it on two
	// axes. ProgressTimeout is the primary gate: as long as some peer
	// answers a request within the window the batch keeps running, and we
	// abort if the peer pool goes silent. Timeout is a generous hard
	// ceiling that caps total runtime; without it a single peer trickling
	// one response every (progressTimeout - epsilon) could keep the idle
	// timer alive for hours and amplify a slow-peer attack.
	//
	errChan := c.cfg.QueryDispatcher.Query(
		q.requests(), querysyncwm.Cancel(c.quit),
		querysyncwm.NoRetryMax(),
		querysyncwm.Timeout(
			filtersync.CheckpointedCFHeadersBatchTimeout(
				batchesCount,
			),
		),
		querysyncwm.ProgressTimeout(30*time.Second),
	)

	// Keep waiting for more headers as long as we haven't received an
	// answer for our last checkpoint, and no error is encountered.
	for {
		var r *wire.MsgCFHeaders
		select {
		case r = <-headerChan:
		case err := <-errChan:
			switch {
			case err == querysyncwm.ErrWorkManagerShuttingDown:
				return nil
			case err != nil:
				log.Errorf("Query finished with error before "+
					"all responses received: %v", err)
				return nil
			}

			// The query did finish successfully, but continue to
			// allow picking up the last header sent on the
			// headerChan.
			continue

		case <-c.quit:
			return nil
		}

		checkPointIndex := stopHashes[r.StopHash]

		// Find the first and last height for the blocks represented by
		// this message.
		startHeight := checkPointIndex*wire.CFCheckptInterval + 1
		lastHeight := startHeight + uint32(len(r.FilterHashes)) - 1

		log.Debugf("Got cfheaders from height=%v to "+
			"height=%v, prev_hash=%v", startHeight,
			lastHeight, r.PrevFilterHeader)

		// If this is out of order but not yet written, we can verify
		// that the checkpoints match, and then store them.
		if startHeight > curHeight+1 {
			log.Debugf("Got response for headers at "+
				"height=%v, only at height=%v, stashing",
				startHeight, curHeight)
		}

		// If this is out of order stuff that's already been written,
		// we can ignore it.
		if lastHeight <= curHeight {
			log.Debugf("Received out of order reply "+
				"end_height=%v, already written", lastHeight)
			continue
		}

		// Add the verified response to our cache.
		queryResponses[checkPointIndex] = r

		// Then, we cycle through any cached messages, collecting
		// contiguous responses into bounded write batches. This
		// preserves strict ordered commits while avoiding one sqlite
		// transaction per 2,000-header cfheaders response.
		for {
			writeBatch := make(
				[]*wire.MsgCFHeaders, 0,
				maxCFHeadersMsgsPerWriteBatch,
			)
			adjustedInitialRange := false

			for len(writeBatch) < maxCFHeadersMsgsPerWriteBatch {
				// If we don't yet have the next response, then
				// we'll break out so we can wait for the peers
				// to respond with this message.
				r, ok := queryResponses[currentInterval]
				if !ok {
					break
				}

				// We have another response to write, so delete
				// it from the cache and add it to the batch.
				delete(queryResponses, currentInterval)

				startHeight := currentInterval*
					wire.CFCheckptInterval + 1

				// If this is the very first range we've
				// requested, we may already have a portion of
				// the headers written to disk.
				//
				// TODO(roasbeef): can eventually special case
				// handle this at the top
				if !adjustedInitialRange &&
					bytes.Equal(
						curHeader[:],
						initialFilterHeader[:],
					) {

					// So we'll set the prev header to our
					// best known header, and seek within
					// the header range a bit so we don't
					// write any duplicate headers.
					r.PrevFilterHeader = *curHeader
					offset := curHeight + 1 - startHeight
					if offset > uint32(
						len(r.FilterHashes),
					) {

						return fmt.Errorf(
							"initial "+
								"cfheaders "+
								"offset %d "+
								"exceeds "+
								"response "+
								"size %d",
							offset,
							len(r.FilterHashes),
						)
					}
					r.FilterHashes = r.FilterHashes[offset:]
					startHeight += offset
					adjustedInitialRange = true

					log.Debugf(
						"Using offset %d for initial "+
							"filter header range "+
							"(new prev_hash=%v)",
						offset,
						r.PrevFilterHeader,
					)
				}

				if len(r.FilterHashes) == 0 {
					currentInterval = startHeight /
						wire.CFCheckptInterval
					continue
				}

				writeBatch = append(writeBatch, r)

				lastHeight := startHeight +
					uint32(len(r.FilterHashes)) - 1
				currentInterval = lastHeight /
					wire.CFCheckptInterval
			}

			if len(writeBatch) == 0 {
				break
			}

			log.Debugf("Writing %d cfheaders response(s) at "+
				"height=%v to next checkpoint", len(writeBatch),
				curHeight)

			// As we write the set of headers to disk, we also
			// obtain the hash of the last filter header we've
			// written to disk so we can properly set the
			// PrevFilterHeader field of the next message.
			curHeader, curHeight, err = c.submitCFHeaders(
				writeBatch,
			)
			if err != nil {
				return fmt.Errorf("couldn't write "+
					"cfheaders messages: %w", err)
			}

			// Update the next interval to write to reflect our
			// current height.
			currentInterval = curHeight / wire.CFCheckptInterval
		}

		// If the current interval is beyond our checkpoints, we are
		// done.
		if currentInterval >= uint32(len(checkpoints)) {
			log.Infof("Successfully got filter headers "+
				"for %d checkpoints", len(checkpoints))
			break
		}
	}

	return nil
}

// checkFetchTip returns an error if the block header tip a checkpointed fetch
// was planned against is no longer in the block header store at its height.
func (c *cfHeaderSync) checkFetchTip(fetch filtersync.FetchCheckpointed) error {
	header, err := c.cfg.BlockHeaders.FetchHeaderByHeight(fetch.TipHeight)
	if err != nil {
		return fmt.Errorf("unable to read block header at height %d "+
			"to check the checkpoints' tip: %w", fetch.TipHeight,
			err)
	}
	if header.BlockHash() != fetch.TipHash {
		return fmt.Errorf("block header tip %v at height %d the "+
			"checkpoints were fetched for was replaced by %v",
			fetch.TipHash, fetch.TipHeight, header.BlockHash())
	}

	return nil
}

// submitCFHeaderReconciliation asks the chain store actor to reconcile
// publication and returns a filter query snapshot.
func (c *cfHeaderSync) submitCFHeaderReconciliation() (
	chainstore.FilterSnapshot, error) {

	result := c.chainStore.Ask(c.quitCtx, chainstore.SnapshotRequest{})
	if result.IsErr() {
		return chainstore.FilterSnapshot{}, result.Err()
	}
	reply := result.UnwrapOr(chainstore.Reply{})

	return reply.Filter, reply.Err
}

// submitCFHeaders sends a completed filter batch to the chain store actor,
// which checks it against the block header store and writes it.
func (c *cfHeaderSync) submitCFHeaders(
	msgs []*wire.MsgCFHeaders) (*chainhash.Hash, uint32, error) {

	result := c.chainStore.Ask(
		c.quitCtx, chainstore.FilterCommit{Messages: msgs},
	)
	if result.IsErr() {
		return nil, 0, result.Err()
	}
	reply := result.UnwrapOr(chainstore.Reply{})
	if reply.Err != nil {
		return nil, 0, reply.Err
	}
	hash := reply.Filter.FilterTip

	return &hash, reply.Filter.FilterHeight, nil
}

// errStoreDisagreesWithPeers is returned when every peer serves the same
// filter header, as a checkpoint or as the PrevFilterHeader of a cfheaders
// reply, but the filter header store holds a different one at its height.
var errStoreDisagreesWithPeers = errors.New("filter header store " +
	"disagrees with every peer")

// resolveConflict finds the correct checkpoint information and bans any peers
// giving us incorrect header information. It never changes the store.
//
// If the peers all agree on a checkpoint that the store disagrees with, no
// peer is at fault and no header query can settle it, so it returns
// errStoreDisagreesWithPeers, and the Syncer retries in case a later set of
// peers sides with the store. We don't rewind the store to the peers'
// checkpoints: a filter header only reaches the store once it matched the
// checkpoints or every peer at the time agreed on it, so a store that every
// peer now disagrees with was fed by earlier peers that lied, or a record was
// damaged on disk. A rewind would disconnect and reconnect every block above
// the checkpoint on the word of the current peers alone, which would let an
// eclipse attacker rewrite filter headers we already verified. The error says
// how to recover by hand instead.
func (c *cfHeaderSync) resolveConflict(
	checkpoints map[string][]*chainhash.Hash,
	store headerfs.FilterHeaderStore, fType wire.FilterType) (
	[]*chainhash.Hash, error) {

	// First check the served checkpoints against the hardcoded ones.
	for peer, cp := range checkpoints {
		for i, header := range cp {
			height := uint32((i + 1) * wire.CFCheckptInterval)
			err := chainsync.ValidateCFHeader(
				c.cfg.ChainParams, fType, height, header,
			)
			if err == chainsync.ErrCheckpointMismatch {
				log.Warnf("Banning peer=%v since served "+
					"checkpoints didn't match our "+
					"checkpoint at height %d", peer, height)

				err := c.cfg.BanPeer(
					peer,
					banman.InvalidFilterHeaderCheckpoint,
				)
				if err != nil {
					log.Errorf("Unable to ban peer %v: %v",
						peer, err)
				}
				delete(checkpoints, peer)
				break
			}
			if err != nil {
				return nil, err
			}
		}
	}

	if len(checkpoints) == 0 {
		return nil, fmt.Errorf("no peer is serving good cfheader " +
			"checkpoints")
	}

	// Check if the remaining checkpoints are sane.
	heightDiff, err := filtersync.CheckCFCheckptSanity(checkpoints, store)
	if err != nil {
		return nil, err
	}

	// If we got -1, we have full agreement between all peers and the
	// store.
	if heightDiff == -1 {
		// Take the first peer's checkpoint list and return it.
		for _, checkpts := range checkpoints {
			return checkpts, nil
		}
	}

	log.Warnf(
		"Detected mismatch at index=%v for checkpoints!!!",
		heightDiff,
	)

	if err := storeMismatch(checkpoints, heightDiff, store); err != nil {
		return nil, err
	}

	// Delete any responses that have fewer checkpoints than where we see a
	// mismatch.
	for peer, checkpts := range checkpoints {
		if len(checkpts) < heightDiff {
			delete(checkpoints, peer)
		}
	}

	if len(checkpoints) == 0 {
		return nil, fmt.Errorf("no peer is serving good cfheaders")
	}

	// Now we get all of the mismatched CFHeaders from peers, and check
	// which ones are valid.
	startHeight := uint32(heightDiff) * wire.CFCheckptInterval
	headers, numHeaders, err := c.getCFHeadersForAllPeers(
		startHeight, fType,
	)
	if err != nil {
		return nil, err
	}

	// A peer's cfheaders must reproduce the checkpoints it served. If they
	// don't, the peer contradicted itself, and we ban it before comparing
	// peers with each other. Otherwise it could serve a bad checkpoint
	// with good cfheaders, or a bad PrevFilterHeader, and keep the
	// conflict open without ever being blamed for it. A reply from a peer
	// that served no checkpoints this round can't be held to any, so we
	// leave it out of the comparison.
	for peer, msg := range headers {
		cps, ok := checkpoints[peer]
		if !ok {
			delete(headers, peer)
			continue
		}
		consistent := servesOwnCheckpoints(
			msg, cps, heightDiff, c.genesisHeader,
		)
		if consistent {
			continue
		}

		log.Warnf("Banning peer=%v since its cfheaders don't match "+
			"the checkpoints it served at index %d", peer,
			heightDiff)

		err := c.cfg.BanPeer(peer, banman.InvalidFilterHeaderCheckpoint)
		if err != nil {
			log.Errorf("Unable to ban peer %v: %v", peer, err)
		}
		delete(headers, peer)
		delete(checkpoints, peer)
	}

	// Make sure we're working off the same baseline. Otherwise, we want to
	// go back and get checkpoints again.
	var hash chainhash.Hash
	for _, msg := range headers {
		if hash == zeroHash {
			hash = msg.PrevFilterHeader
		} else if hash != msg.PrevFilterHeader {
			return nil, fmt.Errorf("mismatch between filter " +
				"headers expected to be the same")
		}
	}

	if err := c.resolveCFHeaderMismatches(
		headers, checkpoints, startHeight, numHeaders, fType,
	); err != nil {
		return nil, err
	}

	// Disconnect peers that supplied checkpoints but failed to answer the
	// follow-up header query, without banning them. Their checkpoints stay
	// in the comparison below: a missing answer doesn't show a list to be
	// wrong, so the peers left can't outvote it by default. If it still
	// disagrees with them, we return an error and try again, rather than
	// take the word of whoever stayed.
	for peer := range checkpoints {
		if _, ok := headers[peer]; !ok {
			c.dropUnresponsive(peer)
		}
	}

	// Check sanity again. If every list left agrees, return it. If not,
	// return an error and download checkpoints again.
	heightDiff, err = filtersync.CheckCFCheckptSanity(checkpoints, store)
	if err != nil {
		return nil, err
	}

	// If we got -1, we have full agreement between all peers and the
	// store.
	if heightDiff == -1 {
		// Take the first peer's checkpoint list and return it.
		for _, checkpts := range checkpoints {
			return checkpts, nil
		}
	}

	// The peers left may now all agree, with each other but not with the
	// store.
	if err := storeMismatch(checkpoints, heightDiff, store); err != nil {
		return nil, err
	}

	// Otherwise, return an error and allow the loop which calls this
	// function to call it again with the new set of peers.
	return nil, fmt.Errorf("got mismatched checkpoints")
}

// storeMismatch returns errStoreDisagreesWithPeers if every list that reaches
// index idx holds the same checkpoint there. CheckCFCheckptSanity reports the
// first index where the peers differ from each other or from the store, so
// when they agree with each other at idx, it's the store that differs.
func storeMismatch(checkpoints map[string][]*chainhash.Hash, idx int,
	store headerfs.FilterHeaderStore) error {

	var agreed *chainhash.Hash
	for _, cps := range checkpoints {
		if idx >= len(cps) {
			continue
		}
		if agreed == nil {
			agreed = cps[idx]
			continue
		}
		if *agreed != *cps[idx] {
			return nil
		}
	}
	if agreed == nil {
		return nil
	}

	height := uint32(idx+1) * wire.CFCheckptInterval
	stored, err := store.FetchHeaderByHeight(height)
	if err != nil {
		return err
	}

	return storeMismatchErr(*stored, height, *agreed, len(checkpoints))
}

// storeMismatchErr returns errStoreDisagreesWithPeers for a store that holds
// stored at height, where every one of the peers that answered serves served.
func storeMismatchErr(stored chainhash.Hash, height uint32,
	served chainhash.Hash, peers int) error {

	return fmt.Errorf("%w: the store holds %v at height %d, while %d "+
		"peers serve %v. If this persists with other peers, the "+
		"filter headers were written from peers that lied or were "+
		"damaged on disk: remove the filter header store to sync it "+
		"again", errStoreDisagreesWithPeers, stored, height, peers,
		served)
}

// checkPrevFilterHeaders decides what a set of cfheaders replies that start
// right above our filter tip says about the peers. A reply whose
// PrevFilterHeader isn't our tip only proves the peer wrong if more peers
// agree with our tip than disagree with it: the word of one peer is not enough
// to ban several. If the peers that agree are not the majority, we blame
// nobody and return an error so the caller retries. If none agree, the
// evidence is against our store, not against any peer: when two or more
// replies all agree with each other, we return errStoreDisagreesWithPeers, as
// resolveConflict does for checkpoints, and otherwise a plain error. A single
// reply is not enough to tell the user to remove their store. It returns the
// peers to ban, which is empty unless the peers agreeing with our tip are the
// majority.
func checkPrevFilterHeaders(headers map[string]*wire.MsgCFHeaders,
	filterTip chainhash.Hash, filterHeight uint32) ([]string, error) {

	var (
		wrong    []string
		agreeing int
	)
	for peer, msg := range headers {
		if msg.PrevFilterHeader == filterTip {
			agreeing++
			continue
		}
		wrong = append(wrong, peer)
	}
	if len(wrong) == 0 || agreeing > len(wrong) {
		return wrong, nil
	}
	if agreeing > 0 {
		return nil, fmt.Errorf("%d peers agree with filter tip %v at "+
			"height %d and %d don't, not enough to blame either",
			agreeing, filterTip, filterHeight, len(wrong))
	}

	if len(wrong) == 1 {
		return nil, fmt.Errorf("the only peer that answered doesn't "+
			"agree with filter tip %v at height %d", filterTip,
			filterHeight)
	}

	served := headers[wrong[0]].PrevFilterHeader
	for _, peer := range wrong[1:] {
		if headers[peer].PrevFilterHeader != served {
			return nil, fmt.Errorf("no peer agrees with filter "+
				"tip %v at height %d, and the peers disagree "+
				"with each other", filterTip, filterHeight)
		}
	}

	return nil, storeMismatchErr(
		filterTip, filterHeight, served, len(wrong),
	)
}

// resolveCFHeaderMismatches removes conflicting peers before advancing to the
// next filter hash. A first pass can remove nonresponders while responsive
// peers still disagree, so each height is checked again until it agrees.
//
// Only a banned peer's list is removed from checkpoints. A peer that missed
// the filter query is disconnected and its headers dropped, but its
// checkpoints stay, since nothing showed them to be wrong.
func (c *cfHeaderSync) resolveCFHeaderMismatches(
	headers map[string]*wire.MsgCFHeaders,
	checkpoints map[string][]*chainhash.Hash, startHeight uint32,
	numHeaders int, fType wire.FilterType) error {

	for i := 0; i < numHeaders; i++ {
		for filtersync.CheckForCFHeaderMismatch(headers, i) {
			height := startHeight + uint32(i)
			invalid, unresponsive, err := c.detectBadPeers(
				headers, height, uint32(i), fType,
			)
			if err != nil {
				return err
			}

			before := len(headers)
			actedOn := c.banAndDisconnect(
				invalid, unresponsive,
				banman.InvalidFilterHeader,
			)
			for _, peer := range actedOn {
				delete(headers, peer)
			}
			for _, peer := range invalid {
				delete(checkpoints, peer)
			}
			if len(headers) == before {
				return fmt.Errorf("filter header mismatch "+
					"at height %d", height)
			}
		}
	}
	return nil
}

// banAndDisconnect bans every peer that served verified invalid filter data
// using the given reason, and disconnects (without banning) every peer that
// did not respond to a follow-up query. It returns all peers that were acted
// on so the caller can drop them from its working maps.
func (c *cfHeaderSync) banAndDisconnect(invalidPeers,
	unresponsivePeers []string, banReason banman.Reason) []string {

	if len(invalidPeers) > 0 {
		log.Warnf("Banning %v peers due to invalid filters",
			len(invalidPeers))
	}
	for _, peer := range invalidPeers {
		err := c.cfg.BanPeer(peer, banReason)
		if err != nil {
			log.Errorf("Unable to ban peer %v: %v", peer, err)
		}
	}

	if len(unresponsivePeers) > 0 {
		log.Warnf("Disconnecting %v unresponsive peers without ban",
			len(unresponsivePeers))
	}
	for _, peer := range unresponsivePeers {
		c.dropUnresponsive(peer)
	}

	actedOn := make([]string, 0, len(invalidPeers)+len(unresponsivePeers))
	actedOn = append(actedOn, invalidPeers...)
	actedOn = append(actedOn, unresponsivePeers...)

	return actedOn
}

// dropUnresponsive disconnects a peer that missed a follow-up query, without
// a ban. We drop it without proof it served anything wrong, so it still counts
// toward the cfheaders and checkpoint quorums for a while, as if it had left
// during the round. Otherwise a round right after could count only the peers
// it disagreed with. Every disconnect without a ban goes through here.
func (c *cfHeaderSync) dropUnresponsive(peer string) {
	c.departedPeers()[peer] = time.Now().Add(cfHeaderQuorumHold)

	if err := c.cfg.DisconnectPeer(peer); err != nil {
		log.Errorf("Unable to disconnect peer %v: %v", peer, err)
	}
}

// detectBadPeers fetches filters and the block at the given height to attempt
// to detect which peers are serving bad filters. It returns two separate sets
// of peers. invalidPeers are peers that we verified served invalid filter
// data, and should be banned. unresponsivePeers are peers that did not answer
// the follow-up filter query. A missing response is not proof that a peer
// served invalid data, so those peers should be disconnected rather than
// banned.
func (c *cfHeaderSync) detectBadPeers(headers map[string]*wire.MsgCFHeaders,
	targetHeight, filterIndex uint32,
	fType wire.FilterType) ([]string, []string, error) {

	var invalidPeers, unresponsivePeers []string

	log.Warnf("Detected cfheader mismatch at height=%v!!!", targetHeight)

	// Resolve the disputed block from the response stop hash, so a reorg
	// cannot mix filter data from different branches.
	var stop chainhash.Hash
	var count int
	for _, msg := range headers {
		if len(msg.FilterHashes) <= int(filterIndex) {
			return nil, nil, fmt.Errorf(
				"filter index %d out of range", filterIndex,
			)
		}
		if count == 0 {
			stop, count = msg.StopHash, len(msg.FilterHashes)
			continue
		}
		if msg.StopHash != stop || len(msg.FilterHashes) != count {
			return nil, nil, fmt.Errorf(
				"inconsistent cfheader response range",
			)
		}
	}
	if count == 0 {
		return nil, nil, fmt.Errorf("no cfheader responses")
	}
	numAncestors := uint32(count-1) - filterIndex
	ancestors, height, err := c.cfg.BlockHeaders.FetchHeaderAncestors(
		numAncestors, &stop,
	)
	if err != nil {
		return nil, nil, err
	}
	if height != targetHeight || len(ancestors) != int(numAncestors)+1 {
		return nil, nil, fmt.Errorf(
			"cfheader response does not cover height %d",
			targetHeight,
		)
	}
	header := &ancestors[0]

	// Fetch filters from the peers in question.
	// TODO(halseth): query only peers from headers map.
	filtersFromPeers := c.fetchFilterFromAllPeers(
		targetHeight, header.BlockHash(), fType,
	)

	for peer, msg := range headers {
		filter, ok := filtersFromPeers[peer]

		// If a peer did not respond, we have not proven that it served
		// invalid data. We still drop it from this round so it cannot
		// stall our sync by only answering header queries, but we mark
		// it unresponsive so the caller disconnects it instead of
		// banning it.
		if !ok {
			log.Warnf("Peer %v did not respond to filter "+
				"request, disconnecting without ban", peer)
			unresponsivePeers = append(unresponsivePeers, peer)
			continue
		}

		// If the peer is serving filters that isn't consistent with
		// its filter hashes, ban it.
		hash, err := builder.GetFilterHash(filter)
		if err != nil {
			return nil, nil, err
		}
		if hash != *msg.FilterHashes[filterIndex] {
			log.Warnf("Peer %v serving filters not consistent "+
				"with filter hashes, considering bad.", peer)
			invalidPeers = append(invalidPeers, peer)
		}
	}

	// If we already found peers to act on, ban or disconnect them without
	// doing the more expensive block-based reconciliation.
	if len(invalidPeers) != 0 || len(unresponsivePeers) != 0 {
		return invalidPeers, unresponsivePeers, nil
	}

	// If all peers responded with consistent filters and hashes, get the
	// block and use it to detect who is serving bad filters.
	block, err := c.cfg.GetBlock(header.BlockHash())
	if err != nil {
		return nil, nil, err
	}

	log.Warnf("Attempting to reconcile cfheader mismatch amongst %v peers",
		len(headers))

	invalidPeers, err = filtersync.ResolveFilterMismatchFromBlock(
		block.MsgBlock(), fType, filtersFromPeers,

		// We'll require a strict majority of our peers to agree on
		// filters.
		(len(filtersFromPeers)+2)/2,
	)
	if err != nil {
		return nil, nil, err
	}

	return invalidPeers, unresponsivePeers, nil
}

// getCFHeadersForAllPeers runs a query for cfheaders at a specific height and
// returns a map of responses from all peers. The second return value is the
// number for cfheaders in each response. A local failure to plan the query
// is returned as an error, so the caller can't take it for peers that didn't
// answer.
func (c *cfHeaderSync) getCFHeadersForAllPeers(height uint32,
	fType wire.FilterType) (map[string]*wire.MsgCFHeaders, int, error) {

	// Get the header we expect at either the tip of the block header store
	// or at the end of the maximum-size response message, whichever is
	// larger.
	stopHeader, stopHeight, err := c.cfg.BlockHeaders.ChainTip()
	if err != nil {
		return nil, 0, err
	}

	// A reorg can take the block tip below the height the checkpoints
	// disagree at, and there's nothing to query until we catch up again.
	if stopHeight < height {
		return nil, 0, fmt.Errorf("block header tip at height %d is "+
			"below the cfheaders query at height %d", stopHeight,
			height)
	}
	if stopHeight-height >= wire.MaxCFHeadersPerMsg {
		stopHeader, err = c.cfg.BlockHeaders.FetchHeaderByHeight(
			height + wire.MaxCFHeadersPerMsg - 1,
		)
		if err != nil {
			return nil, 0, err
		}

		// We'll make sure we also update our stopHeight so we know how
		// many headers to expect below.
		stopHeight = height + wire.MaxCFHeadersPerMsg - 1
	}

	headers, numHeaders := c.getCFHeadersForAllPeersAt(
		height, fType, stopHeader.BlockHash(), stopHeight,
	)

	return headers, numHeaders, nil
}

// getCFHeadersForAllPeersAt queries an already selected stop block.
func (c *cfHeaderSync) getCFHeadersForAllPeersAt(height uint32,
	fType wire.FilterType, stopHash chainhash.Hash, stopHeight uint32) (
	map[string]*wire.MsgCFHeaders, int) {

	headers := make(map[string]*wire.MsgCFHeaders)
	// Calculate the hash and use it to create the query message.
	msg := wire.NewMsgGetCFHeaders(fType, height, &stopHash)
	numHeaders := int(stopHeight - height + 1)

	// Send the query to all peers and record their responses in the map.
	err := c.cfg.Broadcaster.Broadcast(
		&querysyncwm.Broadcast{
			Msg: msg,
			HandleResp: func(peer querysyncwm.Peer,
				resp wire.Message,
				ctl *querysyncwm.BroadcastControl) {

				m, isHeaders := resp.(*wire.MsgCFHeaders)
				if !isHeaders {
					return
				}

				if m.StopHash != stopHash ||
					m.FilterType != fType ||
					len(m.FilterHashes) != numHeaders {

					return
				}

				headers[peer.Addr()] = m

				// We got an answer from this peer so that
				// peer's goroutine can stop.
				ctl.PeerDone()
			},
		},
		querysyncwm.Timeout(cfHeaderCollectTimeout),
		querysyncwm.NumRetries(cfHeaderCollectTries),
	)
	if err != nil {
		log.Debugf("CF header broadcast ended early: %v", err)
	}

	return headers, numHeaders
}

// fetchFilterFromAllPeers attempts to fetch a filter for the target filter
// type and blocks from all peers connected to the block manager. This method
// returns a map which allows the caller to match a peer to the filter it
// responded with.
func (c *cfHeaderSync) fetchFilterFromAllPeers(
	height uint32, blockHash chainhash.Hash,
	filterType wire.FilterType) map[string]*gcs.Filter {

	// We'll use this map to collate all responses we receive from each
	// peer.
	filterResponses := make(map[string]*gcs.Filter)

	// We'll now request the target filter from each peer, using a stop
	// hash at the target block hash to ensure we only get a single filter.
	fitlerReqMsg := wire.NewMsgGetCFilters(filterType, height, &blockHash)
	err := c.cfg.Broadcaster.Broadcast(&querysyncwm.Broadcast{
		Msg: fitlerReqMsg,
		HandleResp: func(peer querysyncwm.Peer, resp wire.Message,
			ctl *querysyncwm.BroadcastControl) {

			switch response := resp.(type) {
			// We're only interested in "cfilter" messages.
			case *wire.MsgCFilter:
				// If the response doesn't match our request.
				// Ignore this message.
				if blockHash != response.BlockHash ||
					filterType != response.FilterType {

					return
				}

				// Now that we know we have the proper filter,
				// we'll decode it into an object the caller
				// can utilize.
				gcsFilter, err := gcs.FromNBytes(
					builder.DefaultP, builder.DefaultM,
					response.Data,
				)
				if err != nil {
					// Malformed filter data. We can ignore
					// this message.
					return
				}

				// Now that we're able to properly parse this
				// filter, we'll assign it to its source peer,
				// and stop listening to it as it has answered.
				filterResponses[peer.Addr()] = gcsFilter
				ctl.PeerDone()

			default:
			}
		},
	}, querysyncwm.Timeout(QueryTimeout))
	if err != nil {
		log.Debugf("Filter broadcast ended early: %v", err)
	}

	return filterResponses
}

// getCheckpts runs a query for cfcheckpts against all peers and returns a map
// of responses.
func (c *cfHeaderSync) getCheckpts(lastHash *chainhash.Hash,
	fType wire.FilterType) map[string][]*chainhash.Hash {

	checkpoints := make(map[string][]*chainhash.Hash)
	asked := c.cfg.cfHeaderPeers()
	getCheckptMsg := wire.NewMsgGetCFCheckpt(fType, lastHash)
	err := c.cfg.Broadcaster.Broadcast(&querysyncwm.Broadcast{
		Msg: getCheckptMsg,
		HandleResp: func(peer querysyncwm.Peer, resp wire.Message,
			ctl *querysyncwm.BroadcastControl) {

			m, isCheckpoint := resp.(*wire.MsgCFCheckpt)
			if !isCheckpoint {
				return
			}

			if m.FilterType == fType && m.StopHash == *lastHash {
				checkpoints[peer.Addr()] = m.FilterHeaders
				ctl.PeerDone()
			}
		},
	}, querysyncwm.Timeout(QueryTimeout))
	if err != nil {
		log.Debugf("Checkpoint broadcast ended early: %v", err)
	}

	// The checkpoints we settle on decide which peers the checkpointed
	// fetch bans, so the round needs answers from a majority of the peers
	// that took part, counted the same way as for the uncheckpointed
	// cfheaders. Otherwise, when the other peers disconnect mid-round,
	// the one peer left would pick the checkpoints on its own. With too
	// few answers we return none, and the Syncer retries.
	answered := make(map[string]struct{}, len(checkpoints))
	for peer := range checkpoints {
		answered[peer] = struct{}{}
	}
	need := c.quorum(asked, c.cfg.cfHeaderPeers(), answered, time.Now())
	if len(checkpoints) < need {
		log.Warnf("Only %d peers served checkpoints up to %v, need %d",
			len(checkpoints), lastHash, need)

		return nil
	}

	return checkpoints
}

// cfHeaderPeer is a connection a cfheaders broadcast goes to. A permanent peer
// that reconnects keeps its address but gets a new id.
type cfHeaderPeer struct {
	addr string
	id   int32
}

// quorum returns how many peers must agree on what a round fetched, as
// cfHeaderQuorum does, and also counts the connections of the last round that
// are gone now. A peer that answered one round and disconnected before the
// next one started counts until cfHeaderQuorumHold after the last round ended,
// as a peer that disconnected during a round does. Otherwise, once the other
// peers leave between rounds, the next round would go to whoever is left on
// its own. Every round that counts peers goes through here, so none can miss
// the peers that left between rounds.
func (c *cfHeaderSync) quorum(before, after []cfHeaderPeer,
	answered map[string]struct{}, now time.Time) int {

	// A peer on a chain the checkpoints rule out doesn't count unless it
	// answered, whether it left, joined mid-round or left in an earlier
	// round. Taking it out of both lists keeps it from counting as either,
	// and a reply from it still counts, as any reply does.
	offChain := c.offChain.live(now)
	before = onChainPeers(before, offChain)
	after = onChainPeers(after, offChain)

	departed := c.departedPeers()
	seen := make(map[cfHeaderPeer]struct{}, len(before)+len(after))
	for _, peer := range before {
		seen[peer] = struct{}{}
	}
	for _, peer := range after {
		seen[peer] = struct{}{}
	}

	until := c.lastRoundAt.Add(cfHeaderQuorumHold)
	for _, peer := range c.lastRound {
		if _, ok := seen[peer]; ok {
			continue
		}

		// A peer that answered this round is taken out of departed
		// again by cfHeaderQuorum, and counts once, as an answer.
		if departed[peer.addr].Before(until) {
			departed[peer.addr] = until
		}
	}

	// Drop the marked peers last, so a marked peer carried over from the
	// last round doesn't count either.
	for addr := range offChain {
		delete(departed, addr)
	}

	need := cfHeaderQuorum(departed, before, after, answered, now)

	c.lastRound = c.lastRound[:0]
	for peer := range seen {
		c.lastRound = append(c.lastRound, peer)
	}
	c.lastRoundAt = now

	return need
}

// cfHeaderQuorum returns how many peers must agree on uncheckpointed filter
// headers before we write them. before holds the connections we asked and
// after the connections up once the round ended. departed carries the peers
// that disconnected during recent rounds across rounds, and is updated here.
//
// The quorum is a majority of the peers that answered this round or
// disconnected during this or a recent round. A peer that disconnected counts,
// even if it reconnected before the round ended: some nodes disconnect a peer
// that asks about a block they don't have yet, and that must not leave the
// first peer to answer to decide on its own. It keeps counting in later rounds,
// for the same stop block or the next, until it answers, is asked again and
// stays connected, or cfHeaderQuorumHold passes, so a round can't accept from
// whoever is left what the peers that left would have outvoted. A connection
// we asked that is still up and never answered doesn't count, as an honest
// peer with the block answers one of our tries, so a silent peer either doesn't
// have the block yet or won't serve it, and neither should hold sync back. A
// connection that came up after we noted who to ask counts, since it was never
// asked. A peer that answered always counts, even if it connected after we
// noted who to ask. Each address counts once.
func cfHeaderQuorum(departed map[string]time.Time, before,
	after []cfHeaderPeer, answered map[string]struct{},
	now time.Time) int {

	stillConnected := make(map[cfHeaderPeer]struct{}, len(after))
	for _, peer := range after {
		stillConnected[peer] = struct{}{}
	}

	for addr := range answered {
		delete(departed, addr)
	}
	for _, peer := range before {
		if _, ok := answered[peer.addr]; ok {
			continue
		}
		if _, ok := stillConnected[peer]; ok {
			delete(departed, peer.addr)
			continue
		}
		departed[peer.addr] = now.Add(cfHeaderQuorumHold)
	}

	counted := make(map[string]struct{}, len(answered)+len(after))
	for addr := range answered {
		counted[addr] = struct{}{}
	}
	for addr, until := range departed {
		if !now.Before(until) {
			delete(departed, addr)
			continue
		}
		counted[addr] = struct{}{}
	}

	// A connection that came up after we noted who to ask was never asked,
	// so its silence says nothing about whether it has the block. It
	// counts, so the peers that happened to be up when the round started
	// can't decide for the ones that just joined. Once it's asked in a
	// later round, the rule for silent peers applies to it.
	asked := make(map[string]struct{}, len(before))
	for _, peer := range before {
		asked[peer.addr] = struct{}{}
	}
	for _, peer := range after {
		if _, ok := asked[peer.addr]; !ok {
			counted[peer.addr] = struct{}{}
		}
	}

	return len(counted)/2 + 1
}

// onChainPeers returns the peers whose addresses aren't in offChain.
func onChainPeers(peers []cfHeaderPeer,
	offChain map[string]struct{}) []cfHeaderPeer {

	kept := make([]cfHeaderPeer, 0, len(peers))
	for _, peer := range peers {
		if _, ok := offChain[peer.addr]; !ok {
			kept = append(kept, peer)
		}
	}

	return kept
}

// departedPeers returns the peers that left during recent uncheckpointed
// cfheaders rounds, creating the map on first use.
func (c *cfHeaderSync) departedPeers() map[string]time.Time {
	if c.departed == nil {
		c.departed = make(map[string]time.Time)
	}

	return c.departed
}

// cfHeaderPeers returns the peers a Broadcast is about to go to, or nil if the
// config can't tell.
func (cfg *blockManagerCfg) cfHeaderPeers() []cfHeaderPeer {
	if cfg.CFHeaderPeers == nil {
		return nil
	}

	return cfg.CFHeaderPeers()
}

// servesOwnCheckpoints reports whether a cfheaders reply for the conflict at
// checkpoint index k reproduces the checkpoints the same peer served. The reply
// starts at the height of checkpoint k-1, or at the genesis block when k is
// zero, so its first header must be that checkpoint, and the header one
// interval later must be checkpoint k. A reply too short to reach checkpoint k
// is only checked at its start.
func servesOwnCheckpoints(msg *wire.MsgCFHeaders, cps []*chainhash.Hash,
	k int, genesis chainhash.Hash) bool {

	first := genesis
	if k > 0 {
		if k-1 >= len(cps) {
			return false
		}
		first = *cps[k-1]
	}

	header := msg.PrevFilterHeader
	for i, hash := range msg.FilterHashes {
		header = chainhash.DoubleHashH(append(hash[:], header[:]...))

		switch {
		case i == 0 && header != first:
			return false

		case i == wire.CFCheckptInterval:
			return k >= len(cps) || header == *cps[k]
		}
	}

	return true
}
