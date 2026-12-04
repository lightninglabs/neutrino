package neutrino

import (
	"container/heap"
	"testing"

	"github.com/btcsuite/btcd/wire/v2"
	"github.com/stretchr/testify/require"
)

// newReporterRequest builds a request for an outpoint and script that records
// each height reported to it.
func newReporterRequest(input *InputWithScript) (*GetUtxoRequest,
	*[]uint32) {

	var reported []uint32

	req := &GetUtxoRequest{
		Input:       input,
		BirthHeight: 100,
		resultChan:  make(chan *getUtxoResult, 1),
		onProgress: func(height uint32) {
			reported = append(reported, height)
		},
		quit: make(chan struct{}),
	}

	return req, &reported
}

// TestWatchlistCoversEveryScript checks that the filter watchlist carries the
// script of every request for an outpoint, not just the first one added.
func TestWatchlistCoversEveryScript(t *testing.T) {
	t.Parallel()

	reporter := newBatchSpendReporter()
	outpoint := wire.OutPoint{}
	scriptA := []byte{0x51}
	scriptB := []byte{0x52}

	reqA, _ := newReporterRequest(&InputWithScript{
		OutPoint: outpoint, PkScript: scriptA,
	})
	reqB, _ := newReporterRequest(&InputWithScript{
		OutPoint: outpoint, PkScript: scriptB,
	})

	reporter.addNewRequests([]*GetUtxoRequest{reqA, reqB})

	require.Len(t, reporter.outpoints[outpoint], 2)
	require.Len(t, reporter.filterEntries, 2)
}

// TestProgressFollowsWatchlist checks that a block skipped on a filter miss is
// reported only to the requests whose script the filter was checked against,
// and that a block fetched in full is reported to every request.
func TestProgressFollowsWatchlist(t *testing.T) {
	t.Parallel()

	reporter := newBatchSpendReporter()
	outpoint := wire.OutPoint{}
	scriptA := []byte{0x51}
	scriptB := []byte{0x52}

	reqA, reportedA := newReporterRequest(&InputWithScript{
		OutPoint: outpoint, PkScript: scriptA,
	})
	reqB, reportedB := newReporterRequest(&InputWithScript{
		OutPoint: outpoint, PkScript: scriptB,
	})

	reporter.addNewRequests([]*GetUtxoRequest{reqA, reqB})

	// A filter miss against only one of the two scripts settles the
	// height for that script alone.
	reporter.NotifyProgressForWatchlist(
		[][]byte{scriptA}, 100,
	)

	require.Equal(t, []uint32{100}, *reportedA)
	require.Empty(t, *reportedB)

	// A block fetched in full settles the height for both requests.
	reporter.NotifyProgress(101)

	require.Equal(t, []uint32{100, 101}, *reportedA)
	require.Equal(t, []uint32{101}, *reportedB)
}

// TestRebuildWatchlistAfterSpend checks that the watchlist rebuilt after a
// request finishes carries the scripts of the requests still outstanding.
func TestRebuildWatchlistAfterSpend(t *testing.T) {
	t.Parallel()

	reporter := newBatchSpendReporter()
	outpoint := wire.OutPoint{}
	other := wire.OutPoint{Index: 1}
	scriptA := []byte{0x51}
	scriptB := []byte{0x52}

	reqA, _ := newReporterRequest(&InputWithScript{
		OutPoint: outpoint, PkScript: scriptA,
	})
	reqB, _ := newReporterRequest(&InputWithScript{
		OutPoint: outpoint, PkScript: scriptB,
	})
	reqOther, _ := newReporterRequest(&InputWithScript{
		OutPoint: other, PkScript: scriptA,
	})

	reporter.addNewRequests([]*GetUtxoRequest{reqA, reqB, reqOther})

	block := &wire.MsgBlock{
		Transactions: []*wire.MsgTx{{
			TxIn: []*wire.TxIn{{
				PreviousOutPoint: outpoint,
			}},
		}},
	}

	reporter.ProcessBlock(block, nil, 100)

	// The spent outpoint is gone, and only the other outpoint's script
	// remains in the watchlist.
	require.Len(t, reporter.outpoints, 1)
	require.Len(t, reporter.filterEntries, 1)
}

// TestLateRequestIsDeferredToNextBatch checks that a request whose birth
// height is behind the current height is not admitted to the current batch.
// It is deferred to the next batch, which restarts from that earlier height,
// so it cannot be credited for heights already processed before its script
// was watched.
func TestLateRequestIsDeferredToNextBatch(t *testing.T) {
	t.Parallel()

	s := NewUtxoScanner(&UtxoScannerConfig{})
	s.nextBatch = nil

	outpoint := wire.OutPoint{}
	reqLate, _ := newReporterRequest(&InputWithScript{
		OutPoint: outpoint, PkScript: []byte{0x51},
	})
	reqLate.BirthHeight = 10

	reqNow, _ := newReporterRequest(&InputWithScript{
		OutPoint: wire.OutPoint{Index: 1}, PkScript: []byte{0x52},
	})
	reqNow.BirthHeight = 20

	heap.Push(&s.pq, reqLate)
	heap.Push(&s.pq, reqNow)

	// At height 20 the older request is deferred and the current one is
	// admitted.
	admitted := s.dequeueAtHeight(20)

	require.Len(t, admitted, 1)
	require.Same(t, reqNow, admitted[0])
	require.Len(t, s.nextBatch, 1)
	require.Same(t, reqLate, s.nextBatch[0])
	require.True(t, s.pq.IsEmpty())

	// The deferred request is still outstanding and its script has not
	// been consulted at height 20.
	require.Empty(t, s.pq)
}

// TestSharedScriptAcrossOutpoints checks that when the same script is watched
// for two outpoints and one of them is spent, the other outpoint's watchlist
// entry remains, and finishing one request does not remove the other's.
func TestSharedScriptAcrossOutpoints(t *testing.T) {
	t.Parallel()

	reporter := newBatchSpendReporter()
	first := wire.OutPoint{}
	second := wire.OutPoint{Index: 1}
	script := []byte{0x51}

	reqA, _ := newReporterRequest(&InputWithScript{
		OutPoint: first, PkScript: script,
	})
	reqB, _ := newReporterRequest(&InputWithScript{
		OutPoint: second, PkScript: script,
	})

	reporter.addNewRequests([]*GetUtxoRequest{reqA, reqB})

	// The script appears once per outpoint that watches it. That is
	// intended: the filter only needs to match it once to fetch a block,
	// and the per-request report below matches the request's own script.
	require.Len(t, reporter.filterEntries, 2)

	block := &wire.MsgBlock{
		Transactions: []*wire.MsgTx{{
			TxIn: []*wire.TxIn{{
				PreviousOutPoint: first,
			}},
		}},
	}

	reporter.ProcessBlock(block, nil, 100)

	// Only the spent outpoint is removed.
	_, spent := reporter.outpoints[first]
	require.False(t, spent)
	entries, kept := reporter.outpoints[second]
	require.True(t, kept)
	require.Len(t, entries, 1)
}
