package neutrino

import (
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
