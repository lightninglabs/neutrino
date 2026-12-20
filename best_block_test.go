package neutrino

import (
	"testing"
	"testing/synctest"

	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/chainstore"
	"github.com/lightninglabs/neutrino/headerfs"
	"github.com/stretchr/testify/require"
)

// readHookBlockStore runs hook once, right before the next FetchHeaderByHeight
// reads the store, so a test can land a chain change between two of a
// reader's store reads.
type readHookBlockStore struct {
	headerfs.BlockHeaderStore
	hook func()
}

// FetchHeaderByHeight runs the armed hook, then reads the store.
func (s *readHookBlockStore) FetchHeaderByHeight(height uint32) (
	*wire.BlockHeader, error) {

	if hook := s.hook; hook != nil {
		s.hook = nil
		hook()
	}

	return s.BlockHeaderStore.FetchHeaderByHeight(height)
}

// readHookFilterStore runs hook once, right before the next ChainTip reads the
// store.
type readHookFilterStore struct {
	headerfs.FilterHeaderStore
	hook func()
}

// ChainTip runs the armed hook, then reads the store.
func (s *readHookFilterStore) ChainTip() (*chainhash.Hash, uint32, error) {
	if hook := s.hook; hook != nil {
		s.hook = nil
		hook()
	}

	return s.FilterHeaderStore.ChainTip()
}

// readyStamps returns the block whose header and filter header are both
// durable at the highest height they share, which is what BestBlock reports.
func readyStamp(t *testing.T, blocks headerfs.BlockHeaderStore,
	filters headerfs.FilterHeaderStore) headerfs.BlockStamp {

	t.Helper()

	_, blockHeight, err := blocks.ChainTip()
	require.NoError(t, err)
	_, filterHeight, err := filters.ChainTip()
	require.NoError(t, err)

	height := min(blockHeight, filterHeight)
	header, err := blocks.FetchHeaderByHeight(height)
	require.NoError(t, err)

	return headerfs.BlockStamp{
		Height:    int32(height),
		Hash:      header.BlockHash(),
		Timestamp: header.Timestamp,
	}
}

// TestBestBlockReorgBetweenReads lands a reorg in the middle of a BestBlock
// call, where a reader that takes the block tip and the filter tip from the
// stores in separate reads can tear. BestBlock must still return a block whose
// header and filter header were both ready at one instant, and must not fail
// because a block it read a moment ago is gone. These are the reads behind
// lnd#11851 on a Neutrino backend.
//
// The hooks sit between the store reads BestBlock used to make. On master
// they fire and the read tears; BestBlock now reads only the published
// snapshot, so the test checks that no hook fired. The interleavings of a
// snapshot read with a concurrent rollback are covered by the TipRead model
// in formal/tla.
func TestBestBlockReorgBetweenReads(t *testing.T) {
	t.Run("filter catches up on the new branch", func(t *testing.T) {
		synctest.Test(t, testBestBlockTornByCatchUp)
	})
	t.Run("rollback below the filter tip", func(t *testing.T) {
		synctest.Test(t, testBestBlockTornByRollback)
	})
}

// testBestBlockTornByCatchUp starts with the filter tip one block below the
// block tip. Between the block tip read and the filter tip read, a reorg
// replaces the tip block and the filter header for the new block lands. A torn
// read pairs the old block with the new filter height, a block that never had
// a filter header.
func testBestBlockTornByCatchUp(t *testing.T) {
	bm, blocks, filters, _ := chainStoreFixture(t, 3, 2)
	fixture := dstChains()
	backend := newChainStoreBackend(bm)

	before := readyStamp(t, blocks, filters)
	replacement := fixture.fork[2][0]

	hooked := &readHookFilterStore{FilterHeaderStore: filters}
	hooked.hook = func() {
		_, err := backend.Reorg(chainstore.Reorg{
			Work:        winningReorgWork,
			ExpectedTip: bm.tipFeed.Snapshot().BlockStamp(),
			ForkHeight:  2,
			Headers: []headerfs.BlockHeader{{
				BlockHeader: replacement,
				Height:      3,
			}},
		})
		require.NoError(t, err)

		prev, _, err := filters.ChainTip()
		require.NoError(t, err)
		require.NoError(t, filters.WriteHeaders(headerfs.FilterHeader{
			HeaderHash: replacement.BlockHash(),
			Height:     3,
			FilterHash: chainhash.DoubleHashH(prev[:]),
		}))
	}

	cs := &ChainService{
		BlockHeaders:     blocks,
		RegFilterHeaders: hooked,
		blockManager:     bm,
	}
	best, err := cs.BestBlock()
	require.NoError(t, err)

	// BestBlock reads the published snapshot, not the stores, so the
	// hook between the old code's store reads never runs.
	require.NotNil(t, hooked.hook, "BestBlock read the filter store")

	// The answer is the ready block before the reorg, or after it. The old
	// tip block was never ready, since its filter header never existed.
	after := readyStamp(t, blocks, filters)
	require.Contains(t, []headerfs.BlockStamp{before, after}, *best)
}

// testBestBlockTornByRollback starts with the filter tip one block below the
// block tip. Between the filter tip read and the read of the block at that
// height, a rollback removes both. A reader that reads the block by height
// after reading the filter tip fails on a block that existed a moment ago.
func testBestBlockTornByRollback(t *testing.T) {
	bm, blocks, filters, _ := chainStoreFixture(t, 3, 2)
	backend := newChainStoreBackend(bm)

	before := readyStamp(t, blocks, filters)

	hooked := &readHookBlockStore{BlockHeaderStore: blocks}
	cs := &ChainService{
		BlockHeaders:     hooked,
		RegFilterHeaders: filters,
		blockManager:     bm,
	}
	hooked.hook = func() {
		_, err := backend.Rollback(chainstore.Rollback{
			ExpectedTip: bm.tipFeed.Snapshot().BlockStamp(),
			Height:      1,
		})
		require.NoError(t, err)
	}

	best, err := cs.BestBlock()
	require.NoError(t, err)

	// BestBlock reads the published snapshot, not the stores, so the
	// hook between the old code's store reads never runs.
	require.NotNil(t, hooked.hook, "BestBlock read the block store")

	after := readyStamp(t, blocks, filters)
	require.Contains(t, []headerfs.BlockStamp{before, after}, *best)
}
