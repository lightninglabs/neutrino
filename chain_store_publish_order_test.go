package neutrino

import (
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/lightninglabs/neutrino/chainstore"
	"github.com/lightninglabs/neutrino/headerfs"
	"github.com/stretchr/testify/require"
)

// publishOrderBlockStore checks, at the moment each block header is deleted,
// that the published block tip is already below it. A reader on another
// goroutine that snapshots the tip feed and then reads the store would
// otherwise find a published tip the store no longer holds. It can also fail
// the next delete, before or after applying it.
type publishOrderBlockStore struct {
	headerfs.BlockHeaderStore
	feed *chainstore.TipFeed

	// failBefore and failAfter fail the next delete without applying it,
	// or after applying it.
	failBefore, failAfter bool

	// violations records each delete that ran while its row was still
	// published.
	violations []string
}

// RollbackLastBlock checks the published tip, then deletes the tip header.
func (s *publishOrderBlockStore) RollbackLastBlock() (*headerfs.BlockStamp,
	error) {

	_, height, err := s.BlockHeaderStore.ChainTip()
	if err != nil {
		return nil, err
	}
	if published := s.feed.Snapshot().BlockHeight; published >= height {
		s.violations = append(s.violations, fmt.Sprintf(
			"block %d deleted while published tip is %d", height,
			published,
		))
	}

	if s.failBefore {
		s.failBefore = false
		return nil, errDSTWrite
	}
	stamp, err := s.BlockHeaderStore.RollbackLastBlock()
	if err == nil && s.failAfter {
		s.failAfter = false
		return nil, errDSTWrite
	}

	return stamp, err
}

// publishOrderFilterStore is publishOrderBlockStore for filter headers.
type publishOrderFilterStore struct {
	headerfs.FilterHeaderStore
	feed *chainstore.TipFeed

	failBefore, failAfter bool

	violations []string
}

// RollbackLastBlock checks the published filter tip, then deletes the tip
// filter header.
func (s *publishOrderFilterStore) RollbackLastBlock(
	parent *chainhash.Hash) (*headerfs.BlockStamp, error) {

	_, height, err := s.FilterHeaderStore.ChainTip()
	if err != nil {
		return nil, err
	}
	if published := s.feed.Snapshot().FilterHeight; published >= height {
		s.violations = append(s.violations, fmt.Sprintf(
			"filter %d deleted while published tip is %d", height,
			published,
		))
	}

	if s.failBefore {
		s.failBefore = false
		return nil, errDSTWrite
	}
	stamp, err := s.FilterHeaderStore.RollbackLastBlock(parent)
	if err == nil && s.failAfter {
		s.failAfter = false
		return nil, errDSTWrite
	}

	return stamp, err
}

// TestRollbackUnpublishesBeforeDelete checks that every row a rollback deletes
// was already below the published tips, for a clean rollback and for each
// fault on either store, and that once the rollback settles the published
// tips meet the durable ones again. A tip that came down and then stayed below
// a row nothing removes would hide that row from readers for good.
func TestRollbackUnpublishesBeforeDelete(t *testing.T) {
	type fault struct {
		name                  string
		filterBefore, filterA bool
		blockBefore, blockA   bool
	}
	faults := []fault{
		{name: "clean"},
		{name: "filter fails before", filterBefore: true},
		{name: "filter fails after", filterA: true},
		{name: "block fails before", blockBefore: true},
		{name: "block fails after", blockA: true},
	}

	for _, f := range faults {
		t.Run(f.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				testRollbackUnpublishesBeforeDelete(
					t, f.filterBefore, f.filterA,
					f.blockBefore, f.blockA,
				)
			})
		})
	}
}

func testRollbackUnpublishesBeforeDelete(t *testing.T, filterBefore,
	filterAfter, blockBefore, blockAfter bool) {

	bm, blocks, filters, events := chainStoreFixture(t, 3, 3)

	blockStore := &publishOrderBlockStore{
		BlockHeaderStore: blocks,
		feed:             &bm.tipFeed,
		failBefore:       blockBefore,
		failAfter:        blockAfter,
	}
	filterStore := &publishOrderFilterStore{
		FilterHeaderStore: filters,
		feed:              &bm.tipFeed,
		failBefore:        filterBefore,
		failAfter:         filterAfter,
	}
	bm.cfg.BlockHeaders = blockStore
	bm.cfg.RegFilterHeaders = filterStore
	backend := newChainStoreBackend(bm)

	_, err := backend.Rollback(chainstore.Rollback{
		ExpectedTip: bm.tipFeed.Snapshot().BlockStamp(),
		Height:      1,
	})
	faulted := filterBefore || filterAfter || blockBefore || blockAfter
	if !faulted {
		require.NoError(t, err)
	} else {
		require.ErrorIs(t, err, errDSTWrite)

		// The next command resumes the retained rollback.
		_, err = backend.Snapshot()
		require.NoError(t, err)
	}

	require.Empty(t, blockStore.violations)
	require.Empty(t, filterStore.violations)

	// The published tips meet the durable ones at the target.
	tips := bm.tipFeed.Snapshot()
	require.Equal(t, readyStamp(t, blocks, filters), tips.BestStamp())
	require.Equal(t, uint32(1), tips.BlockHeight)
	require.Equal(t, uint32(1), tips.FilterHeight)

	// Each removed block is disconnected exactly once.
	synctest.Wait()
	require.Len(t, events, 2)
}
