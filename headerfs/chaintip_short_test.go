package headerfs

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestChainTipShortFileUnwraps checks that ChainTip on a header file cut
// short of the index tip, as a crash can leave it, keeps the read error: a
// caller sees an ErrHeaderNotFound around io.EOF rather than a flattened
// string.
func TestChainTipShortFileUnwraps(t *testing.T) {
	t.Run("block", func(t *testing.T) {
		cleanUp, _, dir, store, err := createTestBlockHeaderStore()
		require.NoError(t, err)
		t.Cleanup(cleanUp)

		path := filepath.Join(dir, "block_headers.bin")
		require.NoError(t, os.Truncate(path, BlockHeaderSize/2))

		_, _, err = store.ChainTip()
		requireShortRead(t, err)
	})

	t.Run("filter", func(t *testing.T) {
		dir := t.TempDir()
		store, chain := newFilterStoreWithChain(
			t, dir, newFaultyDB(t, dir),
		)
		require.NoError(t, store.WriteHeaders(chain...))

		// Cut the file inside the tip's record.
		path := filepath.Join(dir, "reg_filter_headers.bin")
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.NoError(t, os.Truncate(
			path, info.Size()-RegularFilterHeaderSize/2,
		))

		_, _, err = store.ChainTip()
		requireShortRead(t, err)
	})
}

// requireShortRead checks that err is a missing header caused by a read
// past the end of the file.
func requireShortRead(t *testing.T, err error) {
	t.Helper()

	var notFound *ErrHeaderNotFound
	require.ErrorAs(t, err, &notFound)
	require.ErrorIs(t, err, io.EOF)
}
