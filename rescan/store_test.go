package rescan

import (
	"errors"
	"fmt"
	"io"
	"os"
	"testing"

	"github.com/lightninglabs/neutrino/headerfs"
	"github.com/stretchr/testify/require"
)

// TestStoreErrClassification checks which header store errors the actor
// retries. A missing header can be a reorg race, and a timeout can clear, so
// both come back as a transientStoreError. Any other read failure, a bare
// io.EOF included, which no store returns for a missing header, ends the
// rescan.
func TestStoreErrClassification(t *testing.T) {
	retryable := []error{
		headerfs.ErrHashNotFound,
		headerfs.ErrHeightNotFound,
		shortReadErr(t),
		fmt.Errorf("read chain tip: %w", os.ErrDeadlineExceeded),
	}
	for _, err := range retryable {
		var transient *transientStoreError
		require.ErrorAs(t, storeErr(err), &transient, "%v", err)
		require.ErrorIs(t, storeErr(err), err)
	}

	fatal := []error{
		os.ErrClosed,
		errors.New("database not open"),
		io.EOF,
		fmt.Errorf("read block header: %w", io.ErrUnexpectedEOF),
	}
	for _, err := range fatal {
		var storeError *HeaderStoreError
		require.ErrorAs(t, storeErr(err), &storeError, "%v", err)
		require.ErrorIs(t, storeErr(err), err)
	}
	require.NoError(t, storeErr(nil))
}
