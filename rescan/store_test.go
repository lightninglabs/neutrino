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

// TestStoreErrClassification checks which header store errors end the
// rescan. A reorg can make a header temporarily unavailable. The actor
// also retries timeouts, while permanent I/O failures end the scan.
func TestStoreErrClassification(t *testing.T) {
	retryable := []error{
		headerfs.ErrHashNotFound,
		headerfs.ErrHeightNotFound,
		fmt.Errorf("read block header: %w", io.EOF),
		io.ErrUnexpectedEOF,
		fmt.Errorf("read chain tip: %w", os.ErrDeadlineExceeded),
	}
	for _, err := range retryable {
		require.Equal(t, err, storeErr(err), "%v", err)
	}

	fatal := []error{
		os.ErrClosed,
		errors.New("database not open"),
	}
	for _, err := range fatal {
		var storeError *HeaderStoreError
		require.ErrorAs(t, storeErr(err), &storeError, "%v", err)
		require.ErrorIs(t, storeErr(err), err)
	}
	require.NoError(t, storeErr(nil))
}
