package rescan

import (
	"database/sql"
	"errors"
	"fmt"
	"io"

	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/headerfs"
)

// HeaderStoreError is a terminal header store read failure. A reorg can
// remove a header between reads, so missing headers and short reads are
// retried. Timeouts are also retried.
type HeaderStoreError struct {
	Err error
}

// Error returns the read error.
func (e *HeaderStoreError) Error() string {
	return fmt.Sprintf("header store read failed: %v", e.Err)
}

// Unwrap returns the read error.
func (e *HeaderStoreError) Unwrap() error {
	return e.Err
}

// storeErr wraps a header store read error in a HeaderStoreError unless
// the actor can retry it.
func storeErr(err error) error {
	var notFound *headerfs.ErrHeaderNotFound
	var timeout interface{ Timeout() bool }
	switch {
	case err == nil,
		errors.Is(err, headerfs.ErrHashNotFound),
		errors.Is(err, headerfs.ErrHeightNotFound),
		errors.Is(err, io.EOF),
		errors.Is(err, io.ErrUnexpectedEOF):

		return err

	case errors.As(err, &notFound) && errors.Is(err, sql.ErrNoRows):
		return err

	case errors.As(err, &timeout) && timeout.Timeout():
		return err
	}

	return &HeaderStoreError{Err: err}
}

// bestBlock reads the best block from the header store.
func (e *Environment) bestBlock() (*headerfs.BlockStamp, error) {
	best, err := e.Chain.BestBlock()
	return best, storeErr(err)
}

// headerByHeight reads the active header at height from the header store.
func (e *Environment) headerByHeight(height uint32) (*wire.BlockHeader,
	error) {

	header, err := e.Chain.GetBlockHeaderByHeight(height)
	return header, storeErr(err)
}

// header reads the header with the given hash, and its height, from the
// header store.
func (e *Environment) header(hash *chainhash.Hash) (*wire.BlockHeader, uint32,
	error) {

	header, height, err := e.Chain.GetBlockHeader(hash)
	return header, height, storeErr(err)
}
