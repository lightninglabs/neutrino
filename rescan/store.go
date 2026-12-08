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

// HeaderStoreError is a header store read failure that ends the rescan.
//
// A read that finds no header is not one at first: a reorg that rolls the
// header store back can make a hash or a height disappear between two reads,
// and the disconnect notifications that follow let the scan recover. The
// flat file store reports a read past its end as a missing header, and a sql
// store reports a missing row as one. A timeout is also retried. Any other
// read failure is one, and so is a missing header or a timeout that is still
// there after maxStoreRetries retries in a row, such as a header file cut
// short by a crash.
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

// maxStoreRetries is how many retries in a row, each sent by the retry
// timer, may fail on a header store read before the actor ends the rescan
// with a HeaderStoreError. The rollback a reorg race reads across has
// finished by the next retry, so one clears it. A miss that outlasts this
// many retry intervals will not clear on its own.
const maxStoreRetries = 8

// transientStoreError is a header store read failure the actor retries: a
// missing header or a timeout. It is a distinct type so the actor counts
// these retries apart from those of block and filter fetches, which are not
// capped.
type transientStoreError struct {
	err error
}

// Error returns the read error.
func (e *transientStoreError) Error() string {
	return e.err.Error()
}

// Unwrap returns the read error.
func (e *transientStoreError) Unwrap() error {
	return e.err
}

// storeErr classifies a header store read error. A missing header or a
// timeout comes back as a transientStoreError, which the actor retries up to
// maxStoreRetries times in a row. Any other error comes back as a
// HeaderStoreError, which ends the rescan.
func storeErr(err error) error {
	var (
		notFound *headerfs.ErrHeaderNotFound
		timeout  interface{ Timeout() bool }
	)
	switch {
	case err == nil:
		return nil

	case errors.Is(err, headerfs.ErrHashNotFound),
		errors.Is(err, headerfs.ErrHeightNotFound),
		errors.As(err, &notFound) && (errors.Is(err, io.EOF) ||
			errors.Is(err, io.ErrUnexpectedEOF) ||
			errors.Is(err, sql.ErrNoRows)),
		errors.As(err, &timeout) && timeout.Timeout():

		return &transientStoreError{err: err}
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
