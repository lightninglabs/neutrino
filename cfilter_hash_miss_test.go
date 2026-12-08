package neutrino

import (
	"path/filepath"
	"testing"

	"github.com/btcsuite/btcd/chaincfg/v2"
	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/btcsuite/btcwallet/walletdb"
	"github.com/lightninglabs/neutrino/sqldb"
	sqldbv2 "github.com/lightningnetwork/lnd/sqldb/v2"
	"github.com/stretchr/testify/require"
)

// TestCFilterHashMiss checks that GetCFilter for a block the header store no
// longer has, as after a reorg, keeps the store's hash miss in its error, and
// that the UTXO scanner's filter match treats that block as not matching
// rather than failing. Both stores are covered: the flat file store reports
// the miss as ErrHashNotFound, and the sql store as an ErrHeaderNotFound
// around sql.ErrNoRows.
func TestCFilterHashMiss(t *testing.T) {
	backends := map[string]func(t *testing.T) Config{
		"bbolt": func(t *testing.T) Config {
			dir := t.TempDir()
			db, err := walletdb.Create(
				"bdb", filepath.Join(dir, "neutrino.db"), true,
				dbOpenTimeout, false,
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })

			return Config{
				DataDir:     dir,
				Database:    db,
				ChainParams: chaincfg.SimNetParams,
			}
		},
		"sqlite": func(t *testing.T) Config {
			return Config{
				DataDir:     t.TempDir(),
				ChainParams: chaincfg.SimNetParams,
				SQLConfig: &sqldb.Config{
					Backend: sqldb.BackendSqlite,
					Sqlite:  &sqldbv2.SqliteConfig{},
				},
			}
		},
	}

	for name, cfg := range backends {
		t.Run(name, func(t *testing.T) {
			// The service is never started, so it isn't stopped
			// either: Stop waits on the UTXO scanner, which only
			// Start runs.
			cs, err := NewChainService(cfg(t))
			require.NoError(t, err)

			// No header has this hash.
			missing := chainhash.Hash{1}

			_, err = cs.GetCFilter(missing, wire.GCSFilterRegular)
			require.Error(t, err)
			require.True(t, isHashMiss(err), "%v", err)

			matched, filter, err := blockFilterMatches(
				&RescanChainSource{cs}, &rescanOptions{},
				&missing,
			)
			require.NoError(t, err)
			require.False(t, matched)
			require.Nil(t, filter)
		})
	}
}
