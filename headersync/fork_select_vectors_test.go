// nolint:tagliatelle // The vectors keep the Lean model's snake_case fields.
package headersync

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/btcsuite/btcd/blockchain"
	"github.com/btcsuite/btcd/chaincfg/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/headerfs"
	"github.com/lightninglabs/neutrino/headerlist"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// forkSelectVectorsFile holds the vectors the Lean model in formal/lean
// emits. Regenerate it with formal/gen-vectors.sh.
const forkSelectVectorsFile = "fork_select_vectors.json"

// vectorBlock names a header by its branch and height.
type vectorBlock struct {
	Branch string `json:"branch"`
	Height uint32 `json:"height"`
}

// vectorAnchor is a recorded anchor.
type vectorAnchor struct {
	Branch   string `json:"branch"`
	Height   uint32 `json:"height"`
	Trusted  bool   `json:"trusted"`
	Rejected bool   `json:"rejected"`
}

// vectorReply is a well formed reply: count headers on a branch after the
// header at prev on that branch.
type vectorReply struct {
	Branch string `json:"branch"`
	Prev   uint32 `json:"prev"`
	Count  uint32 `json:"count"`
}

// vectorRelation is the storeRelation the model expects.
type vectorRelation struct {
	Connects   bool   `json:"connects"`
	PrevHeight uint32 `json:"prev_height"`
	Forks      bool   `json:"forks"`
	ForkHeight uint32 `json:"fork_height"`
	TipHeight  uint32 `json:"tip_height"`
}

// vectorCase is one reply read against a request from start.
type vectorCase struct {
	Reply        vectorReply    `json:"reply"`
	Start        vectorBlock    `json:"start"`
	Relation     vectorRelation `json:"relation"`
	Contradicted *uint32        `json:"contradicted"`
	Verdict      string         `json:"verdict"`
}

// vectorLocator is the anchors a request from a start at a height names
// after it.
type vectorLocator struct {
	StartHeight uint32        `json:"start_height"`
	Anchors     []vectorBlock `json:"anchors"`
}

// vectorScenario is a stored chain, its anchors, and the cases read against
// them.
type vectorScenario struct {
	Name       string          `json:"name"`
	ForkOrphan uint32          `json:"fork_orphan"`
	ForkBogus  uint32          `json:"fork_bogus"`
	Store      vectorBlock     `json:"store"`
	Anchors    []vectorAnchor  `json:"anchors"`
	Locators   []vectorLocator `json:"locators"`
	Cases      []vectorCase    `json:"cases"`
}

// vectorChains builds the headers of the three branches. The orphaned and
// bogus branches hold the honest header at every height up to their fork
// height, and their own headers above it.
type vectorChains struct {
	headers map[string][]*wire.BlockHeader
}

// vectorChainLen is how many headers each branch gets, enough for every
// height the vectors name.
const vectorChainLen = 32

func newVectorChains(forkOrphan, forkBogus uint32) *vectorChains {
	honest := make([]*wire.BlockHeader, vectorChainLen)
	honest[0] = &wire.BlockHeader{Nonce: 1}
	for h := 1; h < vectorChainLen; h++ {
		honest[h] = &wire.BlockHeader{
			PrevBlock: honest[h-1].BlockHash(),
			Nonce:     uint32(100 + h),
		}
	}

	branch := func(fork uint32, nonce uint32) []*wire.BlockHeader {
		headers := make([]*wire.BlockHeader, vectorChainLen)
		copy(headers, honest[:fork+1])
		for h := int(fork) + 1; h < vectorChainLen; h++ {
			headers[h] = &wire.BlockHeader{
				PrevBlock: headers[h-1].BlockHash(),
				Nonce:     nonce + uint32(h),
			}
		}

		return headers
	}

	return &vectorChains{headers: map[string][]*wire.BlockHeader{
		"honest": honest,
		"orphan": branch(forkOrphan, 1000),
		"bogus":  branch(forkBogus, 2000),
	}}
}

func (c *vectorChains) header(t *testing.T, b vectorBlock) *wire.BlockHeader {
	t.Helper()

	headers, ok := c.headers[b.Branch]
	require.True(t, ok, "unknown branch %q", b.Branch)
	require.Less(t, int(b.Height), len(headers))

	return headers[b.Height]
}

// newVectorDriver builds a driver whose store holds the scenario's chain and
// whose manager holds its anchors.
func newVectorDriver(t *testing.T, sc vectorScenario,
	chains *vectorChains) *Driver {

	t.Helper()
	ctx := t.Context()

	tipHeight := sc.Store.Height
	stored := chains.headers[sc.Store.Branch][:tipHeight+1]

	store := &headerfs.MockBlockHeaderStore{}
	store.On("ChainTip").Return(stored[tipHeight], tipHeight, nil)
	for height, header := range stored {
		hash := header.BlockHash()
		store.On("FetchHeader", &hash).Return(
			header, uint32(height), nil,
		)
		store.On("FetchHeaderByHeight", uint32(height)).Return(
			header, nil,
		)
	}
	store.On("FetchHeader", mock.Anything).Return(
		nil, uint32(0), errors.New("header not found"),
	)
	store.On("FetchHeaderByHeight", mock.Anything).Return(
		nil, errors.New("header not found"),
	)

	tipCfg := TipConfig{
		Params:              &chaincfg.SimNetParams,
		BlocksPerRetarget:   2016,
		MinRetargetTimespan: 302400,
		MaxRetargetTimespan: 4838400,
		TimeSource:          blockchain.NewMedianTime,
		BlockHeaders: func() headerfs.BlockHeaderStore {
			return store
		},
	}
	tip := NewTipState(tipCfg)
	tip.Reset(headerlist.Node{
		Header: *stored[tipHeight], Height: int32(tipHeight),
	})

	fsm := NewHeaderSyncFSM(
		tipHeight, stored[tipHeight].BlockHash(), DefaultConfig(),
	)
	manager := NewManager(fsm)
	manager.Start(ctx)
	t.Cleanup(manager.Stop)
	for _, anchor := range sc.Anchors {
		hash := chains.header(t, vectorBlock{
			Branch: anchor.Branch, Height: anchor.Height,
		}).BlockHash()
		_, ok, err := manager.AddAnchor(
			ctx, anchor.Height, hash, anchor.Trusted,
		)
		require.NoError(t, err)
		require.True(t, ok, "anchor %+v not added", anchor)

		if anchor.Rejected {
			_, err := manager.RejectAnchor(ctx, anchor.Height, hash)
			require.NoError(t, err)
		}
	}

	session := NewSession()
	runtime := &Runtime{manager: manager, session: session}

	return newDriver(runtime, session, tip, DriverConfig{Tip: tipCfg})
}

// replyHeaders returns the headers of a vector reply.
func (c *vectorChains) replyHeaders(t *testing.T,
	reply vectorReply) []*wire.BlockHeader {

	t.Helper()

	headers := make([]*wire.BlockHeader, 0, reply.Count)
	for h := reply.Prev + 1; h <= reply.Prev+reply.Count; h++ {
		headers = append(headers, c.header(t, vectorBlock{
			Branch: reply.Branch, Height: h,
		}))
	}

	return headers
}

// verdictOf reads a reply to a request from start the way handleAnchorHeaders
// and handleUnmatchedAnchor do: a match when the first header builds on the
// start, then a fork of the store, then a contradicted anchor, which
// rejects the anchor if untrusted and the peer if trusted, else a drop.
func verdictOf(start Hash, headers []*wire.BlockHeader, rel storeRelation,
	anchor Anchor, contradicted bool) string {

	switch {
	case len(headers) > 0 && headers[0].PrevBlock == start:
		return "match"

	case rel.forks:
		return "fork"

	case contradicted && anchor.Trusted:
		return "reject_peer"

	case contradicted:
		return "dispute"

	default:
		return "drop"
	}
}

// TestForkSelectVectors replays the Lean model's vectors against
// replyAgainstStore, contradictedAnchor and anchorLocator.
func TestForkSelectVectors(t *testing.T) {
	t.Parallel()

	path := filepath.Join("testdata", forkSelectVectorsFile)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	var vectors struct {
		Scenarios []vectorScenario `json:"scenarios"`
	}
	require.NoError(t, json.Unmarshal(raw, &vectors))
	require.NotEmpty(t, vectors.Scenarios)

	for _, sc := range vectors.Scenarios {
		t.Run(sc.Name, func(t *testing.T) {
			t.Parallel()

			chains := newVectorChains(sc.ForkOrphan, sc.ForkBogus)
			d := newVectorDriver(t, sc, chains)
			ctx := t.Context()

			for _, loc := range sc.Locators {
				want := make([]Hash, 0, len(loc.Anchors))
				for _, b := range loc.Anchors {
					want = append(want,
						chains.header(t, b).BlockHash())
				}
				got := d.anchorLocator(ctx, loc.StartHeight)
				if len(want) == 0 {
					require.Empty(
						t, got, "locator %+v", loc,
					)
					continue
				}
				require.Equal(t, want, got, "locator %+v", loc)
			}

			for _, c := range sc.Cases {
				headers := chains.replyHeaders(t, c.Reply)
				rel := d.replyAgainstStore(ctx, headers)
				require.Equal(t, storeRelation{
					connects:   c.Relation.Connects,
					prevHeight: c.Relation.PrevHeight,
					forks:      c.Relation.Forks,
					forkHeight: c.Relation.ForkHeight,
					tipHeight:  c.Relation.TipHeight,
				}, rel, "relation %+v", c)

				anchor, ok := d.contradictedAnchor(
					ctx, headers, rel,
				)
				if c.Contradicted == nil {
					require.False(
						t, ok, "contradicted %+v: "+
							"got %d", c,
						anchor.Height,
					)
				} else {
					require.True(
						t, ok, "contradicted %+v", c,
					)
					require.Equal(
						t, *c.Contradicted,
						anchor.Height,
						"contradicted %+v", c,
					)
				}

				start := chains.header(t, c.Start).BlockHash()
				require.Equal(t, c.Verdict, verdictOf(
					start, headers, rel, anchor, ok,
				), "verdict %+v", c)
			}
		})
	}
}
