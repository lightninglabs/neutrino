package neutrino

import (
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/btcsuite/btcd/blockchain"
	"github.com/btcsuite/btcd/btcutil/v2"
	"github.com/btcsuite/btcd/chaincfg/v2"
	"github.com/btcsuite/btcd/rpcclient"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/blockntfns"
	"github.com/lightninglabs/neutrino/cache/lru"
	"github.com/lightninglabs/neutrino/headerfs"
	"github.com/lightninglabs/neutrino/pushtx"
	"github.com/stretchr/testify/require"
)

// The simulation runs the production poll loop, HTTP client, chain store,
// subscription manager and rescan on a virtual clock. Only the HTTP transport
// and persistence are simulated. The script selects the fork, store faults
// and whether to hold a rescan's old-branch block response across the reorg.
const blockDNDSTPoll = time.Second

type blockDNDSTStall struct {
	path     string
	entered  chan struct{}
	release  chan struct{}
	canceled chan struct{}
}

func newBlockDNDSTStall(path string) *blockDNDSTStall {
	return &blockDNDSTStall{
		path:     path,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		canceled: make(chan struct{}),
	}
}

func (s *blockDNDSTStall) wait(t *testing.T) {
	t.Helper()
	blockDNDSTWait(t, s.path, func() bool {
		select {
		case <-s.entered:
			return true
		default:
			return false
		}
	})
}

// Each request captures the server's view before it waits or returns a
// response.
type blockDNDSTTransport struct {
	mu          sync.Mutex
	chain       *httpTestChain
	stall       *blockDNDSTStall
	delay       time.Duration
	unavailable bool
}

func (tr *blockDNDSTTransport) RoundTrip(req *http.Request) (*http.Response,
	error) {

	tr.mu.Lock()
	chain, unavailable := tr.chain, tr.unavailable
	var stall *blockDNDSTStall
	if tr.stall != nil && req.URL.Path == tr.stall.path {
		stall, tr.stall = tr.stall, nil
	}
	tr.mu.Unlock()
	select {
	case <-time.After(tr.delay):
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
	if stall != nil {
		close(stall.entered)
		select {
		case <-stall.release:
		case <-req.Context().Done():
			close(stall.canceled)
			return nil, req.Context().Err()
		}
	}

	response := httptest.NewRecorder()
	if unavailable && req.URL.Path == "/status" {
		response.WriteHeader(http.StatusServiceUnavailable)
	} else {
		chain.ServeHTTP(response, req)
	}
	return response.Result(), nil
}

func newBlockDNDSTService(t *testing.T, tr *blockDNDSTTransport,
	fault *storeFault) *ChainService {

	t.Helper()
	params := chaincfg.SimNetParams
	chainTime := params.GenesisBlock.Header.Timestamp.Add(time.Hour)
	filters, err := newMemFilterHeaderStore(&params)
	require.NoError(t, err)
	s := &ChainService{
		chainParams: params,
		timeSource: dstMedianTime{
			MedianTimeSource: blockchain.NewMedianTime(),
			offset:           time.Until(chainTime),
		},
		quit:             make(chan struct{}),
		BlockHeaders:     newMemBlockHeaderStore(&params),
		RegFilterHeaders: filters,
		FilterDB:         cancellationFilterDB{},
		FilterCache: lru.NewCache[FilterCacheKey, *CacheableFilter](
			DefaultFilterCacheSize,
		),
		BlockCache: lru.NewCache[wire.InvVect, *CacheableBlock](
			DefaultBlockCacheSize,
		),
	}
	s.blockDN, err = newBlockDNSync(s, &BlockDNConfig{
		BaseURL:      "http://blockdn.test",
		HTTPClient:   &http.Client{Transport: tr},
		PollInterval: blockDNDSTPoll,
	})
	require.NoError(t, err)
	injectBlockDNStoreFault(s, fault)
	s.blockSubscriptionMgr = blockntfns.NewSubscriptionManager(s.blockDN)
	s.utxoScanner = NewUtxoScanner(&UtxoScannerConfig{})
	s.broadcaster = pushtx.NewBroadcaster(&pushtx.Config{
		SubscribeBlocks: func() (*blockntfns.Subscription, error) {
			return s.blockSubscriptionMgr.NewSubscription(0)
		},
		RebroadcastInterval: pushtx.DefaultRebroadcastInterval,
	})
	t.Cleanup(func() { require.NoError(t, s.Stop()) })
	return s
}

func blockDNDSTWait(t *testing.T, reason string, ready func() bool) {
	t.Helper()
	for range 32 {
		synctest.Wait()
		if ready() {
			return
		}
		time.Sleep(blockDNDSTPoll)
	}
	t.Fatalf("waiting for %s exceeded 32 virtual polling intervals", reason)
}

func blockDNDSTTip(t *testing.T, s *ChainService, chain *httpTestChain,
	fault *storeFault) {

	t.Helper()
	wantHeight := len(chain.blocks) - 1
	wantHash := chain.blocks[wantHeight].BlockHash()
	blockDNDSTWait(t, "current tip", func() bool {
		status, err := s.BlockDNStatus()
		require.NoError(t, err)
		return status.Current && status.Hash == wantHash &&
			status.Height == uint32(wantHeight)
	})
	s.blockDN.mu.Lock()
	defer s.blockDN.mu.Unlock()
	require.True(t, fault.fired)
	_, blockHeight, err := s.BlockHeaders.ChainTip()
	require.NoError(t, err)
	_, filterHeight, err := s.RegFilterHeaders.ChainTip()
	require.NoError(t, err)
	require.EqualValues(t, wantHeight, blockHeight)
	require.EqualValues(t, wantHeight, filterHeight)
	for i, block := range chain.blocks {
		id := block.BlockHash()
		header, err := s.BlockHeaders.FetchHeaderByHeight(uint32(i))
		require.NoError(t, err)
		require.Equal(t, id, header.BlockHash())
		filter, err := s.RegFilterHeaders.FetchHeader(&id)
		require.NoError(t, err)
		require.Equal(t, chain.fheaders[i], *filter)
		byHeight, err := s.RegFilterHeaders.FetchHeaderByHeight(
			uint32(i),
		)
		require.NoError(t, err)
		require.Equal(t, *filter, *byHeight)
	}
}

func blockDNDSTNotifications(t *testing.T, sub *blockntfns.Subscription,
	want []blockntfns.BlockNtfn) {

	t.Helper()
	for i, event := range want {
		select {
		case got := <-sub.Notifications:
			require.Equal(t, event, got, "notification %d", i)
		default:
			t.Fatalf("missing notification %d: %v", i, event)
		}
	}
	require.Empty(t, sub.Notifications)
}

// The low two bits pick the write failure and the next bit also fails its
// first readback. With a one-step rollback, a torn write is a lost ack.
func blockDNDSTFault(operation string, mode byte) storeFault {
	return storeFault{
		operation: operation,
		after:     mode&3 >= 2,
		torn:      mode&3 == 3,
		deferRead: mode&4 != 0,
	}
}

func runBlockDNDST(t *testing.T, script []byte) {
	t.Helper()
	t.Logf("block-dn DST script: %x", script)
	// The bytes pick the fork and HTTP faults, target tip and latency,
	// initial write fault, reorg operation, and its failure mode.
	var input [5]byte
	copy(input[:], script)
	fork := 2 + int(input[0]%3)
	before := newHTTPTestChain(t, 6)
	after := &httpTestChain{
		blocks:   slices.Clone(before.blocks[:fork+1]),
		requests: make(map[string]int),
	}
	after.extend(t, 7+int(input[1]%3), 1)

	synctest.Test(t, func(t *testing.T) {
		// Even the fastest response waits for the subscription to
		// register before virtual time starts advancing.
		delay := (time.Duration(input[1]>>2) + 1) * time.Millisecond
		tr := &blockDNDSTTransport{
			chain:       before,
			delay:       delay,
			unavailable: input[0]&8 != 0,
		}
		writes := [...]string{"block write", "filter write"}
		fault := blockDNDSTFault(writes[input[2]&1], input[2]>>1)
		s := newBlockDNDSTService(t, tr, &fault)
		require.NoError(t, s.Start(t.Context()))
		sub, err := s.blockSubscriptionMgr.NewSubscription(0)
		require.NoError(t, err)
		defer sub.Cancel()

		if input[0]&8 != 0 {
			blockDNDSTWait(t, "HTTP outage", func() bool {
				status, _ := s.BlockDNStatus()
				return status.LastError != nil
			})
			tip, err := s.BestBlock()
			require.NoError(t, err)
			require.Zero(t, tip.Height)
			require.Empty(t, sub.Notifications)
			tr.mu.Lock()
			tr.unavailable = false
			tr.mu.Unlock()
		}
		blockDNDSTTip(t, s, before, &fault)
		var initial []blockntfns.BlockNtfn
		for i, block := range before.blocks[1:] {
			initial = append(initial, blockntfns.NewBlockConnected(
				block.Header, uint32(i+1),
			))
		}
		blockDNDSTNotifications(t, sub, initial)

		var stale *blockDNDSTStall
		if input[0]&16 != 0 {
			id := before.blocks[fork+1].BlockHash()
			stale = newBlockDNDSTStall("/block/" + id.String())
			tr.mu.Lock()
			tr.stall = stale
			tr.mu.Unlock()
		}
		quit := make(chan struct{})
		scanned := make(chan wire.BlockHeader, 32)
		r := NewRescan(&RescanChainSource{s},
			StartBlock(&headerfs.BlockStamp{Height: int32(fork)}),
			WatchInputs(InputWithScript{PkScript: []byte{0x51}}),
			QuitChan(quit),
			NotificationHandlers(rpcclient.NotificationHandlers{
				OnFilteredBlockConnected: func(_ int32,
					h *wire.BlockHeader, _ []*btcutil.Tx) {

					select {
					case scanned <- *h:
					default:
						t.Error("extra callbacks")
					}
				},
			}),
		)
		rescanDone := r.Start()
		defer func() {
			close(quit)
			r.WaitForShutdown()
		}()
		if stale != nil {
			stale.wait(t)
			require.Empty(t, scanned)
		} else {
			blockDNDSTWait(t, "old branch rescan", func() bool {
				return len(scanned) == len(before.blocks)-fork-1
			})
		}

		reorgOps := [...]string{
			"block write", "filter write", "block rollback",
			"filter rollback",
		}
		s.blockDN.mu.Lock()
		fault = blockDNDSTFault(reorgOps[input[3]&3], input[4])
		s.blockDN.mu.Unlock()
		tr.mu.Lock()
		tr.chain = after
		tr.mu.Unlock()
		blockDNDSTTip(t, s, after, &fault)
		if stale != nil {
			close(stale.release)
		}

		var want []blockntfns.BlockNtfn
		for i := len(before.blocks) - 1; i > fork; i-- {
			id := before.blocks[i].BlockHash()
			_, _, err := s.BlockHeaders.FetchHeader(&id)
			require.Error(t, err)
			_, err = s.RegFilterHeaders.FetchHeader(&id)
			require.Error(t, err)
			want = append(want, blockntfns.NewBlockDisconnected(
				before.blocks[i].Header, uint32(i),
				before.blocks[i-1].Header,
			))
		}
		for i := fork + 1; i < len(after.blocks); i++ {
			want = append(want, blockntfns.NewBlockConnected(
				after.blocks[i].Header, uint32(i),
			))
		}
		blockDNDSTNotifications(t, sub, want)

		var wantScan []wire.BlockHeader
		if stale == nil {
			for _, block := range before.blocks[fork+1:] {
				wantScan = append(wantScan, block.Header)
			}
		}
		for _, block := range after.blocks[fork+1:] {
			wantScan = append(wantScan, block.Header)
		}
		blockDNDSTWait(t, "replacement branch rescan", func() bool {
			return len(scanned) >= len(wantScan)
		})
		for i, want := range wantScan {
			got := <-scanned
			require.Equal(t, want, got, "rescan callback %d", i)
		}
		require.Empty(t, scanned)
		require.Empty(t, rescanDone)

		// Stop with a status request in flight. All service goroutines
		// must finish even though the transport never released it.
		stall := newBlockDNDSTStall("/status")
		tr.mu.Lock()
		tr.stall = stall
		tr.mu.Unlock()
		stall.wait(t)
		require.NoError(t, s.Stop())
		select {
		case <-stall.canceled:
		default:
			t.Fatal("shutdown left the status request in flight")
		}
	})
}

var blockDNDSTCorpus = [][]byte{
	{0, 0, 0, 2, 0},    // Block write and rollback stop before a mutation.
	{8, 24, 5, 3, 6},   // HTTP outage and lost filter rollback ack.
	{16, 48, 14, 0, 7}, // Torn writes and an orphaned block fetch.
	{25, 16, 15, 1, 7}, // Torn filter writes during an orphaned fetch.
}

func TestBlockDNDST(t *testing.T) {
	for _, script := range blockDNDSTCorpus {
		t.Run(fmt.Sprintf("%x", script), func(t *testing.T) {
			runBlockDNDST(t, script)
		})
	}
}

func TestBlockDNDSTSwarm(t *testing.T) {
	rng := rand.New(rand.NewPCG(*dstSwarmSeedFlag, 447))
	for range *dstSwarmRuns {
		var script [5]byte
		for i := range script {
			script[i] = byte(rng.Uint32())
		}
		ok := t.Run(fmt.Sprintf("%x", script), func(t *testing.T) {
			runBlockDNDST(t, script[:])
		})
		if !ok {
			t.FailNow()
		}
	}
}

func TestBlockDNDSTReplay(t *testing.T) {
	if *dstReplay == "" {
		t.Skip("no -dst.replay script")
	}
	script, err := hex.DecodeString(*dstReplay)
	require.NoError(t, err)
	runBlockDNDST(t, script)
}

func FuzzBlockDNDST(f *testing.F) {
	for _, script := range blockDNDSTCorpus {
		f.Add(script)
	}
	f.Fuzz(runBlockDNDST)
}
