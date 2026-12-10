package neutrino

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/btcsuite/btcd/chainhash/v2"
	"github.com/btcsuite/btcd/wire/v2"
	"github.com/lightninglabs/neutrino/banman"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

// quorumPeerAddr returns the address of the i-th peer in the quorum tests.
func quorumPeerAddr(i int) string {
	return fmt.Sprintf("10.0.0.%d:8333", i+1)
}

// quorumRole is what a peer other than the one that answers does in a quorum
// test round.
type quorumRole int

const (
	// roleGone disconnects during the round without answering.
	roleGone quorumRole = iota

	// roleSilent stays connected and never answers.
	roleSilent

	// roleReconnect disconnects without answering and reconnects under the
	// same address before the round ends.
	roleReconnect
)

// TestUncheckpointedNeedsQuorum checks when headers served by one peer get
// written. The one reply agrees with our tip but carries a filter hash no
// other peer confirmed. A peer that disconnects during the round counts toward
// the quorum, even if it reconnects before the round ends, so the lone reply
// isn't written while one does. Peers that stay connected without answering
// don't count, so they can't hold sync back.
func TestUncheckpointedNeedsQuorum(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		others  []quorumRole
		written bool
	}{
		{
			name:    "silent peers",
			others:  []quorumRole{roleSilent, roleSilent},
			written: true,
		},
		{
			name:   "a peer disconnects",
			others: []quorumRole{roleGone, roleSilent},
		},
		{
			name:   "a peer reconnects",
			others: []quorumRole{roleReconnect, roleSilent},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			testUncheckpointedNeedsQuorum(
				t, test.others, test.written,
			)
		})
	}
}

func testUncheckpointedNeedsQuorum(t *testing.T, others []quorumRole,
	written bool) {

	bm, hdrStore, cfStore, err := setupBlockManager(t)
	require.NoError(t, err)

	genesisBlockHeader, _, err := hdrStore.ChainTip()
	require.NoError(t, err)
	genesisFilterHeader, _, err := cfStore.ChainTip()
	require.NoError(t, err)
	headers, err := generateHeaders(
		genesisBlockHeader, genesisFilterHeader, nil,
	)
	require.NoError(t, err)

	// One block above a filter tip at height five.
	const blockTip, filterTip = 6, 5
	require.NoError(t, hdrStore.WriteHeaders(
		headers.blockHeaders[1:blockTip+1]...,
	))
	require.NoError(t, cfStore.WriteHeaders(
		headers.cfHeaders[1:filterTip+1]...,
	))
	require.NoError(t, bm.ResetHeaderState())

	// The lone reply chains from our tip, so nothing about it looks
	// wrong, but its filter hash for the new block is one only it vouches
	// for.
	forged := chainhash.Hash{0xf0}
	lone := &wire.MsgCFHeaders{
		FilterType:       wire.GCSFilterRegular,
		StopHash:         headers.blockHeaders[blockTip].BlockHash(),
		PrevFilterHeader: headers.cfHeaders[filterTip].FilterHash,
		FilterHashes:     []*chainhash.Hash{&forged},
	}
	scripts := map[string][]wire.Message{quorumPeerAddr(0): {lone}}
	before := []cfHeaderPeer{{addr: quorumPeerAddr(0), id: 1}}
	after := before
	for i, role := range others {
		peer := cfHeaderPeer{
			addr: quorumPeerAddr(i + 1), id: int32(i + 2),
		}
		before = append(before, peer)
		switch role {
		case roleGone:
			continue

		case roleSilent:
			scripts[peer.addr] = nil

		case roleReconnect:
			peer.id += 100
		}
		after = append(after, peer)
	}
	bm.cfg.Broadcaster = newScriptedBroadcaster(scripts)

	var (
		mu                   sync.Mutex
		calls                int
		banned, disconnected []string
	)
	bm.cfg.CFHeaderPeers = func() []cfHeaderPeer {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls == 1 {
			return before
		}
		return after
	}
	bm.cfg.BanPeer = func(addr string, _ banman.Reason) error {
		mu.Lock()
		defer mu.Unlock()
		banned = append(banned, addr)
		return nil
	}
	bm.cfg.DisconnectPeer = func(addr string) error {
		mu.Lock()
		defer mu.Unlock()
		disconnected = append(disconnected, addr)
		return nil
	}

	// A written header sends a connected notification.
	go func() {
		for {
			select {
			case <-bm.blockNtfnChan:
			case <-bm.quit:
				return
			}
		}
	}()
	bm.startBlockHandler()
	t.Cleanup(func() { require.NoError(t, bm.Stop()) })

	err = bm.cfSync.getUncheckpointedCFHeaders(wire.GCSFilterRegular)

	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, banned)
	require.Empty(t, disconnected)

	tip, height, tipErr := cfStore.ChainTip()
	require.NoError(t, tipErr)
	if written {
		require.NoError(t, err)
		require.Equal(t, uint32(blockTip), height)

		// A write leaves no departed peers counting toward the next
		// round.
		require.Empty(t, bm.cfSync.departed)
		return
	}

	require.ErrorContains(t, err, "need 2")
	require.Equal(t, uint32(filterTip), height)
	require.Equal(t, headers.cfHeaders[filterTip].FilterHash, *tip)
}

// TestUncheckpointedQuorumHoldsAcrossRetries has the other peers disconnect
// during a round in which only one peer answers, so that round needs two
// agreeing replies and fails. When the round is retried, the lone peer is all
// that's left, and its reply must still not be written: the peers that left
// still count.
func TestUncheckpointedQuorumHoldsAcrossRetries(t *testing.T) {
	t.Parallel()

	bm, hdrStore, cfStore, err := setupBlockManager(t)
	require.NoError(t, err)

	genesisBlockHeader, _, err := hdrStore.ChainTip()
	require.NoError(t, err)
	genesisFilterHeader, _, err := cfStore.ChainTip()
	require.NoError(t, err)
	headers, err := generateHeaders(
		genesisBlockHeader, genesisFilterHeader, nil,
	)
	require.NoError(t, err)

	const blockTip, filterTip = 6, 5
	require.NoError(t, hdrStore.WriteHeaders(
		headers.blockHeaders[1:blockTip+1]...,
	))
	require.NoError(t, cfStore.WriteHeaders(
		headers.cfHeaders[1:filterTip+1]...,
	))
	require.NoError(t, bm.ResetHeaderState())

	forged := chainhash.Hash{0xf0}
	lone := &wire.MsgCFHeaders{
		FilterType:       wire.GCSFilterRegular,
		StopHash:         headers.blockHeaders[blockTip].BlockHash(),
		PrevFilterHeader: headers.cfHeaders[filterTip].FilterHash,
		FilterHashes:     []*chainhash.Hash{&forged},
	}

	// The first time we note who to ask, three peers are connected. The
	// other two are gone by the time the round ends, and stay gone.
	var (
		mu    sync.Mutex
		calls int
	)
	all := []cfHeaderPeer{
		{addr: quorumPeerAddr(0), id: 1},
		{addr: quorumPeerAddr(1), id: 2},
		{addr: quorumPeerAddr(2), id: 3},
	}
	bm.cfg.CFHeaderPeers = func() []cfHeaderPeer {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls == 1 {
			return all
		}
		return all[:1]
	}
	bm.cfg.BanPeer = func(string, banman.Reason) error { return nil }
	bm.cfg.DisconnectPeer = func(string) error { return nil }

	go func() {
		for {
			select {
			case <-bm.blockNtfnChan:
			case <-bm.quit:
				return
			}
		}
	}()
	bm.startBlockHandler()
	t.Cleanup(func() { require.NoError(t, bm.Stop()) })

	for round := 0; round < 2; round++ {
		bm.cfg.Broadcaster = newScriptedBroadcaster(
			map[string][]wire.Message{quorumPeerAddr(0): {lone}},
		)
		err := bm.cfSync.getUncheckpointedCFHeaders(
			wire.GCSFilterRegular,
		)
		require.ErrorContains(t, err, "need 2", "round %d", round)

		_, height, err := cfStore.ChainTip()
		require.NoError(t, err)
		require.Equal(t, uint32(filterTip), height, "round %d", round)
	}
}

// TestCFHeaderQuorum checks the quorum rule for any set of peers: a peer that
// answered counts, a peer that disconnected counts even if it reconnected, a
// peer we asked that is still connected and didn't answer doesn't, a peer that
// connected after we noted who to ask counts, each address counts once, and
// one reply is never enough while another peer counts.
func TestCFHeaderQuorum(t *testing.T) {
	t.Parallel()

	rapid.Check(t, func(t *rapid.T) {
		var before, after []cfHeaderPeer
		answered := make(map[string]struct{})
		counted := 0

		numPeers := rapid.IntRange(0, 8).Draw(t, "peers")
		for i := 0; i < numPeers; i++ {
			peer := cfHeaderPeer{
				addr: quorumPeerAddr(i), id: int32(i),
			}
			before = append(before, peer)

			// A peer is still up, gone, or back on a new
			// connection.
			state := rapid.IntRange(0, 2).Draw(t, "state")
			switch state {
			case 0:
				after = append(after, peer)

			case 2:
				peer.id += 100
				after = append(after, peer)
			}

			switch {
			case rapid.Bool().Draw(t, "answered"):
				answered[peer.addr] = struct{}{}
				counted++

			case state != 0:
				counted++
			}
		}

		// A peer that connected after we noted who to ask can still
		// answer, and counts.
		late := rapid.Bool().Draw(t, "late")
		if late {
			answered["late:8333"] = struct{}{}
			counted++
		}

		// A peer that connected after we noted who to ask and didn't
		// answer was never asked, so it counts too, once.
		joined := rapid.IntRange(0, 3).Draw(t, "joined")
		for i := 0; i < joined; i++ {
			after = append(after, cfHeaderPeer{
				addr: joinedPeerAddr(i), id: int32(200 + i),
			})
			counted++
		}
		if rapid.Bool().Draw(t, "late joined") {
			after = append(after, cfHeaderPeer{
				addr: "late:8333", id: 300,
			})
			if !late {
				counted++
			}
		}

		need := cfHeaderQuorum(
			make(map[string]time.Time), before, after, answered,
			time.Now(),
		)
		require.Equal(t, counted/2+1, need)
		if counted > 1 {
			require.Greater(t, need, 1)
		}
	})
}

// TestCFHeaderQuorumUnknownPeers checks that without a peer source the peers
// that answered are taken to be every peer asked.
func TestCFHeaderQuorumUnknownPeers(t *testing.T) {
	t.Parallel()

	answered := map[string]struct{}{"a": {}, "b": {}, "c": {}}
	departed := make(map[string]time.Time)
	require.Equal(
		t, 2, cfHeaderQuorum(departed, nil, nil, answered, time.Now()),
	)

	cfg := &blockManagerCfg{}
	require.Nil(t, cfg.cfHeaderPeers())
}

// TestCFHeaderQuorumRemembersDeparted checks that a peer that disconnected
// keeps counting in later rounds until it answers, is asked again and stays
// connected, or cfHeaderQuorumHold passes, and that peers that leave in turns
// all count.
func TestCFHeaderQuorumRemembersDeparted(t *testing.T) {
	t.Parallel()

	a := cfHeaderPeer{addr: "a", id: 1}
	b := cfHeaderPeer{addr: "b", id: 2}
	c := cfHeaderPeer{addr: "c", id: 3}
	only := func(addrs ...string) map[string]struct{} {
		out := make(map[string]struct{})
		for _, addr := range addrs {
			out[addr] = struct{}{}
		}
		return out
	}

	held := func(departed map[string]time.Time) []string {
		out := make([]string, 0, len(departed))
		for addr := range departed {
			out = append(out, addr)
		}
		return out
	}

	start := time.Now()
	at := start.Add
	departed := make(map[string]time.Time)
	all := []cfHeaderPeer{a, b, c}

	// b and c leave while a answers: three count.
	need := cfHeaderQuorum(
		departed, all, []cfHeaderPeer{a}, only("a"), at(0),
	)
	require.Equal(t, 2, need)
	require.ElementsMatch(t, []string{"b", "c"}, held(departed))

	// The next round only reaches a, and b and c still count.
	need = cfHeaderQuorum(
		departed, []cfHeaderPeer{a}, []cfHeaderPeer{a}, only("a"),
		at(time.Second),
	)
	require.Equal(t, 2, need)
	require.ElementsMatch(t, []string{"b", "c"}, held(departed))

	// b comes back on a new connection, is asked, and stays silent, so it
	// no longer counts. c still does.
	b2 := cfHeaderPeer{addr: "b", id: 4}
	need = cfHeaderQuorum(
		departed, []cfHeaderPeer{a, b2}, []cfHeaderPeer{a, b2},
		only("a"), at(2*time.Second),
	)
	require.Equal(t, 2, need)
	require.ElementsMatch(t, []string{"c"}, held(departed))

	// a leaves too, while b2 answers. a and c count with b.
	need = cfHeaderQuorum(
		departed, []cfHeaderPeer{a, b2}, []cfHeaderPeer{b2},
		only("b"), at(3*time.Second),
	)
	require.Equal(t, 2, need)
	require.ElementsMatch(t, []string{"a", "c"}, held(departed))

	// Once the hold passes for c but not for a, only a and b count.
	need = cfHeaderQuorum(
		departed, []cfHeaderPeer{b2}, []cfHeaderPeer{b2}, only("b"),
		at(cfHeaderQuorumHold+time.Second),
	)
	require.Equal(t, 2, need)
	require.ElementsMatch(t, []string{"a"}, held(departed))

	// And once it passes for a, b answers alone.
	need = cfHeaderQuorum(
		departed, []cfHeaderPeer{b2}, []cfHeaderPeer{b2}, only("b"),
		at(cfHeaderQuorumHold+4*time.Second),
	)
	require.Equal(t, 1, need)
	require.Empty(t, departed)
}

// TestUnresponsivePeerCountsTowardQuorum checks that a peer we disconnect for
// not answering a filter query during mismatch resolution counts toward the
// next round's quorum, so the peer it disagreed with can't meet the quorum
// alone once it's gone.
func TestUnresponsivePeerCountsTowardQuorum(t *testing.T) {
	t.Parallel()

	noBan := func(string, banman.Reason) error { return nil }
	c := &cfHeaderSync{cfg: &blockManagerCfg{
		BanPeer:        noBan,
		DisconnectPeer: func(string) error { return nil },
	}}
	c.banAndDisconnect(nil, []string{"honest"}, banman.InvalidFilterHeader)

	other := cfHeaderPeer{addr: "other", id: 1}
	need := cfHeaderQuorum(
		c.departedPeers(), []cfHeaderPeer{other},
		[]cfHeaderPeer{other}, map[string]struct{}{"other": {}},
		time.Now(),
	)
	require.Equal(t, 2, need)
}

// TestUncheckpointedQuorumCountsPeersGoneBetweenRounds has three peers agree
// on the next filter header, which gets written, and then two of them
// disconnect before the next block's round starts. The peer left serves a
// filter hash only it vouches for, which must not be written: the peers that
// were there in the last round still count, even though they answered it and
// left between rounds.
func TestUncheckpointedQuorumCountsPeersGoneBetweenRounds(t *testing.T) {
	t.Parallel()

	bm, hdrStore, cfStore, err := setupBlockManager(t)
	require.NoError(t, err)

	genesisBlockHeader, _, err := hdrStore.ChainTip()
	require.NoError(t, err)
	genesisFilterHeader, _, err := cfStore.ChainTip()
	require.NoError(t, err)
	headers, err := generateHeaders(
		genesisBlockHeader, genesisFilterHeader, nil,
	)
	require.NoError(t, err)

	const blockTip, filterTip = 6, 5
	require.NoError(t, hdrStore.WriteHeaders(
		headers.blockHeaders[1:blockTip+1]...,
	))
	require.NoError(t, cfStore.WriteHeaders(
		headers.cfHeaders[1:filterTip+1]...,
	))
	require.NoError(t, bm.ResetHeaderState())

	// All three peers are connected for the first round, and only the
	// first is left after it.
	var (
		mu     sync.Mutex
		second bool
	)
	all := []cfHeaderPeer{
		{addr: quorumPeerAddr(0), id: 1},
		{addr: quorumPeerAddr(1), id: 2},
		{addr: quorumPeerAddr(2), id: 3},
	}
	bm.cfg.CFHeaderPeers = func() []cfHeaderPeer {
		mu.Lock()
		defer mu.Unlock()
		if second {
			return all[:1]
		}
		return all
	}
	bm.cfg.BanPeer = func(string, banman.Reason) error { return nil }
	bm.cfg.DisconnectPeer = func(string) error { return nil }

	go func() {
		for {
			select {
			case <-bm.blockNtfnChan:
			case <-bm.quit:
				return
			}
		}
	}()
	bm.startBlockHandler()
	t.Cleanup(func() { require.NoError(t, bm.Stop()) })

	// Every peer serves the same filter hash for block six, so it's
	// written.
	agreed := chainhash.Hash{0xa6}
	first := &wire.MsgCFHeaders{
		FilterType:       wire.GCSFilterRegular,
		StopHash:         headers.blockHeaders[blockTip].BlockHash(),
		PrevFilterHeader: headers.cfHeaders[filterTip].FilterHash,
		FilterHashes:     []*chainhash.Hash{&agreed},
	}
	scripts := make(map[string][]wire.Message)
	for _, peer := range all {
		scripts[peer.addr] = []wire.Message{first}
	}
	bm.cfg.Broadcaster = newScriptedBroadcaster(scripts)
	require.NoError(t, bm.cfSync.getUncheckpointedCFHeaders(
		wire.GCSFilterRegular,
	))
	written, height, err := cfStore.ChainTip()
	require.NoError(t, err)
	require.Equal(t, uint32(blockTip), height)

	// Block seven arrives, and two of the peers are gone.
	require.NoError(t, hdrStore.WriteHeaders(
		headers.blockHeaders[blockTip+1],
	))
	next := headers.blockHeaders[blockTip+1].BlockHeader
	bm.tipFeed.SetBlockTip(blockTip+1, next.BlockHash(), next.Timestamp)
	mu.Lock()
	second = true
	mu.Unlock()

	forged := chainhash.Hash{0xf0}
	lone := &wire.MsgCFHeaders{
		FilterType:       wire.GCSFilterRegular,
		StopHash:         next.BlockHash(),
		PrevFilterHeader: *written,
		FilterHashes:     []*chainhash.Hash{&forged},
	}
	bm.cfg.Broadcaster = newScriptedBroadcaster(
		map[string][]wire.Message{quorumPeerAddr(0): {lone}},
	)
	err = bm.cfSync.getUncheckpointedCFHeaders(wire.GCSFilterRegular)
	require.ErrorContains(t, err, "need 2")

	_, height, err = cfStore.ChainTip()
	require.NoError(t, err)
	require.Equal(t, uint32(blockTip), height)
}

// joinedPeerAddr returns the address of the i-th peer that connected during a
// round.
func joinedPeerAddr(i int) string {
	return fmt.Sprintf("joined%d:8333", i)
}

// TestCFHeaderQuorumOffChainPeers checks that a peer disconnected for headers
// that fork below a checkpoint doesn't count toward the quorum when it leaves
// or reconnects mid-round, that a reply from it still counts, and that it
// counts again once its mark expires.
func TestCFHeaderQuorumOffChainPeers(t *testing.T) {
	t.Parallel()

	now := time.Now()
	onChain := cfHeaderPeer{addr: "h1:8333", id: 1}
	forkA := cfHeaderPeer{addr: "h2:8333", id: 2}
	forkB := cfHeaderPeer{addr: "h3:8333", id: 3}
	before := []cfHeaderPeer{onChain, forkA, forkB}

	// Both forked peers were disconnected during the round and came back
	// on new connections, so without marks each counts as a departure.
	after := []cfHeaderPeer{
		onChain, {addr: forkA.addr, id: 12}, {addr: forkB.addr, id: 13},
	}
	answered := map[string]struct{}{onChain.addr: {}}

	c := &cfHeaderSync{}
	require.Equal(t, 2, c.quorum(before, after, answered, now))

	// Once the block handler marks them, neither the departures that round
	// recorded nor its connections carried into this one count.
	c.offChain.mark(forkA.addr, now)
	c.offChain.mark(forkB.addr, now)
	require.Equal(t, 1, c.quorum(before, after, answered, now))

	// A reply from a marked peer counts like any other.
	both := map[string]struct{}{onChain.addr: {}, forkA.addr: {}}
	require.Equal(t, 2, c.quorum(before, after, both, now))

	// Once the marks expire, a forked peer that leaves counts again.
	later := now.Add(cfHeaderQuorumHold)
	gone := []cfHeaderPeer{onChain}
	require.Equal(t, 2, c.quorum(before, gone, answered, later))
}
