package workmanager

import (
	"flag"
	"math/rand"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

var (
	wmSwarm = flag.Int("wm.swarm", 64, "number of seeds the work "+
		"manager swarm runs")
	wmSeed = flag.Int64("wm.seed", -1, "run only this work manager "+
		"swarm seed")
)

const (
	// swarmChaos is how long peers misbehave before they all heal.
	swarmChaos = 3 * time.Minute

	// swarmHealBase is how long after the heal the first answer may take.
	// A job sent just before the heal can run for maxQueryTimeout before
	// it times out, and its peer then sits in hard cooldown for
	// failedPeerCooldown. Every batch must finish within that plus the
	// time to answer each job, all on one peer, at the slowest answer
	// delay. That is far shorter than a quarantine, so a quarantine that
	// holds back the only usable peers shows up as a stall.
	swarmHealBase = failedPeerCooldown + maxQueryTimeout + 10*time.Second

	// swarmMaxAnswer is the longest a healthy peer takes to answer a job.
	swarmMaxAnswer = 500 * time.Millisecond
)

// swarmFailRates are the chances, per job, that a peer leaves it to time out
// during the chaos phase. A rate of one makes the peer fail every job, which
// is what gets it quarantined.
var swarmFailRates = []float64{0, 0.3, 0.7, 1}

// swarmPeer answers the jobs given to one mock worker. Until healed is set it
// lets each job time out with its fail rate, and answers the rest after a
// short delay. Once healed it answers every job.
func swarmPeer(w *mockWorker, rng *rand.Rand, failRate float64,
	healed *atomic.Bool, done <-chan struct{}) {

	for {
		var job *queryJob
		select {
		case job = <-w.nextJob:
		case <-done:
			return
		}

		res := &jobResult{job: job}
		switch {
		case !healed.Load() && rng.Float64() < failRate:
			time.Sleep(job.timeout)
			res.err = ErrQueryTimeout

		default:
			time.Sleep(time.Millisecond + time.Duration(
				rng.Int63n(int64(swarmMaxAnswer)),
			))
		}

		select {
		case w.results <- res:
		case <-done:
			return
		}
	}
}

// runSwarmSeed runs one seed of the work manager swarm: one to three peers,
// each failing a random share of its jobs, take batches of queries for the
// chaos phase. Then every peer heals, and every batch must finish within
// swarmHealBase plus the time to answer every job. It reports whether any
// peer was quarantined.
func runSwarmSeed(t *testing.T, seed int64) bool {
	var quarantined atomic.Bool
	synctest.Test(t, func(t *testing.T) {
		rng := rand.New(rand.NewSource(seed))
		numPeers := 1 + rng.Intn(3)

		wm, workers := startWorkManager(
			t, numPeers, nil, nil, func(cfg *Config) {
				cfg.OnPeerUnresponsive = func(Peer) {
					quarantined.Store(true)
				}
			},
		)
		done := make(chan struct{})
		defer func() {
			close(done)
			require.NoError(t, wm.Stop())
		}()

		var healed atomic.Bool
		for i, w := range workers {
			failRate := swarmFailRates[rng.Intn(
				len(swarmFailRates),
			)]
			t.Logf("seed %d: peer %d fail rate %v", seed, i,
				failRate)

			go swarmPeer(
				w, rand.New(rand.NewSource(rng.Int63())),
				failRate, &healed, done,
			)
		}

		// Batches never run out of retries, so each one either
		// finishes or the heal bound catches it.
		jobs := 0
		query := func() <-chan error {
			reqs := make([]*Request, 1+rng.Intn(6))
			jobs += len(reqs)
			for i := range reqs {
				reqs[i] = &Request{}
			}

			return wm.Query(reqs, Timeout(time.Hour), NoRetryMax())
		}

		var batches []<-chan error
		for start := time.Now(); time.Since(start) < swarmChaos; {
			batches = append(batches, query())
			time.Sleep(time.Duration(1+rng.Intn(20)) * time.Second)
		}

		healed.Store(true)
		healAt := time.Now()
		batches = append(batches, query())
		bound := swarmHealBase + time.Duration(jobs)*swarmMaxAnswer
		// A quarantine can start as early as the chaos phase does,
		// and a stall must outlast the bound to be caught.
		require.Less(t, swarmChaos+bound, nonResponsivePeerCooldown)

		for i, batch := range batches {
			wait := time.Until(healAt.Add(bound))
			select {
			case err := <-batch:
				require.NoError(t, err, "batch %d", i)

			case <-time.After(wait):
				t.Fatalf("seed %d: batch %d of %d not done "+
					"%v after every peer healed (peer "+
					"quarantined: %v)", seed, i,
					len(batches), bound,
					quarantined.Load())
			}
		}
	})

	return quarantined.Load()
}

// TestWorkManagerSwarm checks that the work manager recovers once its peers
// do. Peers that fail every job get quarantined, and a quarantine lasts ten
// minutes, but once every peer answers again each batch must finish within a
// cooldown, a query timeout, and the time to answer the backlog. A quarantine
// that kept the only usable peers idle until it ran out would stall the
// batches past that bound.
//
// Run more seeds with -wm.swarm, or a single one with -wm.seed.
func TestWorkManagerSwarm(t *testing.T) {
	seeds := make([]int64, 0, *wmSwarm)
	if *wmSeed >= 0 {
		seeds = append(seeds, *wmSeed)
	} else {
		for seed := int64(0); seed < int64(*wmSwarm); seed++ {
			seeds = append(seeds, seed)
		}
	}

	quarantines := 0
	for _, seed := range seeds {
		if runSwarmSeed(t, seed) {
			quarantines++
		}
		if t.Failed() {
			return
		}
	}

	// The swarm only says something about quarantines if some seeds
	// produce them.
	t.Logf("%d of %d seeds quarantined a peer", quarantines, len(seeds))
	if len(seeds) >= 16 {
		require.NotZero(t, quarantines)
	}
}
