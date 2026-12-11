package workmanager

import (
	"flag"
	"fmt"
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
	// it times out. Its peer then sits in hard cooldown, but a job no
	// other peer can take goes to it at once, so the cooldown adds
	// nothing. Every batch must finish within that plus the time to
	// answer each job, all on one peer, at the slowest answer delay. That
	// is far shorter than a quarantine or a hard cooldown, so either one
	// holding back the only usable peers shows up as a stall. A strict
	// cooldown from a notfound reply is never relaxed, and runSwarmSeed
	// adds what is left of it at the heal.
	swarmHealBase = maxQueryTimeout + 10*time.Second

	// swarmMaxAnswer is the longest a healthy peer takes to answer a job.
	swarmMaxAnswer = 500 * time.Millisecond

	// swarmMaxIdle is the longest no peer may hold a job while a batch is
	// pending. Every cooldown and quarantine falls back to the peers it
	// holds back when no other peer can take a job, so the only wait left
	// is the strict cooldown after a notfound reply, which the check
	// excuses.
	swarmMaxIdle = time.Second
)

// swarmFailRates are the chances, per job, that a peer leaves it to time out
// during the chaos phase. A rate of one makes the peer fail every job, which
// is what gets it quarantined.
var swarmFailRates = []float64{0, 0.3, 0.7, 1}

// swarmNotFoundMax is the most notfound replies one peer may send over a
// seed. A notfound reply puts the peer in a strict cooldown that returns its
// unstarted work and keeps it from new work, so a peer sends at most one per
// failedPeerCooldown. The chaos phase can run past swarmChaos by the last
// sleep, hence the slack of two. A cooldown that let the peer take the job
// straight back would retry it as fast as it answers, thousands of times over
// the chaos phase.
const swarmNotFoundMax = int64(swarmChaos/failedPeerCooldown + 2)

// swarmNotFound counts the notfound replies of one swarm peer, and records
// when the last one was sent.
type swarmNotFound struct {
	count atomic.Int64
	last  atomic.Int64
}

// swarmPeer answers the jobs given to one mock worker. Until healed is set it
// fails each job with its fail rate, and answers the rest after a short
// delay. A failure is a timeout, or a notfound reply right away if notFound is
// set. Once healed it answers every job. inFlight counts the jobs the peer
// holds.
func swarmPeer(w *mockWorker, rng *rand.Rand, failRate float64,
	notFound *swarmNotFound, healed *atomic.Bool, inFlight *atomic.Int64,
	done <-chan struct{}) {

	for {
		var job *queryJob
		select {
		case job = <-w.nextJob:
		case <-done:
			return
		}
		inFlight.Add(1)

		res := &jobResult{job: job}
		fail := !healed.Load() && rng.Float64() < failRate
		switch {
		case fail && notFound != nil:
			time.Sleep(time.Millisecond)
			res.err = ErrPeerNotFound
			notFound.count.Add(1)
			notFound.last.Store(time.Now().UnixNano())

		case fail:
			time.Sleep(job.timeout)
			res.err = ErrQueryTimeout

		default:
			time.Sleep(time.Millisecond + time.Duration(
				rng.Int63n(int64(swarmMaxAnswer)),
			))
		}

		inFlight.Add(-1)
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

		var (
			healed   atomic.Bool
			inFlight atomic.Int64
		)
		notFounds := make([]*swarmNotFound, len(workers))
		for i, w := range workers {
			failRate := swarmFailRates[rng.Intn(
				len(swarmFailRates),
			)]

			// A quarter of the peers fail with notfound replies
			// rather than timeouts.
			var notFound *swarmNotFound
			if rng.Intn(4) == 0 {
				notFound = &swarmNotFound{}
				notFounds[i] = notFound
			}
			t.Logf("seed %d: peer %d fail rate %v, notfound %v",
				seed, i, failRate, notFound != nil)

			go swarmPeer(
				w, rand.New(rand.NewSource(rng.Int63())),
				failRate, notFound, &healed, &inFlight, done,
			)
		}

		// Batches never run out of retries, so each one either
		// finishes or the heal bound catches it.
		type batch struct {
			jobs int
			err  error
			done chan struct{}
		}
		var pendingBatches atomic.Int64
		query := func() *batch {
			reqs := make([]*Request, 1+rng.Intn(6))
			for i := range reqs {
				reqs[i] = &Request{}
			}

			b := &batch{jobs: len(reqs), done: make(chan struct{})}
			errs := wm.Query(reqs, Timeout(time.Hour), NoRetryMax())
			pendingBatches.Add(1)
			go func() {
				b.err = <-errs
				pendingBatches.Add(-1)
				close(b.done)
			}()

			return b
		}

		// While a batch is pending some peer must hold one of its
		// jobs, unless a notfound reply put a peer in strict cooldown
		// within the last failedPeerCooldown.
		lastNotFound := func() time.Time {
			var last time.Time
			for _, notFound := range notFounds {
				if notFound == nil ||
					notFound.count.Load() == 0 {

					continue
				}
				at := time.Unix(0, notFound.last.Load())
				if at.After(last) {
					last = at
				}
			}

			return last
		}
		idleErr := make(chan error, 1)
		go func() {
			const tick = 100 * time.Millisecond
			var idle time.Duration
			for {
				select {
				case <-time.After(tick):
				case <-done:
					return
				}

				strict := time.Since(lastNotFound()) <
					failedPeerCooldown
				if pendingBatches.Load() == 0 ||
					inFlight.Load() > 0 || strict {

					idle = 0
					continue
				}

				idle += tick
				if idle > swarmMaxIdle {
					idleErr <- fmt.Errorf("seed %d: no "+
						"peer held a job for %v with "+
						"%d batches pending", seed,
						idle, pendingBatches.Load())

					return
				}
			}
		}()

		var batches []*batch
		for start := time.Now(); time.Since(start) < swarmChaos; {
			batches = append(batches, query())
			select {
			case err := <-idleErr:
				t.Fatal(err)

			case <-time.After(time.Duration(
				1+rng.Intn(20),
			) * time.Second):
			}
		}

		healed.Store(true)
		healAt := time.Now()
		batches = append(batches, query())

		// Only the jobs of the batches still pending at the heal are
		// left to answer.
		pending := 0
		for _, b := range batches {
			select {
			case <-b.done:
			default:
				pending += b.jobs
			}
		}
		bound := swarmHealBase + time.Duration(pending)*swarmMaxAnswer

		// A strict cooldown that started before the heal still runs
		// for the rest of failedPeerCooldown, and is never relaxed.
		// The cooldowns of several peers run at the same time, so the
		// longest one is what is left.
		var strictMax time.Duration
		for i, notFound := range notFounds {
			if notFound == nil || notFound.count.Load() == 0 {
				continue
			}

			require.LessOrEqual(t, notFound.count.Load(),
				swarmNotFoundMax, "seed %d: peer %d sent "+
					"too many notfound replies", seed, i)

			last := time.Unix(0, notFound.last.Load())
			strictLeft := last.Add(failedPeerCooldown).Sub(healAt)
			strictMax = max(strictMax, strictLeft)
		}
		bound += strictMax
		// A quarantine can start as early as the chaos phase does,
		// and a stall must outlast the bound to be caught.
		require.Less(t, swarmChaos+bound, nonResponsivePeerCooldown)

		for i, b := range batches {
			wait := time.Until(healAt.Add(bound))
			select {
			case <-b.done:
				require.NoError(t, b.err, "batch %d", i)

			case err := <-idleErr:
				t.Fatal(err)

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
