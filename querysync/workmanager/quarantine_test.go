package workmanager

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lightninglabs/neutrino/querysync"
	"github.com/stretchr/testify/require"
)

// quarantinePeer quarantines worker by having it time out on
// nonResponsivePeerFailures queries in a row. Each timeout's retry goes to
// other, which answers it, and each next query waits until worker's cooldowns
// lapse so that it ranks first again.
func quarantinePeer(t *testing.T, wm WorkManager, worker,
	other *mockWorker) {

	t.Helper()

	for i := 0; i < nonResponsivePeerFailures; i++ {
		result := wm.Query(
			[]*Request{{}}, Timeout(time.Hour), NoRetryMax(),
		)
		job := recvJob(t, worker, result)
		sendResult(t, worker, job, ErrQueryTimeout)

		retry := recvJob(t, other, result)
		sendResult(t, other, retry, nil)
		requireQueryDone(t, result)

		time.Sleep(failedPeerCooldown + time.Second)
		synctest.Wait()
	}
}

// TestWorkManagerQuarantinedOnlyPeerStillServes checks that quarantining the
// only peer does not stop queries for the whole quarantine. Once its hard
// cooldown lapses the peer gets the job as the last resort, and its answer
// lifts the quarantine.
func TestWorkManagerQuarantinedOnlyPeerStillServes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wm, workers := startWorkManager(t, 1, nil, nil)
		defer func() { require.NoError(t, wm.Stop()) }()
		w := workers[0]

		// Time the peer out on the same job until it is quarantined.
		result := wm.Query(
			[]*Request{{}}, Timeout(time.Hour), NoRetryMax(),
		)
		job := recvJob(t, w, result)
		for i := 0; i < nonResponsivePeerFailures; i++ {
			sendResult(t, w, job, ErrQueryTimeout)
			synctest.Wait()

			// The peer is in hard cooldown, which is never
			// relaxed, so the retry waits until it lapses. After
			// the last timeout the peer is also quarantined for
			// far longer than that.
			requireNoJob(t, w)
			time.Sleep(failedPeerCooldown + time.Second)
			synctest.Wait()

			job = recvJob(t, w, result)
		}

		// The peer took the job while quarantined. A failure that
		// doesn't time out leaves it quarantined and in soft cooldown
		// only, which must not hold back the retry either.
		sendResult(t, w, job, errors.New("bad reply"))
		job = recvJob(t, w, result)

		// Its answer completes the query and lifts the quarantine, so
		// the next query goes straight to it.
		sendResult(t, w, job, nil)
		requireQueryDone(t, result)

		next := wm.Query([]*Request{{}, {}}, Timeout(time.Hour))
		for i := 0; i < 2; i++ {
			job := recvJob(t, w, next)
			sendResult(t, w, job, nil)
		}
		requireQueryDone(t, next)
	})
}

// TestWorkManagerQuarantineIsLastResort checks that a quarantined peer is
// only used when no other peer can take a job, and that once it is busy with
// such a job, new work goes to a peer that became usable again rather than
// queueing behind it.
func TestWorkManagerQuarantineIsLastResort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wm, workers := startWorkManager(t, 2, nil, nil)
		defer func() { require.NoError(t, wm.Stop()) }()
		w0, w1 := workers[0], workers[1]

		// The ranking prefers mock0, so it gets each first attempt
		// until it is quarantined, and mock1 answers the retries.
		quarantinePeer(t, wm, w0, w1)

		// mock0's cooldowns have lapsed, but it is quarantined, so
		// both jobs go to mock1 even though mock0 ranks first.
		result := wm.Query([]*Request{{}, {}}, Timeout(time.Hour))
		job := recvJobOnlyFrom(t, w1, w0, result)

		// mock1 now times out, so it is in hard cooldown, and the
		// quarantined mock0 is the only peer left. It takes the
		// retry as the last resort instead of the query stalling.
		sendResult(t, w1, job, ErrQueryTimeout)
		last := recvJob(t, w0, result)

		// Once mock1 is usable again, a new query goes to it rather
		// than queueing behind the busy, still quarantined mock0.
		// mock1 would win here on spare room alone, so
		// TestWorkerStateAvoidsBusyQuarantinedPeer checks that a busy
		// quarantined peer is avoided.
		time.Sleep(failedPeerCooldown + time.Second)
		synctest.Wait()
		next := wm.Query([]*Request{{}}, Timeout(time.Hour))
		sendResult(t, w1, recvJob(t, w1, next), nil)

		// Everything left finishes once mock0 answers, which also
		// lifts its quarantine.
		sendResult(t, w0, last, nil)
		pending := []<-chan error{result, next}
		for len(pending) > 0 {
			select {
			case job := <-w0.nextJob:
				sendResult(t, w0, job, nil)
			case job := <-w1.nextJob:
				sendResult(t, w1, job, nil)
			case err := <-pending[0]:
				require.NoError(t, err)
				pending = pending[1:]
			case <-time.After(time.Second):
				t.Fatal("queries did not finish")
			}
		}
	})
}

// TestWorkManagerQuarantineSkippedWhenPeersFull checks that a quarantined
// peer gets no work when a healthy peer has merely run out of room. The
// overflow waits for the healthy peer rather than going to the quarantined
// one.
func TestWorkManagerQuarantineSkippedWhenPeersFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wm, workers := startWorkManager(t, 2, nil, nil)
		defer func() { require.NoError(t, wm.Stop()) }()
		w0, w1 := workers[0], workers[1]

		quarantinePeer(t, wm, w0, w1)

		// More jobs than one peer may own at once.
		reqs := make([]*Request, querysync.DefaultMaxPeerOutstanding+2)
		for i := range reqs {
			reqs[i] = &Request{}
		}
		result := wm.Query(reqs, Timeout(time.Hour))
		for range reqs {
			job := recvJobOnlyFrom(t, w1, w0, result)
			sendResult(t, w1, job, nil)
		}
		requireQueryDone(t, result)
		requireNoJob(t, w0)
	})
}

// TestWorkerStateAvoidsBusyQuarantinedPeer checks that a quarantined peer
// busy with a last resort job is still avoided for new work, unless the job
// being placed has no other peer either.
func TestWorkerStateAvoidsBusyQuarantinedPeer(t *testing.T) {
	now := time.Now()
	d := &dispatcher{}
	busy := &activeWorker{
		activeJob:  &queryJob{},
		quarantine: now.Add(time.Minute),
	}

	state, avoid := d.workerState("p", busy, now, syncOpts{})
	require.Equal(t, querysync.PeerBusy, state)
	require.True(t, avoid)

	state, avoid = d.workerState(
		"p", busy, now, syncOpts{ignoreQuarantine: true},
	)
	require.Equal(t, querysync.PeerBusy, state)
	require.False(t, avoid)

	// Once the quarantine lapses, a busy peer is not avoided.
	busy.quarantine = now.Add(-time.Second)
	_, avoid = d.workerState("p", busy, now, syncOpts{})
	require.False(t, avoid)
}
