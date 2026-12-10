package workmanager

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// TestWorkManagerOnlyPeerRetriedAfterTimeout checks that a timeout of the only
// peer does not hold back its retry or other queries, and that the query still
// succeeds within the default batch timeout.
func TestWorkManagerOnlyPeerRetriedAfterTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wm, workers := startWorkManager(t, 1, nil, nil)
		defer func() { require.NoError(t, wm.Stop()) }()
		w := workers[0]

		// The query uses the default batch timeout, as GetBlock and
		// GetCFilter do.
		start := time.Now()
		result := wm.Query([]*Request{{}})
		job := recvJob(t, w, result)
		firstTimeout := job.timeout
		sendResult(t, w, job, ErrQueryTimeout)
		synctest.Wait()

		// A query for something else arrives while the peer is still
		// in hard cooldown.
		other := wm.Query([]*Request{{}})

		// The retry goes straight back to the peer, with a longer
		// timeout than the first attempt had.
		retry := recvJob(t, w, result)
		require.Greater(t, retry.timeout, firstTimeout)
		sendResult(t, w, retry, nil)
		requireQueryDone(t, result)
		require.Less(t, time.Since(start), failedPeerCooldown)

		// The other query is not held back either.
		sendResult(t, w, recvJob(t, w, other), nil)
		requireQueryDone(t, other)
		require.Less(t, time.Since(start), failedPeerCooldown)
	})
}

// TestWorkManagerHardCooldownIsLastResort checks that a peer in hard cooldown
// is not given new work while a healthy peer can take it.
func TestWorkManagerHardCooldownIsLastResort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wm, workers := startWorkManager(t, 2, nil, nil)
		defer func() { require.NoError(t, wm.Stop()) }()
		w0, w1 := workers[0], workers[1]

		// mock0 ranks first, times out, and mock1 answers the retry.
		result := wm.Query([]*Request{{}}, NoRetryMax())
		sendResult(t, w0, recvJob(t, w0, result), ErrQueryTimeout)
		sendResult(t, w1, recvJob(t, w1, result), nil)
		requireQueryDone(t, result)

		// While mock0 is in hard cooldown, new work goes to mock1,
		// even though mock0 is idle.
		for i := 0; i < 3; i++ {
			next := wm.Query([]*Request{{}})
			job := recvJobOnlyFrom(t, w1, w0, next)
			sendResult(t, w1, job, nil)
			requireQueryDone(t, next)
		}
	})
}

// TestWorkManagerOnlyPeerNotFoundKeepsCooldown checks that a notfound reply
// from the only peer is not retried against it at once: such a failure
// returns as fast as the peer answers, so its cooldown is never relaxed.
func TestWorkManagerOnlyPeerNotFoundKeepsCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wm, workers := startWorkManager(t, 1, nil, nil)
		defer func() { require.NoError(t, wm.Stop()) }()
		w := workers[0]

		result := wm.Query(
			[]*Request{{}}, Timeout(time.Hour), NoRetryMax(),
		)
		job := recvJob(t, w, result)
		sendResult(t, w, job, ErrPeerNotFound)
		synctest.Wait()
		requireNoJob(t, w)

		time.Sleep(failedPeerCooldown + time.Second)
		synctest.Wait()
		sendResult(t, w, recvJob(t, w, result), nil)
		requireQueryDone(t, result)
	})
}
