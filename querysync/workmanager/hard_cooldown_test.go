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

// newOwnedWorkDispatcher returns a dispatcher over the given workers, for
// tests that call dispatchOwnedWork directly.
func newOwnedWorkDispatcher(workers map[string]*activeWorker) *dispatcher {
	ranking := &mockPeerRanking{}
	ranking.setLess(func(i, j string) bool {
		return i < j
	})

	d := newDispatcher(&peerWorkManager{
		cfg:  &Config{Ranking: ranking},
		quit: make(chan struct{}),
	}, nil)
	d.workers = workers

	return d
}

// newOwnedWorkWorker returns a worker for the given peer whose mock accepts
// one job without a reader.
func newOwnedWorkWorker(addr string) (*activeWorker, *mockWorker) {
	peer := &mockPeer{addr: addr, quit: make(chan struct{})}
	mock := &mockWorker{peer: peer, nextJob: make(chan *queryJob, 1)}

	return &activeWorker{w: mock, peer: peer}, mock
}

// TestDispatchOwnedWorkRunsHardCooldownPeer checks that an idle peer in hard
// cooldown is sent the work it owns. It only owns work that was given to it
// as a last resort, since what it had queued went back to the global queue
// when the cooldown began.
func TestDispatchOwnedWorkRunsHardCooldownPeer(t *testing.T) {
	t.Parallel()

	worker, mock := newOwnedWorkWorker("a")
	worker.hardCooldown = time.Now().Add(time.Minute)
	job := &queryJob{index: 1, timeout: minQueryTimeout}
	worker.localWork = []*queryJob{job}

	d := newOwnedWorkDispatcher(map[string]*activeWorker{"a": worker})

	require.True(t, d.dispatchOwnedWork())
	require.Same(t, job, <-mock.nextJob)
	require.Same(t, job, worker.activeJob)
	require.Empty(t, worker.localWork)
}

// TestDispatchOwnedWorkStrictCooldownPeerWaits checks that a peer in strict
// cooldown is not sent work, not even work it owns.
func TestDispatchOwnedWorkStrictCooldownPeerWaits(t *testing.T) {
	t.Parallel()

	worker, mock := newOwnedWorkWorker("a")
	until := time.Now().Add(time.Minute)
	worker.hardCooldown, worker.strictCooldown = until, until
	worker.localWork = []*queryJob{{index: 1, timeout: minQueryTimeout}}

	d := newOwnedWorkDispatcher(map[string]*activeWorker{"a": worker})

	require.False(t, d.dispatchOwnedWork())
	require.Empty(t, mock.nextJob)
	require.Nil(t, worker.activeJob)
	require.Len(t, worker.localWork, 1)
}

// TestDispatchOwnedWorkHardCooldownPeerDoesNotSteal checks that an idle peer
// in hard cooldown that owns nothing does not take work from another peer's
// queue.
func TestDispatchOwnedWorkHardCooldownPeerDoesNotSteal(t *testing.T) {
	t.Parallel()

	cooled, cooledMock := newOwnedWorkWorker("a")
	cooled.hardCooldown = time.Now().Add(time.Minute)

	donor, _ := newOwnedWorkWorker("b")
	donor.activeJob = &queryJob{index: 1, timeout: minQueryTimeout}
	donor.localWork = []*queryJob{
		{index: 2, timeout: minQueryTimeout},
		{index: 3, timeout: minQueryTimeout},
		{index: 4, timeout: minQueryTimeout},
	}

	d := newOwnedWorkDispatcher(map[string]*activeWorker{
		"a": cooled, "b": donor,
	})

	require.False(t, d.dispatchOwnedWork())
	require.Empty(t, cooledMock.nextJob)
	require.Empty(t, cooled.localWork)
	require.Len(t, donor.localWork, 3)
}

// TestWorkManagerOnlyPeerRunsQueuedWorkAfterTimeout checks that when the only
// peer times out with more jobs waiting, it gets the retry and the waiting
// jobs as a last resort, and runs each of them once.
func TestWorkManagerOnlyPeerRunsQueuedWorkAfterTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wm, workers := startWorkManager(t, 1, nil, nil)
		defer func() { require.NoError(t, wm.Stop()) }()
		w := workers[0]

		const numJobs = 4
		start := time.Now()
		result := wm.Query([]*Request{{}, {}, {}, {}})

		// The first job times out while the others wait behind it.
		first := recvJob(t, w, result)
		sendResult(t, w, first, ErrQueryTimeout)

		// The peer runs the retry and every other job exactly once.
		seen := make(map[uint64]int)
		for range numJobs {
			job := recvJob(t, w, result)
			seen[job.index]++
			sendResult(t, w, job, nil)
		}
		requireQueryDone(t, result)
		requireNoJob(t, w)

		require.Len(t, seen, numJobs)
		require.Equal(t, 1, seen[first.index])
		require.Less(t, time.Since(start), failedPeerCooldown)
	})
}

// TestAssignQueuedWorkWaitsForSendBlockedPeer checks that a job waits for a
// healthy peer that is only waiting for its worker to take a job, rather than
// going to a peer in hard cooldown. The healthy peer is retried within
// scheduleRetryInterval.
func TestAssignQueuedWorkWaitsForSendBlockedPeer(t *testing.T) {
	t.Parallel()

	healthy, _ := newOwnedWorkWorker("a")
	cooled, _ := newOwnedWorkWorker("b")
	until := time.Now().Add(time.Minute)
	cooled.cooldown, cooled.hardCooldown = until, until

	d := newOwnedWorkDispatcher(map[string]*activeWorker{
		"a": healthy, "b": cooled,
	})
	d.sendBlocked["a"] = struct{}{}

	job := &queryJob{index: 1, timeout: minQueryTimeout}
	d.work.Push(job)
	d.queries[job.index] = 1

	require.False(t, d.assignQueuedWork())
	require.Empty(t, cooled.localWork)
	require.Empty(t, healthy.localWork)

	next, ok := d.work.Peek()
	require.True(t, ok)
	require.Same(t, job, next)
}

// TestAssignQueuedWorkAvoidsBusyHardCooldownPeer checks that a peer in hard
// cooldown that is busy with a job it took as a last resort gets no more work
// while a healthy peer can take it, even a healthy peer with more queued.
func TestAssignQueuedWorkAvoidsBusyHardCooldownPeer(t *testing.T) {
	t.Parallel()

	cooled, _ := newOwnedWorkWorker("a")
	until := time.Now().Add(time.Minute)
	cooled.cooldown, cooled.hardCooldown = until, until
	cooled.activeJob = &queryJob{index: 1, timeout: minQueryTimeout}

	healthy, _ := newOwnedWorkWorker("b")
	healthy.activeJob = &queryJob{index: 2, timeout: minQueryTimeout}
	healthy.localWork = []*queryJob{{index: 3, timeout: minQueryTimeout}}

	d := newOwnedWorkDispatcher(map[string]*activeWorker{
		"a": cooled, "b": healthy,
	})

	job := &queryJob{index: 4, timeout: minQueryTimeout}
	d.work.Push(job)
	d.queries[job.index] = 1

	require.True(t, d.assignQueuedWork())
	require.Empty(t, cooled.localWork)
	require.Len(t, healthy.localWork, 2)
	require.Same(t, job, healthy.localWork[1])
}
