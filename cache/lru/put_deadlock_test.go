package lru

import (
	"errors"
	"testing"
	"time"
)

type toggleErrVal struct {
	size    uint64
	failErr bool
}

func (v *toggleErrVal) Size() (uint64, error) {
	if v.failErr {
		return 0, errors.New("size error")
	}
	return v.size, nil
}

func TestPutEvictErrorDoesNotLeakMutex(t *testing.T) {
	c := NewCache[string, *toggleErrVal](10)
	v1 := &toggleErrVal{size: 6}
	if _, err := c.Put("k1", v1); err != nil {
		t.Fatalf("unexpected error inserting k1: %v", err)
	}

	// Cause eviction of k1 to fail during the next Put.
	v1.failErr = true
	if _, err := c.Put("k2", &toggleErrVal{size: 6}); err == nil {
		t.Fatal("expected error when evicting k1 fails")
	}

	// Verify the mutex was unlocked by calling Len() with a short timeout.
	done := make(chan struct{})
	go func() {
		_ = c.Len()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("deadlock: Cache.Put leaked c.mtx when c.evict returned an error")
	}
}
