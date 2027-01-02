package walfile

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAckQueueResolvesFlushBeforeSyncAndKeepsNewRequestsSeparate(t *testing.T) {
	var lock sync.Mutex
	var queue AckQueue[int]
	canDrain := make(chan struct{})
	flushed := make(chan struct{})
	syncGate := make(chan struct{})
	terminated := make(chan struct{})
	errorFromSync := errors.New("sync failed")
	seen := make(chan AckBatch[int], 2)
	start := func() error {
		go func() {
			defer close(terminated)
			<-canDrain
			queue.Run(&lock, func(batch AckBatch[int]) {
				seen <- batch
				batch.CompleteFlush(nil)
				if batch.NeedsSync() {
					close(flushed)
					lock.Unlock()
					<-syncGate
					lock.Lock()
					batch.CompleteSync(errorFromSync)
				}
			})
		}()
		return nil
	}
	wait := func(durable bool, record *int) <-chan error {
		ch := make(chan error, 1)
		go func() {
			lock.Lock()
			defer lock.Unlock()
			ch <- queue.WaitLocked(&lock, durable, record, start)
		}()
		return ch
	}
	record := 17
	flushResult := wait(false, &record)
	syncResult := wait(true, nil)
	require.Eventually(t, func() bool {
		lock.Lock()
		defer lock.Unlock()
		_, durable, records := queue.PendingLocked()
		return durable && records == 1
	}, 2*time.Second, time.Millisecond)

	close(canDrain)
	<-flushed
	require.NoError(t, <-flushResult)
	laterResult := wait(false, nil)
	require.Eventually(t, func() bool {
		lock.Lock()
		defer lock.Unlock()
		return queue.pending.FlushExisting
	}, 2*time.Second, time.Millisecond)
	select {
	case err := <-syncResult:
		t.Fatalf("durable waiter returned before sync finished: %v", err)
	default:
	}
	select {
	case err := <-laterResult:
		t.Fatalf("later waiter joined an in-flight batch: %v", err)
	default:
	}
	close(syncGate)
	require.ErrorIs(t, <-syncResult, errorFromSync)
	require.NoError(t, <-laterResult)
	first, second := <-seen, <-seen
	require.Equal(t, []*int{&record}, first.Records)
	require.True(t, first.NeedsSync())
	require.False(t, second.NeedsSync())
	require.True(t, second.FlushExisting)
	<-terminated
}
