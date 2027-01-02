/*
 * SPDX-FileCopyrightText: © 2027 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package walfile

import "sync"

// AckQueue groups journal flush and durable sync acknowledgements. Its zero
// value is ready to use. All queue transitions use the consumer's journal
// lock, so admission and journal mutation can share one critical section.
// The consumer owns journal encoding, rotation, and worker lifetime.
type AckQueue[T any] struct {
	pending AckBatch[T]
	running bool
}

type appendAck struct {
	done chan struct{}
	err  error
}

func (a *appendAck) complete(err error) {
	if a != nil {
		a.err = err
		close(a.done)
	}
}

// AckBatch describes one ordered batch of acknowledgement requests. Records
// must be appended before acknowledging the batch. Their waiting callers
// retain ownership of the records and their buffers until acknowledgement.
type AckBatch[T any] struct {
	Records       []*T
	FlushExisting bool

	flush   *appendAck
	durable *appendAck
}

// NeedsSync reports whether any caller is waiting for durable publication.
func (b AckBatch[T]) NeedsSync() bool { return b.durable != nil }

// CompleteFlush resolves the flush-only callers. The consumer calls it once
// after writing to the operating system, or with the error from that attempt.
func (b AckBatch[T]) CompleteFlush(err error) { b.flush.complete(err) }

// CompleteSync resolves durable callers. The consumer calls it once after
// the sync succeeds or returns the error that prevented durability.
func (b AckBatch[T]) CompleteSync(err error) { b.durable.complete(err) }

// PendingLocked reports the worker state and requests in the next batch.
// The caller holds the same journal lock used by WaitLocked and Run.
func (q *AckQueue[T]) PendingLocked() (running, durable bool, records int) {
	return q.running, q.pending.NeedsSync(), len(q.pending.Records)
}

// WaitLocked joins the next acknowledgement batch. If a worker is needed,
// start must enroll it and launch Run asynchronously, or return an error
// before any request is accepted. A nil record refers to the already appended
// journal prefix. The caller holds lock on entry and again when this returns.
// Waiting temporarily releases the lock and cannot cancel an accepted request.
func (q *AckQueue[T]) WaitLocked(lock sync.Locker, requireSync bool, record *T, start func() error) error {
	if !q.running {
		if err := start(); err != nil {
			return err
		}
		q.running = true
	}
	slot := &q.pending.flush
	if requireSync {
		slot = &q.pending.durable
	}
	if *slot == nil {
		*slot = &appendAck{done: make(chan struct{})}
	}
	ack := *slot
	if record != nil {
		q.pending.Records = append(q.pending.Records, record)
	} else if !requireSync {
		q.pending.FlushExisting = true
	}

	lock.Unlock()
	<-ack.done
	lock.Lock()
	return ack.err
}

// Run drains pending batches and retires the worker when the queue is empty.
// apply runs with lock held. It may release the lock during physical sync,
// then must reacquire it before returning. It resolves both acknowledgement
// classes before returning. Requests admitted during apply join another batch.
func (q *AckQueue[T]) Run(lock sync.Locker, apply func(AckBatch[T])) {
	lock.Lock()
	defer lock.Unlock()
	for q.pending.flush != nil || q.pending.durable != nil {
		batch := q.pending
		q.pending = AckBatch[T]{}
		apply(batch)
	}
	q.running = false
}
