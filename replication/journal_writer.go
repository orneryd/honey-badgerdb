/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

// Package replication provides embedded replication machinery for HBDB consumers.
package replication

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrJournalClosed indicates that admission has closed and the request was not queued.
var ErrJournalClosed = errors.New("replication journal admission closed")

type journalEntry[T any] struct {
	record  T
	barrier chan error
}

// JournalWriter owns a bounded FIFO for records and explicit flush barriers.
// Its consumer supplies physical append and sync operations.
type JournalWriter[T any] struct {
	queue    chan journalEntry[T]
	limit    int
	interval time.Duration

	admission sync.RWMutex
	sealed    bool

	mu       sync.Mutex
	records  []T
	barriers []chan error
}

// NewJournalWriter configures the queue capacity, a batch threshold and a
// periodic flush interval. Shutdown may collect a larger finite final batch.
func NewJournalWriter[T any](capacity, limit int, interval time.Duration) (*JournalWriter[T], error) {
	if capacity < 1 || limit < 1 || interval <= 0 {
		return nil, fmt.Errorf("replication journal writer requires positive queue capacity, batch limit, and interval")
	}
	return &JournalWriter[T]{
		queue: make(chan journalEntry[T], capacity),
		limit: limit, interval: interval, records: make([]T, 0, limit),
	}, nil
}

// Enqueue transfers a record to the FIFO. A full queue applies backpressure.
func (w *JournalWriter[T]) Enqueue(record T) error {
	w.admission.RLock()
	defer w.admission.RUnlock()
	if w.sealed {
		return ErrJournalClosed
	}
	w.queue <- journalEntry[T]{record: record}
	return nil
}

// Flush waits until the batch containing its FIFO barrier has finished, then
// calls sync. It returns admission or append failure as its first result and
// physical sync failure as its second result. The writer stays live and CloseAdmission
// waits until this sync callback returns. The consumer serializes sync with
// physical appends as required by its storage format.
func (w *JournalWriter[T]) Flush(sync func() error) (appendErr, syncErr error) {
	w.admission.RLock()
	defer w.admission.RUnlock()
	if w.sealed {
		return ErrJournalClosed, nil
	}
	barrier := make(chan error, 1)
	w.queue <- journalEntry[T]{barrier: barrier}
	if err := <-barrier; err != nil {
		return err, nil
	}
	return nil, sync()
}

// CloseAdmission stops admitting new entries and waits for existing queue
// sends and flushes. Signal the consumer's stop channel after this returns.
func (w *JournalWriter[T]) CloseAdmission() {
	w.admission.Lock()
	defer w.admission.Unlock()
	w.sealed = true
}

// Queued reports the number of entries still waiting in the channel.
func (w *JournalWriter[T]) Queued() int { return len(w.queue) }

// Pending reports the number of collected entries awaiting a flush.
func (w *JournalWriter[T]) Pending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.records) + len(w.barriers)
}

// Run consumes queue entries and calls write with a FIFO batch of records.
// A barrier-only batch calls write with an empty slice. write must finish
// using the slice before it returns. After a barrier batch, appendError
// reports any retained append failure, or can be nil if there is none.
// Call Run once. Signal stop only after CloseAdmission returns.
// Run then drains accepted entries before returning.
func (w *JournalWriter[T]) Run(stop <-chan struct{}, write func([]T), appendError func() error) {
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			w.flush(true, write, appendError)
			return
		case entry := <-w.queue:
			w.mu.Lock()
			w.collect(entry)
			full := len(w.records)+len(w.barriers) >= w.limit
			w.mu.Unlock()
			if full {
				w.flush(false, write, appendError)
			}
		case <-ticker.C:
			w.flush(false, write, appendError)
		}
	}
}

// collect runs with mu held.
func (w *JournalWriter[T]) collect(entry journalEntry[T]) {
	if entry.barrier != nil {
		w.barriers = append(w.barriers, entry.barrier)
	} else {
		w.records = append(w.records, entry.record)
	}
}

func (w *JournalWriter[T]) flush(drain bool, write func([]T), appendError func() error) {
	w.mu.Lock()
	if drain {
		w.drain()
	}
	records, barriers := w.records, w.barriers
	w.records, w.barriers = w.records[:0], w.barriers[:0]
	w.mu.Unlock()

	if len(records)+len(barriers) == 0 {
		return
	}
	write(records)
	for _, barrier := range barriers {
		var err error
		if appendError != nil {
			err = appendError()
		}
		barrier <- err
	}
	clear(records)
	clear(barriers)
}

// drain runs with mu held after admission is sealed.
func (w *JournalWriter[T]) drain() {
	for {
		select {
		case entry := <-w.queue:
			w.collect(entry)
		default:
			return
		}
	}
}
