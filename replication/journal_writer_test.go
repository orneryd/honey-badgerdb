/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package replication_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/orneryd/hbdb/replication"
	"github.com/stretchr/testify/require"
)

func TestJournalWriterBatchesAndDrainsInFIFOOrder(t *testing.T) {
	writer, err := replication.NewJournalWriter[int](4, 2, time.Hour)
	require.NoError(t, err)
	stop, done := make(chan struct{}), make(chan struct{})
	batches := make(chan []int, 4)
	go func() {
		defer close(done)
		writer.Run(stop, func(batch []int) {
			batches <- slices.Clone(batch)
		}, nil)
	}()
	defer func() {
		writer.CloseAdmission()
		close(stop)
		receive(t, done)
	}()
	require.NoError(t, writer.Enqueue(1))
	require.NoError(t, writer.Enqueue(2))
	require.Equal(t, []int{1, 2}, receive(t, batches))
	for _, value := range []int{3, 4, 5} {
		require.NoError(t, writer.Enqueue(value))
	}
	writer.CloseAdmission()
	require.ErrorIs(t, writer.Enqueue(6), replication.ErrJournalClosed)
	t.Cleanup(func() {
		close(batches)
		var received []int
		for batch := range batches {
			received = append(received, batch...)
		}
		require.Equal(t, []int{3, 4, 5}, received)
	})
}

func TestJournalWriterPeriodicallyFlushesPartialBatch(t *testing.T) {
	writer, err := replication.NewJournalWriter[int](1, 10, time.Millisecond)
	require.NoError(t, err)
	stop, done := make(chan struct{}), make(chan struct{})
	batches := make(chan []int, 1)
	go func() {
		defer close(done)
		writer.Run(stop, func(batch []int) {
			batches <- slices.Clone(batch)
		}, nil)
	}()
	defer func() {
		writer.CloseAdmission()
		close(stop)
		receive(t, done)
	}()
	require.NoError(t, writer.Enqueue(1))
	require.Equal(t, []int{1}, receive(t, batches))
}

func TestJournalWriterCloseJoinsSyncAndReportsItsFailure(t *testing.T) {
	writer, err := replication.NewJournalWriter[int](2, 2, time.Hour)
	require.NoError(t, err)
	stop, done := make(chan struct{}), make(chan struct{})
	records := make(chan []int, 1)
	go func() {
		defer close(done)
		writer.Run(stop, func(batch []int) {
			records <- slices.Clone(batch)
		}, nil)
	}()
	require.NoError(t, writer.Enqueue(1))
	syncing, release := make(chan struct{}), make(chan struct{})
	flushed := make(chan [2]error, 1)
	syncFailure := errors.New("physical sync")
	go func() {
		a, s := writer.Flush(func() error {
			close(syncing)
			<-release
			return syncFailure
		})
		flushed <- [2]error{a, s}
	}()
	defer func() {
		close(release)
		writer.CloseAdmission()
		close(stop)
		receive(t, done)
		require.Equal(t, [2]error{nil, syncFailure}, receive(t, flushed))
	}()
	receive(t, syncing)
	require.Equal(t, []int{1}, receive(t, records))
	closing, closed := make(chan struct{}), make(chan struct{})
	go func() {
		close(closing)
		writer.CloseAdmission()
		close(closed)
	}()
	receive(t, closing)
	select {
	case <-closed:
		t.Fatal("admission closed before the admitted sync completed")
	case <-time.After(20 * time.Millisecond):
	}
}

func TestJournalWriterDoesNotSyncAfterAppendFailure(t *testing.T) {
	writer, err := replication.NewJournalWriter[int](1, 1, time.Hour)
	require.NoError(t, err)
	stop, done := make(chan struct{}), make(chan struct{})
	appendFailure := errors.New("physical append")
	go func() {
		defer close(done)
		writer.Run(stop, func([]int) {}, func() error { return appendFailure })
	}()
	defer func() {
		writer.CloseAdmission()
		close(stop)
		receive(t, done)
	}()
	otherError := errors.New("unexpected sync")
	appendErr, syncErr := writer.Flush(func() error { return otherError })
	require.ErrorIs(t, appendErr, appendFailure)
	require.NoError(t, syncErr)
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for journal writer")
		var zero T
		return zero
	}
}
