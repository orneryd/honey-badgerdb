/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

// Package walfile owns the physical files and buffers used by an embedded WAL.
// Record encoding, retention, and acknowledgment policy belong to the caller.
package walfile

import (
	"bufio"
	"io"
	"os"
	"sync"
)

// Active holds the append handle, its buffered writer, and the sync
// serialization gate. The caller serializes handle changes, buffer operations,
// and poison state. Sync accepts an already captured handle so it can run
// without that caller lock. An Active must not be copied after first use.
type Active struct {
	syncMu   sync.Mutex
	file     *os.File
	writer   *bufio.Writer
	target   io.Writer
	poisoned bool
}

// OpenAppend opens or creates a journal file for appending. Callers retain
// ownership of the handle until they install it.
func OpenAppend(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
}

// NewBuffer makes the standard 64 KiB WAL buffer for a file or other target.
func NewBuffer(target io.Writer) *bufio.Writer {
	return bufio.NewWriterSize(target, 64*1024)
}

// Install adopts a new append handle and a fresh buffer. The caller releases
// any old handle before installation and rebinds any writer-dependent encoder.
func (a *Active) Install(file *os.File) {
	a.file = file
	a.ResetWriter(file)
}

// Handle returns the current file for a consumer to capture or compare while
// holding its WAL lock. The handle may be retired before a deferred sync.
func (a *Active) Handle() *os.File { return a.file }

// Writer returns the current buffer for encoding frames under the WAL lock.
func (a *Active) Writer() *bufio.Writer { return a.writer }

// Target returns the underlying writer used for the active buffer.
func (a *Active) Target() io.Writer { return a.target }

// ResetWriter discards the old buffer and removes its sticky error. A nil
// target selects the active file. Codec-aware recovery must verify the
// durable prefix before discarding any buffered bytes.
func (a *Active) ResetWriter(target io.Writer) {
	if target == nil {
		target = a.file
	}
	a.target = target
	a.writer = NewBuffer(target)
	a.poisoned = false
}

// Flush transfers buffered bytes to the file without syncing it. A failed
// flush marks the writer poisoned until its caller repairs or replaces it.
func (a *Active) Flush() error {
	err := a.writer.Flush()
	if err != nil {
		a.poisoned = true
	}
	return err
}

// Poisoned reports whether the current writer needs recovery.
func (a *Active) Poisoned() bool { return a.poisoned }

// MarkPoisoned records an I/O failure observed outside Flush, for example
// when a caller's frame write fails during an implicit buffer flush.
func (a *Active) MarkPoisoned() { a.poisoned = true }

// Sync syncs the captured file and serializes the syscall with other syncs
// using this owner. The caller decides what a retired handle means.
func (a *Active) Sync(file *os.File) error {
	return a.SerializeSync(file.Sync)
}

// SerializeSync runs a physical sync operation under the same gate as Sync.
// The operation must not call Sync or SerializeSync again.
func (a *Active) SerializeSync(operation func() error) error {
	a.syncMu.Lock()
	defer a.syncMu.Unlock()
	return operation()
}

// Close releases the active handle. It retains the handle identity so that
// an overlapping sync can distinguish retirement from a shutdown. The caller
// must flush or sync as required before closing.
func (a *Active) Close() error { return a.file.Close() }
