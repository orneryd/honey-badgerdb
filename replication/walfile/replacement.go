/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package walfile

import (
	"bufio"
	"errors"
	"fmt"
	"os"
)

// Replacement owns a private WAL rewrite until it is sealed and renamed.
// Its caller validates and encodes retained records and syncs the directory
// after publishing the replacement.
type Replacement struct {
	path   string
	file   *os.File
	writer *bufio.Writer
	sealed bool
}

// CreateReplacement opens a private file in the active WAL directory.
func CreateReplacement(dir string) (*Replacement, error) {
	file, err := os.CreateTemp(dir, ".wal-truncate-*")
	if err != nil {
		return nil, fmt.Errorf("wal: failed to create temp WAL: %w", err)
	}
	return &Replacement{path: file.Name(), file: file, writer: NewBuffer(file)}, nil
}

// Writer returns the private WAL buffer for encoding retained frames.
func (r *Replacement) Writer() *bufio.Writer { return r.writer }

// Seal flushes and syncs the new contents before releasing the handle.
func (r *Replacement) Seal() error {
	if r.file == nil {
		return errors.New("wal: temp WAL is no longer open")
	}
	if err := r.writer.Flush(); err != nil {
		return fmt.Errorf("wal: failed to flush temp WAL: %w", err)
	}
	if err := r.file.Sync(); err != nil {
		return fmt.Errorf("wal: failed to sync temp WAL: %w", err)
	}
	err := r.file.Close()
	r.file = nil
	if err != nil {
		return fmt.Errorf("wal: failed to close temp WAL: %w", err)
	}
	r.sealed = true
	return nil
}

// Publish renames a sealed replacement to path. A nil rename uses os.Rename.
// A successful rename transfers ownership of the new path to the caller.
func (r *Replacement) Publish(path string, rename func(string, string) error) error {
	if !r.sealed || r.path == "" {
		return errors.New("wal: publish requires a sealed and unpublished temp WAL")
	}
	if rename == nil {
		rename = os.Rename
	}
	if err := rename(r.path, path); err != nil {
		return err
	}
	r.path = ""
	return nil
}

// Discard closes and removes an unpublished rewrite.
func (r *Replacement) Discard() {
	if r.file != nil {
		_ = r.file.Close()
		r.file = nil
	}
	if r.path != "" {
		_ = os.Remove(r.path)
		r.path = ""
	}
}
