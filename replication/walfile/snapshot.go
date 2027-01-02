/*
 * SPDX-FileCopyrightText: © 2027 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package walfile

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// WriteSnapshot atomically replaces path with an encoded replication snapshot.
// It creates parent directories as needed and syncs both the file and its
// directory. The caller serializes writes to the same path and owns the format.
// A directory sync error can occur after the replacement has become visible.
func WriteSnapshot(path string, encode func(io.Writer) error) error {
	return writeSnapshot(path, encode, SyncDir)
}

func writeSnapshot(path string, encode func(io.Writer) error, syncDirectory func(string) error) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("wal: failed to create snapshot directory: %w", err)
	}
	tmpPath := path + ".tmp"
	file, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("wal: failed to create snapshot file: %w", err)
	}
	renamed := false
	defer func() {
		_ = file.Close()
		if !renamed {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := encode(file); err != nil {
		return fmt.Errorf("wal: failed to encode snapshot: %w", err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("wal: failed to sync snapshot: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("wal: failed to close snapshot: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("wal: failed to rename snapshot: %w", err)
	}
	renamed = true
	if err := syncDirectory(dir); err != nil {
		return fmt.Errorf("wal: failed to sync snapshot directory: %w", err)
	}
	return nil
}

// WritePrivateFile durably replaces a small replication metadata file through
// a private temporary file owned by the WAL replacement machinery. The parent
// directory must exist. After a directory sync error the new file may already
// be visible. The caller owns the encoding and serializes updates to path.
func WritePrivateFile(path string, encode func(io.Writer) error) error {
	dir := filepath.Dir(path)
	replacement, err := CreateReplacement(dir)
	if err != nil {
		return fmt.Errorf("create: %w", err)
	}
	defer replacement.Discard()
	if err := encode(replacement.Writer()); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if err := replacement.Seal(); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if err := replacement.Publish(path, nil); err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	if err := SyncDir(dir); err != nil {
		return fmt.Errorf("sync directory: %w", err)
	}
	return nil
}
