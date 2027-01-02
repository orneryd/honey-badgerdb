/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package walfile_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/hbdb/replication/walfile"
	"github.com/stretchr/testify/require"
)

func TestActivePreservesOpaqueRecordsAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	var active walfile.Active
	for _, contents := range [][]byte{{0, 0xff, 2}, {3, 0, 4}} {
		handle, err := walfile.OpenAppend(path)
		require.NoError(t, err)
		active.Install(handle)
		_, err = active.Writer().Write(contents)
		require.NoError(t, err)
		require.NoError(t, active.Flush())
		require.NoError(t, active.Sync(handle))
		require.NoError(t, active.Close())
	}
	contents, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte{0, 0xff, 2, 3, 0, 4}, contents)
}

type failedWriter struct{}

func (failedWriter) Write([]byte) (int, error) { return 0, os.ErrPermission }

func TestActiveFlushFailurePoisonsBufferUntilReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	handle, err := walfile.OpenAppend(path)
	require.NoError(t, err)
	var active walfile.Active
	active.Install(handle)
	defer active.Close()

	active.ResetWriter(failedWriter{})
	_, err = active.Writer().WriteString("discarded")
	require.NoError(t, err)
	require.ErrorIs(t, active.Flush(), os.ErrPermission)
	require.True(t, active.Poisoned())
	active.ResetWriter(nil)
	require.False(t, active.Poisoned())
	_, err = active.Writer().WriteString("retained")
	require.NoError(t, err)
	require.NoError(t, active.Flush())
	require.NoError(t, active.Sync(handle))
	contents, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "retained", string(contents))
}

func TestReplacementSeparatesSealRenameAndDirectorySync(t *testing.T) {
	dir := t.TempDir()
	active := filepath.Join(dir, "wal.log")
	require.NoError(t, os.WriteFile(active, []byte("old"), 0600))
	replacement, err := walfile.CreateReplacement(dir)
	require.NoError(t, err)
	defer replacement.Discard()
	_, err = replacement.Writer().WriteString("new")
	require.NoError(t, err)
	require.Error(t, replacement.Publish(active, nil))
	require.NoError(t, replacement.Seal())
	refusal := errors.New("rename refused")
	require.ErrorIs(t, replacement.Publish(active, func(string, string) error { return refusal }), refusal)
	before, err := os.ReadFile(active)
	require.NoError(t, err)
	require.Equal(t, "old", string(before))
	require.NoError(t, replacement.Publish(active, nil))
	require.NoError(t, walfile.SyncDir(dir))
	replacement.Discard()
	after, err := os.ReadFile(active)
	require.NoError(t, err)
	require.Equal(t, "new", string(after))
}
