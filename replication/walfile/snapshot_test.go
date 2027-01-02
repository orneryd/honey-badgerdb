package walfile

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSnapshotDirectorySyncFailureLeavesPublishedFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "checkpoint")
	wantErr := errors.New("forced directory sync failure")
	err := writeSnapshot(path, func(w io.Writer) error {
		_, err := io.WriteString(w, "new checkpoint")
		return err
	}, func(gotDir string) error {
		require.Equal(t, dir, gotDir)
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, "new checkpoint", string(got))
		return wantErr
	})
	require.ErrorIs(t, err, wantErr)
	_, err = os.Stat(path + ".tmp")
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestFileEncodingFailurePreservesPublishedFile(t *testing.T) {
	for name, publish := range map[string]func(string, func(io.Writer) error) error{
		"snapshot": WriteSnapshot,
		"private":  WritePrivateFile,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "checkpoint")
			require.NoError(t, publish(path, func(w io.Writer) error {
				_, err := io.WriteString(w, "prior checkpoint")
				return err
			}))
			wantErr := errors.New("encode failed")
			require.ErrorIs(t, publish(path, func(w io.Writer) error {
				_, err := io.WriteString(w, "incomplete checkpoint")
				require.NoError(t, err)
				return wantErr
			}), wantErr)
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "prior checkpoint", string(got))
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Len(t, entries, 1)
		})
	}
}
