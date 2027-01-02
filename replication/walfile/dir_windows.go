//go:build windows

/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package walfile

import (
	"fmt"
	"os"
)

// SyncDir preserves the Windows WAL policy of checking metadata paths without
// calling directory FlushFileBuffers. File data still uses normal File.Sync.
func SyncDir(dir string) error {
	if _, err := os.Stat(dir); err != nil {
		return fmt.Errorf("wal: directory does not exist: %w", err)
	}
	return nil
}
