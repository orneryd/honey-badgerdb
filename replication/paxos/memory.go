/*
 * SPDX-FileCopyrightText: © 2027 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package paxos

import (
	"crypto/rand"
	"sync/atomic"

	badger "github.com/orneryd/hbdb"
)

// StorageMode selects how a fixed-membership group holds its state.
type StorageMode string

const (
	// Durable uses the disk-backed HBDB store for consensus and reads.
	Durable StorageMode = ""
	// DurableMemoryReads serves local reads from a memory view of the durable KV store.
	DurableMemoryReads StorageMode = "durable_memory_reads"
	// Ephemeral keeps data and votes in memory for one process cohort.
	Ephemeral StorageMode = "ephemeral"
)

type ephemeralVoterState struct {
	id   string
	used atomic.Bool
}

// EphemeralVoter is a one-use process-local identity. Copies share the same
// admission state. A replacement process must mint a different identity and
// therefore cannot join the old group's fixed voting membership.
type EphemeralVoter struct {
	state *ephemeralVoterState
}

// NewEphemeralVoter allocates an identity for one ephemeral replica. Exchange
// the resulting IDs among the processes before configuring their transport
// and opening the group.
func NewEphemeralVoter() *EphemeralVoter {
	return &EphemeralVoter{state: &ephemeralVoterState{id: "cache-" + rand.Text()}}
}

// ID is the process-lifetime name used for membership and peer authorization.
func (v *EphemeralVoter) ID() string {
	if v == nil || v.state == nil {
		return ""
	}
	return v.state.id
}

func readMemoryValues(db *badger.DB) (map[string][]byte, error) {
	values := make(map[string][]byte)
	err := db.View(func(tx *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{valueKeyPrefix}
		iter := tx.NewIterator(opts)
		defer iter.Close()
		for iter.Rewind(); iter.Valid(); iter.Next() {
			item := iter.Item()
			value, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			values[string(item.Key()[1:])] = value
		}
		return nil
	})
	return values, err
}
