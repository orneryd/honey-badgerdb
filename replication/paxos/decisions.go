/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package paxos

import (
	"fmt"

	badger "github.com/orneryd/hbdb"
)

// Decision is an entry in the local, contiguous chosen log. A consumer must
// advance past every slot. If FirstForRequest is false, the request ID already
// appeared and the entry has no KV effect.
type Decision struct {
	Slot            uint64
	Command         Command
	FirstForRequest bool
}

// ReadDecisions returns up to limit consecutive local decisions after the
// supplied slot, starting at slot 1 for after=0. Limit must be between 1 and
// 64. The returned commands are owned by the caller. Call CatchUp to learn
// further decisions from peers. This is a local snapshot, not a quorum read.
//
// An application that materializes these decisions elsewhere must persist its
// own consumed cursor with its effects. HBDB's applied watermark covers HBDB
// state only.
func (r *Replica) ReadDecisions(after uint64, limit int) ([]Decision, error) {
	if limit < 1 || limit > 64 {
		return nil, fmt.Errorf("paxos: decision limit must be between 1 and 64")
	}
	var decisions []Decision
	err := r.db.View(func(txn *badger.Txn) error {
		applied, _, err := read[uint64](txn, appliedKey)
		if err != nil || after >= applied {
			return err
		}
		count := min(uint64(limit), applied-after)
		decisions = make([]Decision, 0, count)
		for offset := uint64(1); offset <= count; offset++ {
			slot := after + offset
			command, found, err := read[Command](txn, slotKey('d', slot))
			if err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("paxos: missing decision at applied slot %d", slot)
			}
			first, found, err := read[receipt](txn, requestKey(command.ID))
			if err != nil {
				return err
			}
			if !found || first.Slot == 0 || first.Slot > slot {
				return fmt.Errorf("paxos: missing first receipt for applied slot %d", slot)
			}
			decisions = append(decisions, Decision{
				Slot: slot, Command: command, FirstForRequest: first.Slot == slot,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return decisions, nil
}
