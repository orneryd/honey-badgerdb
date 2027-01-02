/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

// Package paxos implements a fixed-membership, replicated HBDB key-value group.
// Writes submitted at any voter are ordered through a Paxos quorum.
package paxos

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	badger "github.com/orneryd/hbdb"
)

const (
	// MaxCommandBytes limits the encoded size of an atomic write batch.
	MaxCommandBytes = 128 << 10
	// MaxMutations limits the number of entries in one atomic write batch.
	MaxMutations        = 512
	memberFormat        = 1
	valueKeyPrefix byte = 1
)

var (
	// ErrUnknownOutcome means a caller may retry using the same request ID.
	ErrUnknownOutcome = errors.New("paxos: outcome unknown")
	// ErrRequestConflict means a request ID was committed with different mutations.
	ErrRequestConflict = errors.New("paxos: request ID already used with different mutations")
	// ErrNotFound means a key is absent from the local replica.
	ErrNotFound = errors.New("paxos: key not found")
)

// Mutation is a put or delete. The replicated batch is applied atomically.
type Mutation struct {
	Key    []byte
	Value  []byte
	Delete bool
}

// Command gives one atomic batch a caller-supplied retry identity. An empty
// batch acts as a read barrier when Submit returns.
type Command struct {
	ID        string
	Mutations []Mutation
}

// Ballot orders proposal rounds; Node breaks ties between proposers.
type Ballot struct {
	Round uint64
	Node  string
}

func (b Ballot) compare(other Ballot) int {
	if b.Round < other.Round {
		return -1
	}
	if b.Round > other.Round {
		return 1
	}
	if b.Node < other.Node {
		return -1
	}
	if b.Node > other.Node {
		return 1
	}
	return 0
}

// Accepted records a slot value and its acceptance ballot.
type Accepted struct {
	Ballot  Ballot
	Command Command
}

type vote struct {
	Promise  Ballot
	Accepted *Accepted
}

type receipt struct {
	Slot    uint64
	Command Command
}

type identity struct {
	Format  int
	Group   string
	Node    string
	Members []string
}

var (
	identityKey = []byte{0, 'i'}
	appliedKey  = []byte{0, 'a'}
	counterKey  = []byte{0, 'b'}
)

func slotKey(kind byte, slot uint64) []byte {
	key := make([]byte, 10)
	key[1] = kind
	binary.BigEndian.PutUint64(key[2:], slot)
	return key
}

func requestKey(id string) []byte {
	return append([]byte{0, 'r'}, id...)
}

func valueKey(key []byte) []byte {
	return append([]byte{valueKeyPrefix}, key...)
}

func validKey(key []byte) bool { return len(key) > 0 && len(key) <= 4096 }

func validateCommand(command Command) error {
	if len(command.ID) == 0 || len(command.ID) > 256 || !utf8.ValidString(command.ID) {
		return fmt.Errorf("paxos: request ID must be 1–256 bytes")
	}
	if len(command.Mutations) > MaxMutations {
		return fmt.Errorf("paxos: command exceeds %d mutations", MaxMutations)
	}
	size := len(command.ID)
	for _, mutation := range command.Mutations {
		if !validKey(mutation.Key) || (mutation.Delete && len(mutation.Value) != 0) {
			return fmt.Errorf("paxos: invalid mutation")
		}
		size += len(mutation.Key) + len(mutation.Value) + 1
		if size > MaxCommandBytes {
			return fmt.Errorf("paxos: command exceeds %d bytes", MaxCommandBytes)
		}
	}
	encoded, err := json.Marshal(command)
	if err != nil {
		return err
	}
	if len(encoded) > MaxCommandBytes {
		return fmt.Errorf("paxos: command exceeds %d encoded bytes", MaxCommandBytes)
	}
	return nil
}

func sameCommand(a, b Command) bool {
	return a.ID == b.ID && slices.EqualFunc(a.Mutations, b.Mutations, func(a, b Mutation) bool {
		return slices.Equal(a.Key, b.Key) && slices.Equal(a.Value, b.Value) && a.Delete == b.Delete
	})
}

func read[T any](txn *badger.Txn, key []byte) (T, bool, error) {
	var value T
	item, err := txn.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return value, false, nil
	}
	if err != nil {
		return value, false, err
	}
	err = item.Value(func(bytes []byte) error { return json.Unmarshal(bytes, &value) })
	return value, err == nil, err
}

func write(txn *badger.Txn, key []byte, value any) error {
	encoded, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return txn.Set(key, encoded)
}
