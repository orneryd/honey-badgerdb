/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package paxos

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	badger "github.com/orneryd/hbdb"
)

// Config identifies a replica and its immutable voting membership. Replicas
// share a group and member list. Each durable replica uses its own directory.
type Config struct {
	Group      string
	Node       string
	Members    []string
	RPCTimeout time.Duration
	Bootstrap  bool // Set only when provisioning a new group on empty volumes.

	// StorageMode defaults to Durable. All voters in an ephemeral group must
	// use Ephemeral and have distinct process-lifetime identities.
	StorageMode StorageMode
	// EphemeralVoter is required only in Ephemeral mode. Its ID must equal Node.
	EphemeralVoter *EphemeralVoter
}

// Transport sends requests to other trusted group members.
type Transport interface {
	Exchange(ctx context.Context, peer string, request Request) (Response, error)
}

// Action is an operation in the peer protocol.
type Action string

const (
	Prepare Action = "prepare"
	Accept  Action = "accept"
	Learn   Action = "learn"
	Fetch   Action = "fetch"
)

// Request describes one peer operation. Applications use Submit and CatchUp.
type Request struct {
	Ephemeral bool `json:",omitempty"`
	Group     string
	Members   []string
	From      string
	Action    Action
	Slot      uint64
	Ballot    Ballot
	Command   *Command
}

// Response reports the result and highest promise for a slot. A fetched
// command was already chosen and applied by the responding replica.
type Response struct {
	Ephemeral bool `json:",omitempty"`
	Voter     string
	OK        bool
	Promise   Ballot
	Accepted  *Accepted
	Chosen    *Command
}

// Replica owns one locally applied copy of an ordered KV group.
type Replica struct {
	config    Config
	db        *badger.DB
	transport Transport
	proposal  chan struct{}
	mu        sync.RWMutex // Serializes votes, learning and memory-view publication.
	memory    map[string][]byte
	closed    bool // Protects memory reads after Close.
}

// Open opens a fixed-membership replica. The caller provides a trusted
// transport and stops serving it before closing the replica. Persistent
// voters retain their original directory. Ephemeral voters use a fresh
// process identity and empty directory options.
func Open(options badger.Options, config Config, transport Transport) (*Replica, error) {
	config.Members = slices.Clone(config.Members)
	slices.Sort(config.Members)
	if !validName(config.Group) || !validName(config.Node) ||
		len(config.Members) < 3 || len(config.Members)%2 == 0 ||
		!slices.Contains(config.Members, config.Node) || transport == nil || options.ReadOnly {
		return nil, fmt.Errorf("paxos: require a group, local voter, odd membership of at least three, writable store and transport")
	}
	for i, member := range config.Members {
		if !validName(member) || (i > 0 && config.Members[i-1] == member) {
			return nil, fmt.Errorf("paxos: invalid or duplicate voter %q", member)
		}
	}
	if config.RPCTimeout <= 0 {
		config.RPCTimeout = 300 * time.Millisecond
	}
	switch config.StorageMode {
	case Durable, DurableMemoryReads:
		if options.InMemory || config.EphemeralVoter != nil {
			return nil, fmt.Errorf("paxos: durable modes require writable disk and a durable voter identity")
		}
		options = options.WithSyncWrites(true)
	case Ephemeral:
		if config.EphemeralVoter.ID() != config.Node || options.Dir != "" || options.ValueDir != "" {
			return nil, fmt.Errorf("paxos: ephemeral mode requires a process voter and empty directory options")
		}
		if !config.EphemeralVoter.state.used.CompareAndSwap(false, true) {
			return nil, fmt.Errorf("paxos: ephemeral voter identity has already been opened")
		}
		options = options.WithInMemory(true).WithSyncWrites(false)
		config.Bootstrap = true
	default:
		return nil, fmt.Errorf("paxos: unknown storage mode %q", config.StorageMode)
	}
	db, err := badger.Open(options)
	if err != nil {
		return nil, err
	}
	// Every voter must be able to apply the protocol's maximum command
	// in one transaction, including both copies of its encoded metadata.
	if db.MaxBatchCount() < MaxMutations+8 || db.MaxBatchSize() < 4*MaxCommandBytes {
		err := fmt.Errorf("paxos: memtable too small for the replicated batch limit")
		return nil, errors.Join(err, db.Close())
	}
	group := identity{memberFormat, config.Group, config.Node, config.Members}
	if err := db.Update(func(txn *badger.Txn) error {
		stored, found, err := read[identity](txn, identityKey)
		if err != nil {
			return err
		}
		if found {
			if stored.Format != group.Format || stored.Node != group.Node || stored.Group != group.Group ||
				!slices.Equal(stored.Members, group.Members) {
				return fmt.Errorf("paxos: existing store belongs to another group, voter, membership or format")
			}
			return nil
		}
		if !config.Bootstrap {
			return fmt.Errorf("paxos: missing replica state; enable bootstrap only for a new group")
		}
		iter := txn.NewIterator(badger.DefaultIteratorOptions)
		defer iter.Close()
		iter.Rewind()
		if iter.Valid() {
			return fmt.Errorf("paxos: replica requires a dedicated, empty database on first open")
		}
		return write(txn, identityKey, group)
	}); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	replica := &Replica{config: config, db: db, transport: transport, proposal: make(chan struct{}, 1)}
	if config.StorageMode == DurableMemoryReads {
		replica.memory, err = readMemoryValues(db)
		if err != nil {
			return nil, errors.Join(err, db.Close())
		}
	}
	return replica, nil
}

func validName(value string) bool {
	return value != "" && len(value) <= 128 && utf8.ValidString(value) && !strings.ContainsAny(value, " \t\r\n/")
}

// Close releases the local replica. Stop application calls and the peer
// server before closing.
func (r *Replica) Close() error {
	if r.memory == nil {
		return r.db.Close()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	clear(r.memory)
	return r.db.Close()
}

// Get reads one key at the replica's locally applied revision. It may be
// stale across replicas. Call Submit with an empty batch before a fenced read.
func (r *Replica) Get(key []byte) ([]byte, error) {
	if !validKey(key) {
		return nil, fmt.Errorf("paxos: invalid key")
	}
	if r.memory != nil {
		r.mu.RLock()
		defer r.mu.RUnlock()
		if r.closed {
			return nil, badger.ErrDBClosed
		}
		value, exists := r.memory[string(key)]
		if !exists {
			return nil, ErrNotFound
		}
		return slices.Clone(value), nil
	}
	var value []byte
	err := r.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(valueKey(key))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		value, err = item.ValueCopy(nil)
		return err
	})
	return value, err
}

// Applied returns the local revision through which every decision was applied.
func (r *Replica) Applied() (uint64, error) {
	var applied uint64
	err := r.db.View(func(txn *badger.Txn) error {
		var err error
		applied, _, err = read[uint64](txn, appliedKey)
		return err
	})
	return applied, err
}

func (r *Replica) completed(command Command) (uint64, bool, error) {
	var prior receipt
	var exists bool
	err := r.db.View(func(txn *badger.Txn) error {
		var err error
		prior, exists, err = read[receipt](txn, requestKey(command.ID))
		return err
	})
	if err == nil && exists && !sameCommand(prior.Command, command) {
		err = ErrRequestConflict
	}
	return prior.Slot, exists, err
}

func (r *Replica) ballot(after Ballot) (Ballot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	number := Ballot{Node: r.config.Node}
	err := r.db.Update(func(txn *badger.Txn) error {
		current, _, err := read[uint64](txn, counterKey)
		if err != nil {
			return err
		}
		base := max(current, after.Round)
		if base == math.MaxUint64 {
			return fmt.Errorf("paxos: ballot space exhausted")
		}
		number.Round = base + 1
		return write(txn, counterKey, number.Round)
	})
	return number, err
}

// Handle processes one peer message. The transport must authenticate the
// sender as Request.From, including for Learn and Fetch.
func (r *Replica) Handle(request Request) (Response, error) {
	response, err := r.handle(request)
	response.Voter = r.config.Node
	response.Ephemeral = r.config.StorageMode == Ephemeral
	return response, err
}

func (r *Replica) handle(request Request) (Response, error) {
	if request.Ephemeral != (r.config.StorageMode == Ephemeral) ||
		request.Group != r.config.Group || !slices.Equal(request.Members, r.config.Members) ||
		request.Slot == 0 || !slices.Contains(r.config.Members, request.From) {
		return Response{}, fmt.Errorf("paxos: invalid group, sender or slot")
	}
	switch request.Action {
	case Fetch:
		var response Response
		err := r.db.View(func(txn *badger.Txn) error {
			chosen, ok, err := read[Command](txn, slotKey('d', request.Slot))
			if ok {
				response.Chosen = &chosen
			}
			return err
		})
		return response, err
	case Learn:
		if request.Command == nil {
			return Response{}, fmt.Errorf("paxos: missing decision")
		}
		if err := validateCommand(*request.Command); err != nil {
			return Response{}, err
		}
		_, err := r.learn(request.Slot, *request.Command)
		return Response{OK: true}, err
	case Prepare, Accept:
		if request.Ballot.Round == 0 || request.Ballot.Node != request.From {
			return Response{}, fmt.Errorf("paxos: invalid ballot")
		}
		if request.Action == Accept {
			if request.Command == nil {
				return Response{}, fmt.Errorf("paxos: missing proposal")
			}
			if err := validateCommand(*request.Command); err != nil {
				return Response{}, err
			}
		}
		return r.vote(request)
	default:
		return Response{}, fmt.Errorf("paxos: unknown action")
	}
}

func (r *Replica) vote(request Request) (Response, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var response Response
	err := r.db.Update(func(txn *badger.Txn) error {
		decided, exists, err := read[Command](txn, slotKey('d', request.Slot))
		if err != nil {
			return err
		}
		if exists {
			response.Chosen = &decided
			return nil
		}
		key := slotKey('v', request.Slot)
		state, _, err := read[vote](txn, key)
		if err != nil {
			return err
		}
		if request.Ballot.compare(state.Promise) < 0 {
			response.Promise = state.Promise
			return nil
		}
		state.Promise = request.Ballot
		if request.Action == Accept {
			if previous := state.Accepted; previous != nil && request.Ballot == previous.Ballot &&
				!sameCommand(previous.Command, *request.Command) {
				return fmt.Errorf("paxos: conflicting values in one ballot")
			}
			state.Accepted = &Accepted{Ballot: request.Ballot, Command: *request.Command}
		}
		response = Response{OK: true, Promise: state.Promise, Accepted: state.Accepted}
		return write(txn, key, state)
	})
	return response, err
}

// learn reports whether it installed this command's first receipt.
func (r *Replica) learn(slot uint64, command Command) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var updated bool
	err := r.db.Update(func(txn *badger.Txn) error {
		position, _, err := read[uint64](txn, appliedKey)
		if err != nil {
			return err
		}
		if slot <= position {
			previous, found, err := read[Command](txn, slotKey('d', slot))
			if err != nil {
				return err
			}
			if !found || !sameCommand(previous, command) {
				return fmt.Errorf("paxos: conflicting decided value at slot %d", slot)
			}
			return nil
		}
		if slot != position+1 {
			return fmt.Errorf("paxos: slot %d is ahead of local prefix %d", slot, position)
		}
		key := requestKey(command.ID)
		_, exists, err := read[receipt](txn, key)
		if err != nil {
			return err
		}
		if !exists {
			updated = true
			for _, mutation := range command.Mutations {
				if mutation.Delete {
					err = txn.Delete(valueKey(mutation.Key))
				} else {
					err = txn.Set(valueKey(mutation.Key), mutation.Value)
				}
				if err != nil {
					return err
				}
			}
			if err := write(txn, key, receipt{Slot: slot, Command: command}); err != nil {
				return err
			}
		}
		if err := write(txn, slotKey('d', slot), command); err != nil {
			return err
		}
		if err := txn.Delete(slotKey('v', slot)); err != nil {
			return err
		}
		return write(txn, appliedKey, slot)
	})
	if err == nil && updated && r.memory != nil {
		for _, mutation := range command.Mutations {
			key := string(mutation.Key)
			if mutation.Delete {
				delete(r.memory, key)
			} else {
				r.memory[key] = slices.Clone(mutation.Value)
			}
		}
	}
	return err == nil && updated, err
}

func (r *Replica) exchange(ctx context.Context, peer string, request Request) (Response, error) {
	request.From, request.Group, request.Members = r.config.Node, r.config.Group, slices.Clone(r.config.Members)
	request.Ephemeral = r.config.StorageMode == Ephemeral
	if peer == r.config.Node {
		return r.Handle(request)
	}
	response, err := r.transport.Exchange(ctx, peer, request)
	if err == nil && (response.Voter != peer || response.Ephemeral != request.Ephemeral) {
		return Response{}, fmt.Errorf("paxos: peer %q reported a different voter identity or storage mode", peer)
	}
	return response, err
}

func (r *Replica) collect(ctx context.Context, request Request, target int) []Response {
	ctx, cancel := context.WithTimeout(ctx, r.config.RPCTimeout)
	defer cancel()
	results := make(chan Response, len(r.config.Members))
	// A Learn notification follows successful local application in Submit.
	// Only the remote voters need that RPC.
	if request.Action == Learn {
		results <- Response{OK: true}
	} else {
		local, err := r.exchange(ctx, r.config.Node, request)
		if err != nil {
			local = Response{}
		}
		results <- local
	}
	for _, peer := range r.config.Members {
		if peer == r.config.Node {
			continue
		}
		go func() {
			response, err := r.exchange(ctx, peer, request)
			if err != nil {
				response = Response{}
			}
			results <- response
		}()
	}
	var responses []Response
	ok := 0
	for range r.config.Members {
		select {
		case response := <-results:
			if response.Chosen != nil {
				return []Response{response}
			}
			responses = append(responses, response)
			if response.OK {
				ok++
				if ok >= target {
					return responses
				}
			}
		case <-ctx.Done():
			return responses
		}
	}
	return responses
}

func (r *Replica) choose(ctx context.Context, slot uint64, command Command) (Command, error) {
	var rejected Ballot
	majority := len(r.config.Members)/2 + 1
	for ctx.Err() == nil {
		ballot, err := r.ballot(rejected)
		if err != nil {
			return Command{}, err
		}
		request := Request{Action: Prepare, Slot: slot, Ballot: ballot}
		responses := r.collect(ctx, request, majority)
		chosen := command
		var highest Ballot
		promises := 0
		for _, response := range responses {
			if response.Chosen != nil {
				return *response.Chosen, nil
			}
			if response.Promise.compare(rejected) > 0 {
				rejected = response.Promise
			}
			if !response.OK {
				continue
			}
			promises++
			if accepted := response.Accepted; accepted != nil && accepted.Ballot.compare(highest) > 0 {
				highest, chosen = accepted.Ballot, accepted.Command
			}
		}
		if promises >= majority {
			request.Action, request.Command = Accept, &chosen
			count := 0
			for _, response := range r.collect(ctx, request, majority) {
				if response.Chosen != nil {
					return *response.Chosen, nil
				}
				if response.Promise.compare(rejected) > 0 {
					rejected = response.Promise
				}
				if response.OK {
					count++
				}
			}
			if count >= majority {
				return chosen, nil
			}
		}
		timer := time.NewTimer(time.Duration(15+rand.IntN(70)) * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}
	return Command{}, errors.Join(ErrUnknownOutcome, ctx.Err())
}

// Submit orders command through a majority and applies every preceding slot
// locally before returning success. Retrying with the same ID and mutations
// returns the original successful slot. The caller should set a deadline.
func (r *Replica) Submit(ctx context.Context, command Command) (uint64, error) {
	if err := validateCommand(command); err != nil {
		return 0, err
	}
	// An in-flight transport can still finish after its round is canceled.
	// Keep its immutable proposal independent of caller-owned buffers.
	command.Mutations = slices.Clone(command.Mutations)
	for i := range command.Mutations {
		command.Mutations[i].Key = slices.Clone(command.Mutations[i].Key)
		command.Mutations[i].Value = slices.Clone(command.Mutations[i].Value)
	}
	select {
	case r.proposal <- struct{}{}:
		defer func() { <-r.proposal }()
	case <-ctx.Done():
		return 0, errors.Join(ErrUnknownOutcome, ctx.Err())
	}
	for ctx.Err() == nil {
		complete, exists, err := r.completed(command)
		if err != nil || exists {
			return complete, err
		}
		position, err := r.Applied()
		if err != nil {
			return 0, err
		}
		if position == math.MaxUint64 {
			return 0, fmt.Errorf("paxos: log space exhausted")
		}
		slot := position + 1
		chosen, err := r.choose(ctx, slot, command)
		if err != nil {
			return 0, err
		}
		firstReceipt, err := r.learn(slot, chosen)
		if err != nil {
			return 0, errors.Join(ErrUnknownOutcome, err)
		}
		// Notify all reachable learners after the quorum has chosen the value.
		r.collect(ctx, Request{Action: Learn, Slot: slot, Command: &chosen}, len(r.config.Members))
		if ctx.Err() == nil && firstReceipt && sameCommand(chosen, command) {
			// learn just committed the first receipt in this slot. The
			// next iteration would only re-read the same command.
			return slot, nil
		}
	}
	return 0, errors.Join(ErrUnknownOutcome, ctx.Err())
}

// CatchUp installs consecutive chosen entries from reachable replicas. Call
// it periodically and after restart. If none supplies the next slot, it
// returns the local watermark. This is not a linearizability barrier.
func (r *Replica) CatchUp(ctx context.Context) (uint64, error) {
	for ctx.Err() == nil {
		position, err := r.Applied()
		if err != nil || position == math.MaxUint64 {
			return position, err
		}
		slot := position + 1
		responses := r.collect(ctx, Request{Action: Fetch, Slot: slot}, len(r.config.Members))
		if len(responses) == 1 && responses[0].Chosen != nil {
			if _, err := r.learn(slot, *responses[0].Chosen); err != nil {
				return position, err
			}
			continue
		}
		return position, ctx.Err()
	}
	return 0, ctx.Err()
}
