/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package paxos

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	badger "github.com/orneryd/hbdb"
	"github.com/stretchr/testify/require"
)

type testNetwork struct {
	mu       sync.RWMutex
	replicas map[string]*Replica
}

func (n *testNetwork) Exchange(ctx context.Context, peer string, request Request) (Response, error) {
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	replica := n.replicas[peer]
	if replica == nil {
		return Response{}, fmt.Errorf("test voter %s is offline", peer)
	}
	return replica.Handle(request)
}

func (n *testNetwork) remove(t *testing.T, name string) {
	t.Helper()
	n.mu.Lock()
	replica := n.replicas[name]
	delete(n.replicas, name)
	n.mu.Unlock()
	if replica != nil {
		require.NoError(t, replica.Close())
	}
}

type cluster struct {
	directory string
	network   *testNetwork
	opened    map[string]bool
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	return &cluster{directory: t.TempDir(), opened: make(map[string]bool), network: &testNetwork{replicas: map[string]*Replica{}}}
}

func (c *cluster) start(t *testing.T, name string) *Replica {
	t.Helper()
	r, err := Open(badger.DefaultOptions(filepath.Join(c.directory, name)).WithLogger(nil), Config{
		Group: "cluster", Node: name, Members: []string{"a", "b", "c"}, RPCTimeout: 100 * time.Millisecond, Bootstrap: !c.opened[name],
	}, c.network)
	require.NoError(t, err)
	c.opened[name] = true
	c.network.mu.Lock()
	c.network.replicas[name] = r
	c.network.mu.Unlock()
	t.Cleanup(func() { c.network.remove(t, name) })
	return r
}

func put(id, value string) Command {
	return Command{ID: id, Mutations: []Mutation{{Key: []byte(id), Value: []byte(value)}}}
}

func TestConcurrentIngressSurvivesLossAndRejoins(t *testing.T) {
	cluster := newCluster(t)
	a, b := cluster.start(t, "a"), cluster.start(t, "b")
	cluster.start(t, "c")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	const each = 8
	errorsFound := make(chan error, 2*each)
	var writers sync.WaitGroup
	for index, r := range []*Replica{a, b} {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for i := range each {
				key := fmt.Sprintf("key-%d-%d", index, i)
				_, err := r.Submit(ctx, put(key, key))
				errorsFound <- err
			}
		}()
	}
	writers.Wait()
	close(errorsFound)
	for err := range errorsFound {
		require.NoError(t, err)
	}

	cluster.network.remove(t, "a")
	slot, err := b.Submit(ctx, put("later", "survived"))
	require.NoError(t, err)
	require.Equal(t, uint64(each*2+1), slot)
	a = cluster.start(t, "a")
	applied, err := a.CatchUp(ctx)
	require.NoError(t, err)
	require.Equal(t, slot, applied)
	for index := range 2 {
		for i := range each {
			key := fmt.Sprintf("key-%d-%d", index, i)
			value, err := a.Get([]byte(key))
			require.NoError(t, err)
			require.Equal(t, key, string(value))
		}
	}
	value, err := a.Get([]byte("later"))
	require.NoError(t, err)
	require.Equal(t, "survived", string(value))
	replayed, err := a.Submit(ctx, put("later", "survived"))
	require.NoError(t, err)
	require.Equal(t, slot, replayed)
	_, err = a.Submit(ctx, put("later", "different"))
	require.ErrorIs(t, err, ErrRequestConflict)
}

func TestRecoversQuorumAcceptedValueAfterRestart(t *testing.T) {
	cluster := newCluster(t)
	a := cluster.start(t, "a")
	b := cluster.start(t, "b")
	cluster.start(t, "c")
	command := put("already-accepted", "first")
	for _, replica := range []*Replica{a, b} {
		response, err := replica.Handle(Request{
			Group: "cluster", Members: voters, From: "a", Action: Accept, Slot: 1,
			Ballot: Ballot{Round: 7, Node: "a"}, Command: &command,
		})
		require.NoError(t, err)
		require.True(t, response.OK)
	}
	cluster.network.remove(t, "a")
	cluster.network.remove(t, "b")
	b = cluster.start(t, "b")
	response, err := b.Handle(Request{
		Group: "cluster", Members: voters, From: "c", Action: Prepare, Slot: 1,
		Ballot: Ballot{Round: 6, Node: "c"},
	})
	require.NoError(t, err)
	require.False(t, response.OK)
	require.Equal(t, Ballot{Round: 7, Node: "a"}, response.Promise)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	slot, err := b.Submit(ctx, put("new-request", "second"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), slot)
	value, err := b.Get([]byte(command.ID))
	require.NoError(t, err)
	require.Equal(t, "first", string(value))
}

func TestMinorityCannotPublish(t *testing.T) {
	cluster := newCluster(t)
	a := cluster.start(t, "a")
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, err := a.Submit(ctx, put("uncommitted", "value"))
	require.ErrorIs(t, err, ErrUnknownOutcome)
	value, err := a.Get([]byte("uncommitted"))
	require.True(t, errors.Is(err, ErrNotFound))
	require.Empty(t, value)
	position, err := a.Applied()
	require.NoError(t, err)
	require.Zero(t, position)
}

func TestPersistentMembershipAndBootstrap(t *testing.T) {
	directory := t.TempDir()
	options := badger.DefaultOptions(directory).WithLogger(nil)
	network := &testNetwork{}
	config := Config{Group: "original", Node: "a", Members: voters}
	_, err := Open(options, config, network)
	require.ErrorContains(t, err, "missing replica state")
	config.Bootstrap = true
	a, err := Open(options, config, network)
	require.NoError(t, err)
	_, err = a.Handle(Request{
		Group: "original", Members: []string{"a", "b", "d"}, From: "b",
		Action: Prepare, Slot: 1, Ballot: Ballot{Round: 1, Node: "b"},
	})
	require.ErrorContains(t, err, "invalid group")
	require.NoError(t, a.Close())
	config.Members = []string{"a", "b", "d"}
	_, err = Open(options, config, network)
	require.ErrorContains(t, err, "existing store belongs to another")
}

func TestBatchLimitsKeepAllVotersAbleToApply(t *testing.T) {
	cluster := newCluster(t)
	config := Config{Group: "cluster", Node: "a", Members: voters, Bootstrap: true}
	options := badger.DefaultOptions(filepath.Join(t.TempDir(), "too-small")).
		WithMemTableSize(2 << 20).WithValueThreshold(1024).WithLogger(nil)
	_, err := Open(options, config, cluster.network)
	require.ErrorContains(t, err, "memtable too small")

	a := cluster.start(t, "a")
	b := cluster.start(t, "b")
	cluster.start(t, "c")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	batch := Command{ID: "batch"}
	for i := range MaxMutations {
		key := []byte(fmt.Sprintf("batch-%d", i))
		batch.Mutations = append(batch.Mutations, Mutation{Key: key, Value: key})
	}
	tooMany := Command{ID: "invalid", Mutations: append(batch.Mutations, Mutation{Key: []byte("extra")})}
	_, err = a.Submit(ctx, tooMany)
	require.ErrorContains(t, err, "mutations")
	slot, err := a.Submit(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, uint64(1), slot)

	_, err = b.CatchUp(ctx)
	require.NoError(t, err)
	for _, mutation := range batch.Mutations {
		value, err := b.Get(mutation.Key)
		require.NoError(t, err)
		require.Equal(t, mutation.Value, value)
	}
}

func TestDurableMemoryReadsRebuildAndCatchUp(t *testing.T) {
	cluster := newCluster(t)
	primary := cluster.start(t, "a")
	cluster.start(t, "b")
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()

	options := badger.DefaultOptions(filepath.Join(cluster.directory, "c")).WithLogger(nil)
	config := Config{
		Group: "cluster", Node: "c", Members: voters,
		Bootstrap: true, StorageMode: DurableMemoryReads,
	}
	open := func() *Replica {
		reader, err := Open(options, config, cluster.network)
		require.NoError(t, err)
		cluster.network.mu.Lock()
		cluster.network.replicas["c"] = reader
		cluster.network.mu.Unlock()
		return reader
	}
	reader := open()
	t.Cleanup(func() { cluster.network.remove(t, "c") })

	_, err := primary.Submit(ctx, put("retained", "durable"))
	require.NoError(t, err)
	_, err = primary.Submit(ctx, put("removed", "temporary"))
	require.NoError(t, err)
	_, err = reader.CatchUp(ctx)
	require.NoError(t, err)

	value, err := reader.Get([]byte("retained"))
	require.NoError(t, err)
	value[0] = 'x'
	actual, err := reader.Get([]byte("retained"))
	require.NoError(t, err)
	require.Equal(t, "durable", string(actual))

	cluster.network.remove(t, "c")
	_, err = reader.Get([]byte("retained"))
	require.ErrorIs(t, err, badger.ErrDBClosed)
	slot, err := primary.Submit(ctx, Command{ID: "delete-removed", Mutations: []Mutation{{Key: []byte("removed"), Delete: true}}})
	require.NoError(t, err)

	config.Bootstrap = false
	reader = open()
	actual, err = reader.Get([]byte("retained"))
	require.NoError(t, err)
	require.Equal(t, "durable", string(actual))
	revision, err := reader.CatchUp(ctx)
	require.NoError(t, err)
	require.Equal(t, slot, revision)
	_, err = reader.Get([]byte("removed"))
	require.ErrorIs(t, err, ErrNotFound)
}

func TestEphemeralReplicasUseFreshProcessMembership(t *testing.T) {
	cluster := newCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()

	newGroup := func() ([]*EphemeralVoter, []string) {
		members := []*EphemeralVoter{NewEphemeralVoter(), NewEphemeralVoter(), NewEphemeralVoter()}
		ids := []string{members[0].ID(), members[1].ID(), members[2].ID()}
		return members, ids
	}
	options := badger.DefaultOptions("").WithLogger(nil)
	open := func(voter *EphemeralVoter, members []string) *Replica {
		r, err := Open(options, Config{
			Group: "cache", Node: voter.ID(), Members: members,
			StorageMode: Ephemeral, EphemeralVoter: voter,
		}, cluster.network)
		require.NoError(t, err)
		cluster.network.mu.Lock()
		cluster.network.replicas[voter.ID()] = r
		cluster.network.mu.Unlock()
		t.Cleanup(func() { cluster.network.remove(t, voter.ID()) })
		return r
	}

	voters, ids := newGroup()
	a, b := open(voters[0], ids), open(voters[1], ids)
	open(voters[2], ids)
	_, err := a.Submit(ctx, put("session", "cached"))
	require.NoError(t, err)
	cluster.network.remove(t, ids[0])
	_, err = b.Submit(ctx, put("after-loss", "survived in RAM"))
	require.NoError(t, err)
	value, err := b.Get([]byte("session"))
	require.NoError(t, err)
	require.Equal(t, "cached", string(value))

	copyOfLostVoter := *voters[0]
	_, err = Open(options, Config{
		Group: "cache", Node: copyOfLostVoter.ID(), Members: ids,
		StorageMode: Ephemeral, EphemeralVoter: &copyOfLostVoter,
	}, cluster.network)
	require.ErrorContains(t, err, "already been opened")

	_, err = b.Handle(Request{Group: "cache", Members: b.config.Members, From: ids[2], Action: Fetch, Slot: 1})
	require.ErrorContains(t, err, "invalid group")

	cluster.network.remove(t, ids[2])
	minority, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	defer stop()
	_, err = b.Submit(minority, put("minority", "must not commit"))
	require.ErrorIs(t, err, ErrUnknownOutcome)
	_, err = b.Get([]byte("minority"))
	require.ErrorIs(t, err, ErrNotFound)

	for _, id := range ids {
		cluster.network.remove(t, id)
	}
	freshVoters, freshIDs := newGroup()
	for _, voter := range freshVoters {
		require.NotContains(t, ids, voter.ID())
	}
	fresh := open(freshVoters[0], freshIDs)
	open(freshVoters[1], freshIDs)
	open(freshVoters[2], freshIDs)
	_, err = fresh.Get([]byte("session"))
	require.ErrorIs(t, err, ErrNotFound)
	_, err = fresh.Submit(ctx, put("fresh", "new cohort"))
	require.NoError(t, err)
}

func TestReadDecisionsRestartAndRejoin(t *testing.T) {
	cluster := newCluster(t)
	a := cluster.start(t, "a")
	b := cluster.start(t, "b")
	cluster.start(t, "c")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	first := put("operation", "first")
	_, err := a.Submit(ctx, first)
	require.NoError(t, err)
	cluster.network.remove(t, "a")

	second := put("later", "second")
	_, err = b.Submit(ctx, second)
	require.NoError(t, err)
	a = cluster.start(t, "a")
	prefix, err := a.ReadDecisions(0, 64)
	require.NoError(t, err)
	require.Equal(t, []Decision{{Slot: 1, Command: first, FirstForRequest: true}}, prefix)

	position, err := a.CatchUp(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(2), position)
	page, err := a.ReadDecisions(1, 1)
	require.NoError(t, err)
	require.Equal(t, []Decision{{Slot: 2, Command: second, FirstForRequest: true}}, page)
	page[0].Command.Mutations[0].Value[0] = 'x'
	page, err = a.ReadDecisions(1, 64)
	require.NoError(t, err)
	require.Equal(t, second, page[0].Command)
	page, err = a.ReadDecisions(2, 64)
	require.NoError(t, err)
	require.Empty(t, page)
	_, err = a.ReadDecisions(0, 0)
	require.Error(t, err)
}

func TestReadDecisionsMarksDuplicateChosenRequest(t *testing.T) {
	replica := newCluster(t).start(t, "a")
	first := put("operation", "first")
	duplicate := put("operation", "other")
	updated, err := replica.learn(1, first)
	require.NoError(t, err)
	require.True(t, updated)
	updated, err = replica.learn(2, duplicate)
	require.NoError(t, err)
	require.False(t, updated)
	page, err := replica.ReadDecisions(0, 2)
	require.NoError(t, err)
	require.Equal(t, []Decision{
		{Slot: 1, Command: first, FirstForRequest: true},
		{Slot: 2, Command: duplicate},
	}, page)
	value, err := replica.Get([]byte("operation"))
	require.NoError(t, err)
	require.Equal(t, []byte("first"), value)
}
