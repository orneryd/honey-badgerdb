/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package paxos

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	badger "github.com/orneryd/hbdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var voters = []string{"a", "b", "c"}

func fixtureCertificates(t *testing.T, dir string) {
	t.Helper()
	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "HBDB Paxos test CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true,
	}
	data, err := x509.CreateCertificate(rand.Reader, ca, ca, caPub, caKey)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: data}), 0600))
	for i, name := range []string{"a", "b", "c", "driver"} {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i + 2)), Subject: pkix.Name{CommonName: name},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
			IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
			URIs:        []*url.URL{{Scheme: "spiffe", Host: "hbdb-fixture", Path: "/" + name}},
			KeyUsage:    x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		data, err := x509.CreateCertificate(rand.Reader, cert, ca, pub, caKey)
		require.NoError(t, err)
		rawKey, err := x509.MarshalPKCS8PrivateKey(key)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name+".pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: data}), 0600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, name+".key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: rawKey}), 0600))
	}
}

func fixtureTLS(t *testing.T, dir, name string) (*tls.Config, *http.Client) {
	t.Helper()
	pool := x509.NewCertPool()
	ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	require.NoError(t, err)
	require.True(t, pool.AppendCertsFromPEM(ca))
	identity, err := tls.LoadX509KeyPair(filepath.Join(dir, name+".pem"), filepath.Join(dir, name+".key"))
	require.NoError(t, err)
	config := &tls.Config{Certificates: []tls.Certificate{identity}, RootCAs: pool, ClientCAs: pool,
		ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
	return config, &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{Certificates: []tls.Certificate{identity}, RootCAs: pool, MinVersion: tls.VersionTLS13},
	}}
}

func authenticateFixture(req *http.Request, name string) bool {
	if len(req.TLS.VerifiedChains) == 0 {
		return false
	}
	for _, identity := range req.TLS.PeerCertificates[0].URIs {
		if identity.Scheme == "spiffe" && identity.Host == "hbdb-fixture" && identity.Path == "/"+name {
			return true
		}
	}
	return false
}

func TestPaxosReplicaProcess(t *testing.T) {
	name := os.Getenv("HBDB_PAXOS_TEST_VOTER")
	if name == "" {
		t.Skip("spawned process fixture")
	}
	directory := os.Getenv("HBDB_PAXOS_TEST_DIR")
	var addresses map[string]string
	require.NoError(t, json.Unmarshal([]byte(os.Getenv("HBDB_PAXOS_TEST_ADDRESSES")), &addresses))
	tlsConfig, client := fixtureTLS(t, directory, name)
	transport, err := NewHTTPTransport(client, addresses)
	require.NoError(t, err)
	replica, err := Open(badger.DefaultOptions(filepath.Join(directory, name)).WithLogger(nil),
		Config{Group: "process", Node: name, Members: voters, RPCTimeout: 150 * time.Millisecond,
			Bootstrap: os.Getenv("HBDB_PAXOS_TEST_BOOTSTRAP") == "1"}, transport)
	require.NoError(t, err)
	defer replica.Close()
	mux := http.NewServeMux()
	mux.Handle(PeerPath, replica.PeerHandler(authenticateFixture))
	mux.HandleFunc("/fixture/", func(w http.ResponseWriter, req *http.Request) {
		if !authenticateFixture(req, "driver") {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), 3*time.Second)
		defer cancel()
		switch req.URL.Path {
		case "/fixture/submit":
			var command Command
			if err := decode(req.Body, &command); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			slot, err := replica.Submit(ctx, command)
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(slot)
		case "/fixture/catchup":
			slot, err := replica.CatchUp(ctx)
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(slot)
		case "/fixture/decisions":
			after, err := strconv.ParseUint(req.URL.Query().Get("after"), 10, 64)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			page, err := replica.ReadDecisions(after, 64)
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(page)
		case "/fixture/get":
			value, err := replica.Get([]byte(req.URL.Query().Get("key")))
			if err != nil {
				http.Error(w, err.Error(), http.StatusNotFound)
				return
			}
			_, _ = w.Write(value)
		default:
			http.NotFound(w, req)
		}
	})
	address, err := url.Parse(addresses[name])
	require.NoError(t, err)
	server := &http.Server{Addr: address.Host, Handler: mux, TLSConfig: tlsConfig,
		ReadHeaderTimeout: time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	require.NoError(t, server.ListenAndServeTLS("", ""))
}

func TestTLSProcessKillAndRejoin(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGKILL exercise requires Unix process termination")
	}
	directory := t.TempDir()
	fixtureCertificates(t, directory)
	addresses := make(map[string]string)
	var sockets []net.Listener
	for _, name := range voters {
		socket, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		sockets = append(sockets, socket)
		addresses[name] = "https://" + socket.Addr().String()
	}
	for _, socket := range sockets {
		require.NoError(t, socket.Close())
	}
	encoded, err := json.Marshal(addresses)
	require.NoError(t, err)
	_, client := fixtureTLS(t, directory, "driver")
	t.Cleanup(client.CloseIdleConnections)
	start := func(name string, bootstrap bool) func() {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^TestPaxosReplicaProcess$", "-test.timeout=40s")
		bootstrapValue := "0"
		if bootstrap {
			bootstrapValue = "1"
		}
		cmd.Env = append(os.Environ(), "HBDB_PAXOS_TEST_BOOTSTRAP="+bootstrapValue, "HBDB_PAXOS_TEST_VOTER="+name, "HBDB_PAXOS_TEST_DIR="+directory,
			"HBDB_PAXOS_TEST_ADDRESSES="+string(encoded))
		var output bytes.Buffer
		cmd.Stderr, cmd.Stdout = &output, &output
		require.NoError(t, cmd.Start())
		var once sync.Once
		stop := func() {
			once.Do(func() {
				_ = cmd.Process.Kill()
				err := cmd.Wait()
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != -1 {
					t.Errorf("%s exited: %v\n%s", name, err, output.String())
				}
			})
		}
		t.Cleanup(stop)
		return stop
	}

	call := func(node, path string, command *Command) ([]byte, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		var body io.Reader
		method := http.MethodGet
		if command != nil {
			payload, err := json.Marshal(command)
			if err != nil {
				return nil, err
			}
			body, method = bytes.NewReader(payload), http.MethodPost
		}
		req, err := http.NewRequestWithContext(ctx, method, addresses[node]+"/fixture/"+path, body)
		if err != nil {
			return nil, err
		}
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		result, err := io.ReadAll(res.Body)
		if res.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("HTTP %d: %s", res.StatusCode, result)
		}
		return result, err
	}
	wait := func(node string) {
		t.Helper()
		require.Eventually(t, func() bool {
			_, err := call(node, "catchup", nil)
			return err == nil
		}, 10*time.Second, 80*time.Millisecond)
	}
	stopA := start("a", true)
	stopB := start("b", true)
	stopC := start("c", true)
	for _, name := range voters {
		wait(name)
	}

	_, peerClient := fixtureTLS(t, directory, "a")
	t.Cleanup(peerClient.CloseIdleConnections)
	transport, err := NewHTTPTransport(peerClient, addresses)
	require.NoError(t, err)
	probeCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	for _, peer := range []string{"b", "c"} {
		res, err := transport.Exchange(probeCtx, peer, Request{Group: "process", Members: voters, From: "a", Action: Fetch, Slot: 1})
		require.NoError(t, err)
		require.Nil(t, res.Chosen)
	}
	_, err = transport.Exchange(probeCtx, "b", Request{Group: "process", Members: voters, From: "c", Action: Fetch, Slot: 1})
	require.ErrorContains(t, err, "HTTP 401")
	first := put("first", "acknowledged")
	_, err = call("a", "submit", &first)
	require.NoError(t, err)
	ingress := make(chan error, 2)
	for _, node := range []string{"a", "b"} {
		go func() {
			command := put("concurrent-"+node, "acknowledged")
			_, err := call(node, "submit", &command)
			ingress <- err
		}()
	}
	for range 2 {
		require.NoError(t, <-ingress)
	}
	for _, key := range []string{"concurrent-a", "concurrent-b"} {
		_, err := call("b", "catchup", nil)
		require.NoError(t, err)
		value, err := call("b", "get?key="+key, nil)
		require.NoError(t, err)
		require.Equal(t, "acknowledged", string(value))
	}
	type receipt struct {
		command Command
		slot    uint64
		err     error
	}
	committed := make(map[uint64]Command)
	runContention := func(phase string, live []string, perVoter int) {
		t.Helper()
		previous := len(committed)
		results := make(chan receipt, len(live)*perVoter)
		for _, voter := range live {
			go func() {
				for i := range perVoter {
					id := fmt.Sprintf("%s-%s-%d", phase, voter, i)
					command := put(id, id)
					command.Mutations = append(command.Mutations, Mutation{Key: []byte("shared"), Value: []byte(id)})
					body, err := call(voter, "submit", &command)
					var slot uint64
					if err == nil {
						err = json.Unmarshal(body, &slot)
					}
					results <- receipt{command: command, slot: slot, err: err}
				}
			}()
		}
		for range cap(results) {
			result := <-results
			if !assert.NoError(t, result.err, "%s", result.command.ID) {
				continue
			}
			require.Positive(t, result.slot)
			require.NotContains(t, committed, result.slot)
			committed[result.slot] = result.command
		}
		require.Len(t, committed, previous+len(live)*perVoter)
	}
	runContention("all-voters", voters, 20)

	acks := make(chan string, 50)
	started := make(chan struct{})
	var writes sync.WaitGroup
	writes.Add(1)
	go func() {
		defer writes.Done()
		for i := range 50 {
			key := fmt.Sprintf("load-%d", i)
			change := put(key, key)
			if i == 0 {
				close(started)
			}
			if _, err := call("a", "submit", &change); err != nil {
				break
			}
			acks <- key
		}
		close(acks)
	}()
	<-started
	time.Sleep(40 * time.Millisecond)
	stopA()
	writes.Wait()
	runContention("surviving-majority", []string{"b", "c"}, 20)
	after := put("after", "quorum")
	_, err = call("b", "submit", &after)
	require.NoError(t, err)
	for _, id := range []string{"first", "after", "concurrent-a", "concurrent-b"} {
		_, err := call("b", "get?key="+id, nil)
		require.NoError(t, err)
	}
	var acknowledged []string
	for key := range acks {
		acknowledged = append(acknowledged, key)
		value, err := call("b", "get?key="+key, nil)
		require.NoError(t, err)
		require.Equal(t, key, string(value))
	}
	t.Logf("verified %d acknowledged load writes after losing voter a", len(acknowledged))
	stopA = start("a", false)
	wait("a")
	for _, key := range append(acknowledged, "first", "after", "concurrent-a", "concurrent-b") {
		_, err := call("a", "get?key="+key, nil)
		require.NoError(t, err)
	}

	var lastSlot uint64
	for slot := range committed {
		lastSlot = max(lastSlot, slot)
	}
	for _, voter := range voters {
		_, err := call(voter, "catchup", nil)
		require.NoError(t, err)
		value, err := call(voter, "get?key=shared", nil)
		require.NoError(t, err)
		require.Equal(t, committed[lastSlot].ID, string(value))
	}

	stopA()
	stopB()
	stopC()
	for _, voter := range voters {
		start(voter, false)
	}
	for _, voter := range voters {
		wait(voter)
		for _, command := range committed {
			value, err := call(voter, "get?key="+command.ID, nil)
			require.NoError(t, err)
			require.Equal(t, command.ID, string(value))
		}
		value, err := call(voter, "get?key=shared", nil)
		require.NoError(t, err)
		require.Equal(t, committed[lastSlot].ID, string(value))
		lastCommand := committed[lastSlot]
		body, err := call(voter, "submit", &lastCommand)
		require.NoError(t, err)
		var replaySlot uint64
		require.NoError(t, json.Unmarshal(body, &replaySlot))
		require.Equal(t, lastSlot, replaySlot)

		var cursor uint64
		var verified int
		for {
			body, err := call(voter, "decisions?after="+strconv.FormatUint(cursor, 10), nil)
			require.NoError(t, err)
			var page []Decision
			require.NoError(t, json.Unmarshal(body, &page))
			if len(page) == 0 {
				break
			}
			for _, decision := range page {
				require.Equal(t, cursor+1, decision.Slot)
				cursor = decision.Slot
				if command, found := committed[decision.Slot]; found {
					require.True(t, decision.FirstForRequest)
					require.Equal(t, command, decision.Command)
					verified++
				}
			}
		}
		require.Equal(t, len(committed), verified)
	}
	t.Logf("verified %d contending commits and their last-slot value through a voter kill, rejoin, and full process restart", len(committed))
}
