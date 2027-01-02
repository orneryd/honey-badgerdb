/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package paxos

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

const (
	// PeerPath is the HTTP handler mount point for replica traffic.
	PeerPath  = "/hbdb/paxos/v1"
	wireLimit = 2 * MaxCommandBytes
)

// HTTPTransport uses explicitly configured peer origins and a caller-owned
// HTTPS client. Configure the client with the group's CA and client identity.
type HTTPTransport struct {
	client *http.Client
	peers  map[string]string
}

// NewHTTPTransport accepts HTTPS origins only and disables redirects so voter
// identities and endpoints stay bound to the configured membership.
func NewHTTPTransport(client *http.Client, addresses map[string]string) (*HTTPTransport, error) {
	if client == nil {
		return nil, fmt.Errorf("paxos: an HTTPS client is required")
	}
	copyClient := *client
	copyClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	peers := make(map[string]string, len(addresses))
	for id, address := range addresses {
		origin, err := url.Parse(address)
		if err != nil || origin.Scheme != "https" || origin.Hostname() == "" ||
			origin.User != nil || origin.RawQuery != "" || origin.Fragment != "" ||
			(origin.Path != "" && origin.Path != "/") {
			return nil, fmt.Errorf("paxos: invalid HTTPS origin for voter %q", id)
		}
		peers[id] = strings.TrimRight(origin.String(), "/") + PeerPath
	}
	return &HTTPTransport{client: &copyClient, peers: peers}, nil
}

// Exchange sends one bounded peer message to a configured replica.
func (t *HTTPTransport) Exchange(ctx context.Context, peer string, request Request) (Response, error) {
	address, exists := t.peers[peer]
	if !exists {
		return Response{}, fmt.Errorf("paxos: peer %q has no configured address", peer)
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return Response{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(payload))
	if err != nil {
		return Response{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	if err != nil {
		return Response{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Response{}, fmt.Errorf("paxos: peer %q returned HTTP %d", peer, resp.StatusCode)
	}
	reader := &io.LimitedReader{R: resp.Body, N: wireLimit + 1}
	var result Response
	if err := decode(reader, &result); err != nil {
		return Response{}, err
	}
	if reader.N == 0 {
		return Response{}, fmt.Errorf("paxos: peer response exceeds wire limit")
	}
	return result, nil
}

// PeerHandler exposes only the peer protocol. authorize must bind the
// verified client certificate or equivalent authenticated peer identity to
// the claimed voter name. It receives the decoded claim before any vote or
// decision changes.
func (r *Replica) PeerHandler(authorize func(request *http.Request, voter string) bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost || req.URL.Path != PeerPath {
			http.NotFound(w, req)
			return
		}
		if req.TLS == nil || authorize == nil {
			http.Error(w, "peer authentication required", http.StatusUnauthorized)
			return
		}
		var request Request
		if err := decode(http.MaxBytesReader(w, req.Body, wireLimit), &request); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if !authorize(req, request.From) {
			http.Error(w, "voter identity rejected", http.StatusUnauthorized)
			return
		}
		response, err := r.Handle(request)
		if err != nil {
			http.Error(w, "peer operation refused", http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	})
}

func decode(reader io.Reader, destination any) error {
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		return fmt.Errorf("paxos: expected exactly one JSON message")
	}
	return nil
}
