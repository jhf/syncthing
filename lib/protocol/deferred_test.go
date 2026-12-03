// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package protocol

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/syncthing/syncthing/lib/testutil"
)

// A peer that declines a request for now (its network costs data) must be
// told apart from one that failed: the requester stops asking that peer
// instead of counting a failure and backing off. The deferral and its
// reason cross the wire as response code 4 with the reason in the data.
func TestRequestDeferredCarriesReason(t *testing.T) {
	m0 := newTestModel()
	m1 := newTestModel()
	m1.requestErr = &DeferredError{Reason: "expensive,constrained" + strings.Repeat("x", 100)}

	ar, aw := io.Pipe()
	br, bw := io.Pipe()
	c0 := getRawConnection(NewConnection(c0ID, ar, bw, testutil.NoopCloser{}, m0, new(mockedConnectionInfo), CompressionAlways, testKeyGen))
	c0.Start()
	defer closeAndWait(c0, ar, bw)
	c1 := NewConnection(c1ID, br, aw, testutil.NoopCloser{}, m1, new(mockedConnectionInfo), CompressionAlways, testKeyGen)
	c1.Start()
	defer closeAndWait(c1, ar, bw)
	c0.ClusterConfig(&ClusterConfig{}, nil)
	c1.ClusterConfig(&ClusterConfig{}, nil)

	data, err := c0.Request(context.Background(), &Request{Folder: "default", Name: "foo", Size: 128, Hash: make([]byte, 32)})
	if !errors.Is(err, ErrDeferred) {
		t.Fatalf("a deferred request came back as %v, want ErrDeferred", err)
	}
	de, ok := errors.AsType[*DeferredError](err)
	if !ok {
		t.Fatalf("a deferred request came back as %v (%T), want a DeferredError with the sender's reason", err, err)
	}
	if !strings.HasPrefix(de.Reason, "expensive,constrained") || len(de.Reason) != maxDeferredReason {
		t.Fatalf("deferral reason %q, want the sender's reason bounded to %d bytes", de.Reason, maxDeferredReason)
	}
	if data != nil {
		t.Fatalf("a deferred request returned %d bytes of data", len(data))
	}

	// The connection stays usable: a deferral is not a protocol error.
	m1.requestErr = nil
	m1.data = []byte("block")
	data, err = c0.Request(context.Background(), &Request{Folder: "default", Name: "foo", Size: 5, Hash: make([]byte, 32)})
	if err != nil || string(data) != "block" {
		t.Fatalf("request after a deferral: %q, %v", data, err)
	}
}

// An unmodified Syncthing does not know code 4 and reads it as a generic
// error; our side must still read the generic code as before.
func TestUnknownResponseCodeIsGeneric(t *testing.T) {
	if err := responseError(ErrorCode(99), []byte("x")); !errors.Is(err, ErrGeneric) {
		t.Fatalf("unknown code read as %v", err)
	}
	if err := responseError(ErrorCodeGeneric, nil); !errors.Is(err, ErrGeneric) {
		t.Fatalf("generic code read as %v", err)
	}
}
