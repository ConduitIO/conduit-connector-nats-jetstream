// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

package source

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// contractTarget is the server for the SDK v0.18.4 contract tests:
// NATS_CONTRACT_URL when set, else the default 2.10 target.
func contractTarget() target {
	tgt := targets[0]
	if u := os.Getenv("NATS_CONTRACT_URL"); u != "" {
		tgt.url = u
	}

	return tgt
}

// openThroughMiddleware opens a source behind the real middleware chain.
func openThroughMiddleware(t *testing.T, e *env, pos opencdc.Position) sdk.Source {
	t.Helper()
	s := NewSource()
	err := test.ConfigureSource(context.Background(), s,
		map[string]string{"urls": e.tgt.url, "stream": e.stream, "subject": e.subj})
	if err != nil {
		t.Fatalf("configure: %v", err)
	}
	if err := s.Open(context.Background(), pos); err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Teardown(context.Background()) })

	return s
}

func teardownWithin(t *testing.T, s sdk.Source, d time.Duration) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- s.Teardown(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("teardown: %v", err)
		}
	case <-time.After(d):
		t.Fatalf("Teardown did not return within %s", d)
	}
}

// Teardown while the read-ahead goroutine is in a fetch on an empty stream
// must return promptly, and Open after Teardown must fail. The fetch waits at
// most fetchWait and is not interruptible; this pins that bound below the
// SDK's 30 s limit.
func TestTeardown_WhileReadIsBlocked_Integration(t *testing.T) {
	is := is.New(t)
	e := newEnv(t, contractTarget(), nil)
	s := openThroughMiddleware(t, e, nil)

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		_, _ = s.Read(context.Background())
	}()
	waitForStack(t, "(*orderedReader).fetch")

	teardownWithin(t, s, 5*time.Second)
	select {
	case <-readDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Read did not return after Teardown")
	}
	is.True(s.Open(context.Background(), nil) != nil) // Open after Teardown errors
}

// Invariant 1: the source never acks or terms a JetStream message (the reader
// consumer is AckNone), so records read but not acknowledged to the engine are
// delivered again when the pipeline resumes at the last acknowledged position.
func TestTeardown_UnackedRecordsAreRedelivered(t *testing.T) {
	is := is.New(t)
	e := newEnv(t, contractTarget(), nil)
	for _, p := range []string{"a", "b", "c"} {
		e.pub(e.subj, p)
	}

	s := openThroughMiddleware(t, e, nil)
	var recs []opencdc.Record
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for len(recs) < 3 {
		rec, err := s.Read(ctx)
		if err != nil {
			is.True(err == sdk.ErrBackoffRetry)

			continue
		}
		recs = append(recs, rec)
	}
	// The engine acknowledged only the first record.
	is.NoErr(s.Ack(ctx, recs[0].Position))
	teardownWithin(t, s, 5*time.Second)

	s2 := openThroughMiddleware(t, e, recs[0].Position)
	got := make([]string, 0, 2)
	for len(got) < 2 {
		rec, err := s2.Read(ctx)
		if err != nil {
			is.True(err == sdk.ErrBackoffRetry)

			continue
		}
		got = append(got, string(rec.Payload.After.Bytes()))
	}
	is.Equal(got, []string{"b", "c"})
}
