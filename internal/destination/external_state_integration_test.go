// Copyright © 2022 Meroxa, Inc.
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

package destination

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/nats-io/nats.go"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
)

// extURL is a server only these tests restart and pause (compose service
// natsdst), so they never disturb the servers other suites read.
const extURL = "nats://127.0.0.1:4227"

func extContainer(t *testing.T) string {
	t.Helper()

	out, err := exec.CommandContext(context.Background(), "docker", "ps", "--filter", "publish=4227",
		"--format", "{{.Names}}").CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) == "" {
		t.Skipf("no container publishes 4227 (compose service natsdst): %v %s", err, out)
	}

	return strings.Fields(string(out))[0]
}

func extDocker(t *testing.T, verb string) {
	t.Helper()

	c := extContainer(t)
	if out, err := exec.CommandContext(context.Background(), "docker", verb, c).CombinedOutput(); err != nil {
		t.Fatalf("docker %s: %v: %s", verb, err, out)
	}
}

func extRecord(i int) opencdc.Record {
	return opencdc.Record{Payload: opencdc.Change{After: opencdc.RawData(fmt.Sprintf("r%06d", i))}}
}

func extStream(t *testing.T, name, subject string, mutate func(*nats.StreamConfig)) nats.JetStreamContext {
	t.Helper()

	nc, err := nats.Connect(extURL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)

	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = js.DeleteStream(name)

	cfg := &nats.StreamConfig{Name: name, Subjects: []string{subject}, Storage: nats.FileStorage}
	if mutate != nil {
		mutate(cfg)
	}
	if _, err := js.AddStream(cfg); err != nil {
		t.Fatalf("add stream: %v", err)
	}
	t.Cleanup(func() { _ = js.DeleteStream(name) })

	return js
}

func configureExt(ctx context.Context, d sdk.Destination, subject, ackTimeout string) error {
	cfg := map[string]string{
		"urls": extURL, "subject": subject, "retryWait": "100ms", "retryAttempts": "2",
		"maxReconnects": "-1", "reconnectWait": "200ms",
	}
	if ackTimeout != "" {
		cfg["ackTimeout"] = ackTimeout
	}

	return test.ConfigureDestination(ctx, d, cfg)
}

func extDestination(t *testing.T, subject string, ackTimeout string) sdk.Destination {
	t.Helper()

	ctx := context.Background()
	d := NewDestination()
	if err := configureExt(ctx, d, subject, ackTimeout); err != nil {
		t.Fatal(err)
	}
	if err := d.Open(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Teardown(ctx) })

	return d
}

// storedIndexes returns the record index (payload r<index>) of every message
// of the stream, in stream order.
func storedIndexes(t *testing.T, js nats.JetStreamContext, stream string) []int {
	t.Helper()

	info, err := js.StreamInfo(stream)
	if err != nil {
		t.Fatal(err)
	}

	var out []int
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		m, err := js.GetMsg(stream, seq)
		if err != nil {
			continue // deleted interior sequence
		}
		var rec opencdc.Record
		if err := json.Unmarshal(m.Data, &rec); err != nil {
			t.Fatalf("message %d is not a record: %v", seq, err)
		}
		var idx int
		if _, err := fmt.Sscanf(string(rec.Payload.After.Bytes()), "r%d", &idx); err != nil {
			t.Fatalf("message %d payload %q: %v", seq, rec.Payload.After.Bytes(), err)
		}
		out = append(out, idx)
	}

	return out
}

func codeOf(err error) string {
	var ce *CodedError
	if errors.As(err, &ce) {
		return ce.Code
	}

	return ""
}

// TestDestination_StreamDeleted: a stream deleted under a running destination
// stops the pipeline with a code; nothing is counted as written.
func TestDestination_StreamDeleted(t *testing.T) {
	js := extStream(t, "DSTDEL", "dst.del", nil)
	d := extDestination(t, "dst.del", "")
	ctx := context.Background()

	if n, err := d.Write(ctx, []opencdc.Record{extRecord(0), extRecord(1)}); err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if err := js.DeleteStream("DSTDEL"); err != nil {
		t.Fatal(err)
	}

	n, err := d.Write(ctx, []opencdc.Record{extRecord(2), extRecord(3)})
	if n != 0 || codeOf(err) != CodeStreamNotFound {
		t.Fatalf("n=%d err=%v, want n=0 and %s", n, err, CodeStreamNotFound)
	}
}

// TestDestination_StreamFull: a stream with discard new refuses the record
// that does not fit. Write counts exactly the stored records.
func TestDestination_StreamFull(t *testing.T) {
	js := extStream(t, "DSTFULL", "dst.full", func(c *nats.StreamConfig) {
		c.MaxMsgs = 2
		c.Discard = nats.DiscardNew
	})
	d := extDestination(t, "dst.full", "")

	n, err := d.Write(context.Background(), []opencdc.Record{extRecord(0), extRecord(1), extRecord(2)})
	if n != 2 || codeOf(err) != CodePublishRejected {
		t.Fatalf("n=%d err=%v, want n=2 and %s", n, err, CodePublishRejected)
	}
	if got := storedIndexes(t, js, "DSTFULL"); len(got) != 2 {
		t.Fatalf("stream holds %v, want exactly the 2 counted records", got)
	}
}

// TestDestination_PausedServerTimesOut: a server that keeps the TCP
// connection and answers nothing (docker pause) must not block Write forever.
// Before ackTimeout the call was still blocked after 90 seconds.
func TestDestination_PausedServerTimesOut(t *testing.T) {
	extContainer(t)
	js := extStream(t, "DSTPAUSE", "dst.pause", nil)
	d := extDestination(t, "dst.pause", "2s")

	extDocker(t, "pause")
	paused := true
	unpause := func() {
		if paused {
			paused = false
			extDocker(t, "unpause")
		}
	}
	defer unpause()

	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() {
		n, err := d.Write(context.Background(), []opencdc.Record{extRecord(0)})
		done <- result{n, err}
	}()

	select {
	case r := <-done:
		if r.n != 0 || codeOf(r.err) != CodeAckTimeout {
			t.Fatalf("n=%d err=%v, want n=0 and %s", r.n, r.err, CodeAckTimeout)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Write is still blocked 30s after a 2s ackTimeout")
	}

	unpause()

	// The destination recovers: Conduit retries the record, which is stored.
	deadline := time.Now().Add(60 * time.Second)
	for {
		n, err := d.Write(context.Background(), []opencdc.Record{extRecord(0)})
		if err == nil && n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no recovery after unpause: n=%d err=%v", n, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	if got := storedIndexes(t, js, "DSTPAUSE"); len(got) == 0 || got[len(got)-1] != 0 {
		t.Fatalf("retried record not stored: %v", got)
	}
}

// TestDestination_ServerRestart: every record Write counted is in the stream,
// in order, across a server restart; a record that failed is retried by the
// caller, as Conduit does, and may then be stored twice but never zero times.
func TestDestination_ServerRestart(t *testing.T) {
	extContainer(t)
	js := extStream(t, "DSTRESTART", "dst.restart", nil)
	d := extDestination(t, "dst.restart", "5s")

	// Keep writing until the restart has finished and 300 more records were
	// stored after it, so the restart is certain to overlap the writes.
	const minimum = 300
	restartDone := make(chan struct{})
	var restartErr error
	var disconnects, reconnects atomic.Int32
	obs, err := nats.Connect(extURL, nats.MaxReconnects(-1), nats.ReconnectWait(200*time.Millisecond),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { disconnects.Add(1) }),
		nats.ReconnectHandler(func(*nats.Conn) { reconnects.Add(1) }))
	if err != nil {
		t.Fatal(err)
	}
	defer obs.Close()
	container := extContainer(t)
	errs := 0
	total := 0
	afterRestart := 0
loop:
	for i := 0; ; {
		if i == minimum && total == 0 {
			total = -1
			go func() {
				restartErr = exec.CommandContext(context.Background(), "docker", "restart", container).Run()
				close(restartDone)
			}()
		}
		select {
		case <-restartDone:
			if afterRestart >= minimum {
				total = i

				break loop
			}
			afterRestart++
		default:
		}
		n, err := d.Write(context.Background(), []opencdc.Record{extRecord(i)})
		if err != nil {
			errs++
			if errs > 5000 {
				t.Fatalf("no recovery: %v", err)
			}
			time.Sleep(50 * time.Millisecond)

			continue
		}
		i += n
	}

	// The test proves nothing unless the server really went away and came back.
	if restartErr != nil {
		t.Fatalf("docker restart: %v", restartErr)
	}
	waitConn(t, func() bool { return reconnects.Load() > 0 })
	if disconnects.Load() == 0 || reconnects.Load() == 0 {
		t.Fatalf("no disconnect/reconnect observed (%d/%d): the restart did not happen",
			disconnects.Load(), reconnects.Load())
	}

	got := storedIndexes(t, js, "DSTRESTART")
	next := 0
	dups := 0
	for _, v := range got {
		switch {
		case v == next:
			next++
		case v < next:
			dups++ // a retried record that had been stored before the ack was lost
		default:
			t.Fatalf("record %d stored before %d: lost or reordered", v, next)
		}
	}
	if next != total {
		t.Fatalf("stored %d distinct records in order, want %d", next, total)
	}
	t.Logf("write errors during restart: %d, duplicates: %d", errs, dups)
}

func waitConn(t *testing.T, cond func() bool) {
	t.Helper()

	for i := 0; i < 100 && !cond(); i++ {
		time.Sleep(100 * time.Millisecond)
	}
}

// TestDestination_ReconnectsExhausted: with the default reconnect settings
// (5 attempts, 5s apart) a server that stays down closes the connection, and
// Write then fails with nats.destination.publish_failed instead of hanging or
// counting the record.
func TestDestination_ReconnectsExhausted(t *testing.T) {
	extContainer(t)
	extStream(t, "DSTDOWN", "dst.down", nil)

	ctx := context.Background()
	d := NewDestination()
	// maxReconnects and reconnectWait are left at their defaults on purpose.
	if err := test.ConfigureDestination(ctx, d, map[string]string{
		"urls": extURL, "subject": "dst.down", "ackTimeout": "3m",
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Teardown(ctx) }()

	if n, err := d.Write(ctx, []opencdc.Record{extRecord(0)}); err != nil || n != 1 {
		t.Fatalf("n=%d err=%v", n, err)
	}

	c := extContainer(t)
	if out, err := exec.CommandContext(ctx, "docker", "stop", c).CombinedOutput(); err != nil {
		t.Fatalf("docker stop: %v: %s", err, out)
	}
	defer func() { _ = exec.CommandContext(ctx, "docker", "start", c).Run() }()

	done := make(chan error, 1)
	var n int
	go func() {
		var err error
		n, err = d.Write(ctx, []opencdc.Record{extRecord(1)})
		done <- err
	}()
	select {
	case err := <-done:
		if n != 0 || codeOf(err) != CodePublishFailed || !errors.Is(err, nats.ErrConnectionClosed) {
			t.Fatalf("n=%d err=%v, want n=0, %s wrapping ErrConnectionClosed", n, err, CodePublishFailed)
		}
	case <-time.After(2 * time.Minute):
		t.Fatal("Write still blocked after the reconnects should have been exhausted")
	}
}

// TestDestination_PreservesOrder: records of one Write call and of
// consecutive calls are stored in write order.
func TestDestination_PreservesOrder(t *testing.T) {
	js := extStream(t, "DSTORDER", "dst.order", nil)
	d := extDestination(t, "dst.order", "")

	const total = 1000
	for i := 0; i < total; i += 100 {
		batch := make([]opencdc.Record, 0, 100)
		for j := i; j < i+100; j++ {
			batch = append(batch, extRecord(j))
		}
		if n, err := d.Write(context.Background(), batch); err != nil || n != 100 {
			t.Fatalf("n=%d err=%v", n, err)
		}
	}

	got := storedIndexes(t, js, "DSTORDER")
	if len(got) != total {
		t.Fatalf("stored %d, want %d", len(got), total)
	}
	for i, v := range got {
		if v != i {
			t.Fatalf("message %d holds record %d", i, v)
		}
	}
}
