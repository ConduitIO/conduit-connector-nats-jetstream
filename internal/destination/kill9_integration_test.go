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
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/nats-io/nats.go"
)

const kill9Env = "NATS_DST_KILL9_HELPER"

// TestDestKill9Helper is the process TestDestination_Kill9 kills: it writes
// records KILL9_START..KILL9_TOTAL-1 in batches of 10 and prints ACK <n> after
// Write returned n records (the count Conduit would ack), then DONE.
func TestDestKill9Helper(t *testing.T) {
	if os.Getenv(kill9Env) == "" {
		t.Skip("helper process for TestDestination_Kill9")
	}

	ctx := context.Background()
	d := NewDestination()
	if err := configureExt(ctx, d, os.Getenv("KILL9_SUBJECT"), ""); err != nil {
		t.Fatal(err)
	}
	if err := d.Open(ctx); err != nil {
		t.Fatal(err)
	}

	total, _ := strconv.Atoi(os.Getenv("KILL9_TOTAL"))
	acked, _ := strconv.Atoi(os.Getenv("KILL9_START"))
	gate := bufio.NewScanner(os.Stdin)
	for acked < total {
		if os.Getenv("KILL9_GATE") != "" && !gate.Scan() {
			// The parent releases one batch per line, so the helper can never
			// outrun the parent's pause and kill.
			return
		}
		batch := make([]opencdc.Record, 0, 10)
		for i := 0; i < 10 && acked+i < total; i++ {
			batch = append(batch, extRecord(acked+i))
		}
		n, err := d.Write(ctx, batch)
		if err != nil {
			t.Fatal(err)
		}
		acked += n
		fmt.Printf("ACK %d\n", acked)
	}
	fmt.Println("DONE")
}

func dockerKill(t *testing.T, verb string, c string) {
	t.Helper()

	if out, err := exec.CommandContext(context.Background(), "docker", verb, c).CombinedOutput(); err != nil {
		t.Fatalf("docker %s: %v: %s", verb, err, out)
	}
}

// TestDestination_Kill9 writes a fixed set of 300 records through a helper
// process that is killed three times, each time in the window between the
// publish and its PubAck: the server is paused (the publish goes out, no ack
// can come back), the helper is SIGKILLed, and the server is killed too, so
// bytes it never read are gone. A destination that counted a record before
// the PubAck would have counted records that are not stored.
//
// After each kill the helper restarts at the last count, as Conduit replays
// the records it did not ack. Invariants 1 and 3: every counted record is in
// the stream (lost is computed from the set difference and must be 0), the
// final count equals the source's record count, and duplicates stay bounded
// by one in-flight batch per kill.
//
//nolint:gocyclo // one linear scenario; splitting it would hide the order of the steps
func TestDestination_Kill9(t *testing.T) {
	const total = 300

	c := extContainer(t)
	js := extStream(t, "DSTKILL", "dst.kill", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	// run starts the helper at start and returns the last count it printed.
	// killMidPublish true: after the helper counted 30 more records, pause the
	// server, give the helper time to publish into the void, SIGKILL it, and
	// kill the server.
	run := func(start int, killMidPublish bool) (counted int, done bool) {
		//nolint:gosec // re-runs this test binary
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDestKill9Helper$", "-test.v")
		cmd.Env = append(os.Environ(), kill9Env+"=1", "KILL9_SUBJECT=dst.kill",
			fmt.Sprintf("KILL9_START=%d", start), fmt.Sprintf("KILL9_TOTAL=%d", total))
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		in, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		if killMidPublish {
			cmd.Env = append(cmd.Env, "KILL9_GATE=1")
			fmt.Fprintln(in, "GO") // first batch
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		lines := make(chan string, 1024)
		go func() {
			sc := bufio.NewScanner(out)
			for sc.Scan() {
				lines <- sc.Text()
			}
			close(lines)
		}()

		counted = start
		paused := false
		var pausedAt time.Time
		for {
			var line string
			var ok bool
			select {
			case line, ok = <-lines:
			case <-time.After(500 * time.Millisecond):
				ok, line = true, ""
			}
			if !ok {
				break
			}
			if v, found := strings.CutPrefix(line, "ACK "); found {
				counted, _ = strconv.Atoi(v)
			}
			if line == "DONE" {
				done = true

				break
			}
			if !killMidPublish {
				continue
			}
			switch {
			case strings.HasPrefix(line, "ACK ") && !paused && counted < start+30:
				fmt.Fprintln(in, "GO")
			case strings.HasPrefix(line, "ACK ") && !paused:
				// Pause first, then release the next batch: it is published
				// into a server that cannot acknowledge it.
				dockerKill(t, "pause", c)
				paused, pausedAt = true, time.Now()
				fmt.Fprintln(in, "GO")
			}
			if paused && time.Since(pausedAt) > 1500*time.Millisecond {
				break
			}
		}
		if err := cmd.Process.Signal(syscall.SIGKILL); err != nil && !done {
			t.Logf("kill helper: %v", err)
		}
		_ = cmd.Wait()
		if killMidPublish && (done || !paused) {
			t.Fatalf("no kill happened mid-publish (helper done=%v, server paused=%v): the round proves nothing",
				done, paused)
		}
		if paused {
			dockerKill(t, "kill", c)
			dockerKill(t, "start", c)
			waitServer(t)
		}

		return counted, done
	}

	counted := 0
	for round := 0; round < 3; round++ {
		counted, _ = run(counted, true)
		stored := map[int]bool{}
		for _, v := range storedIndexes(t, js, "DSTKILL") {
			stored[v] = true
		}
		lost := 0
		for i := 0; i < counted; i++ {
			if !stored[i] {
				lost++
			}
		}
		if lost > 0 {
			t.Fatalf("round %d: %d of %d records counted by Write before the kill are not in the stream", round, lost, counted)
		}
		if counted == 0 {
			t.Fatalf("round %d: nothing was counted, the test proved nothing", round)
		}
	}

	counted, done := run(counted, false)
	if !done || counted != total {
		t.Fatalf("final run counted %d of %d (done=%v)", counted, total, done)
	}

	next, dups, lost := 0, 0, 0
	seen := map[int]bool{}
	for _, v := range storedIndexes(t, js, "DSTKILL") {
		if seen[v] {
			dups++
		}
		seen[v] = true
		if v > next {
			t.Fatalf("record %d stored before %d: gap", v, next)
		}
		if v == next {
			next++
		}
	}
	for i := 0; i < total; i++ {
		if !seen[i] {
			lost++
		}
	}
	if lost > 0 || next != total {
		t.Fatalf("lost %d of %d records (distinct in order: %d)", lost, total, next)
	}
	if dups > 3*10 {
		t.Fatalf("%d duplicates after 3 kills, want at most one in-flight batch of 10 per kill", dups)
	}
	t.Logf("3 kills mid-publish: counted %d of %d, %d lost, %d duplicates", counted, total, lost, dups)
}

func waitServer(t *testing.T) {
	t.Helper()

	for i := 0; i < 100; i++ {
		nc, err := nats.Connect(extURL)
		if err == nil {
			js, jerr := nc.JetStream()
			if jerr == nil {
				if _, jerr = js.AccountInfo(); jerr == nil {
					nc.Close()

					return
				}
			}
			nc.Close()
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("server did not come back")
}
