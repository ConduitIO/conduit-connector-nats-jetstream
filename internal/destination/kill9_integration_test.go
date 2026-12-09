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
)

const kill9Env = "NATS_DST_KILL9_HELPER"

// TestDestKill9Helper is the process TestDestination_Kill9 kills: it writes
// records in batches of 10 and prints ACK <n> after Write returned n records
// (the count Conduit would ack).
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

	start, _ := strconv.Atoi(os.Getenv("KILL9_START"))
	acked := start
	for {
		batch := make([]opencdc.Record, 0, 10)
		for i := 0; i < 10; i++ {
			batch = append(batch, extRecord(acked+i))
		}
		n, err := d.Write(ctx, batch)
		if err != nil {
			t.Fatal(err)
		}
		acked += n
		fmt.Printf("ACK %d\n", acked)
	}
}

// TestDestination_Kill9 kills a writing destination with SIGKILL, then
// replays from the last count Write returned, as Conduit does for the
// records it did not ack. Invariant 1/3: every record counted before the kill
// is in the stream; the replay leaves no gap and at most the batch that was in
// flight is stored twice.
func TestDestination_Kill9(t *testing.T) {
	js := extStream(t, "DSTKILL", "dst.kill", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	run := func(start int, killAfter int) (acked int) {
		//nolint:gosec // re-runs this test binary
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDestKill9Helper$", "-test.v")
		cmd.Env = append(os.Environ(), kill9Env+"=1", "KILL9_SUBJECT=dst.kill", fmt.Sprintf("KILL9_START=%d", start))
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			line := sc.Text()
			if !strings.HasPrefix(line, "ACK ") {
				continue
			}
			acked, _ = strconv.Atoi(strings.TrimPrefix(line, "ACK "))
			if acked >= start+killAfter {
				break
			}
		}
		if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		_ = cmd.Wait()

		return acked
	}

	acked := 0
	for round := 0; round < 3; round++ {
		acked = run(acked, 200)
		stored := storedIndexes(t, js, "DSTKILL")
		present := map[int]bool{}
		for _, v := range stored {
			present[v] = true
		}
		for i := 0; i < acked; i++ {
			if !present[i] {
				t.Fatalf("round %d: record %d was counted by Write before the kill and is not in the stream", round, i)
			}
		}
	}

	// Final state: no gap, order kept except for replayed records, and the
	// duplicates are only the in-flight batches of the kills.
	stored := storedIndexes(t, js, "DSTKILL")
	next, dups := 0, 0
	for _, v := range stored {
		switch {
		case v == next:
			next++
		case v < next:
			dups++
		default:
			t.Fatalf("record %d stored before %d: gap", v, next)
		}
	}
	if next < acked {
		t.Fatalf("stream holds %d distinct records in order, Write counted %d", next, acked)
	}
	if dups > 3*10 {
		t.Fatalf("%d duplicates after 3 kills, want at most one in-flight batch of 10 per kill", dups)
	}
	t.Logf("3 kills: counted %d, stored %d distinct, %d duplicates, 0 lost", acked, next, dups)
}
