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

package source

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
	"github.com/matryer/is"
)

// SDK v0.18.4 cancels the Open ctx at Teardown, waits for an in-flight Open
// and Read, and skips the connector's Teardown when they have not returned
// after 30 s. These tests run the source behind the real middleware chain
// (NewSource) against a fake NATS server that stalls at one point, so the
// blocking site is hit without Docker.

// fakeNATS is a TCP server that speaks just enough of the NATS protocol to
// stall a client at a chosen point.
type fakeNATS struct {
	ln net.Listener
}

type fakeMode int

const (
	// fakeSilent accepts the connection and sends nothing, so nats.Connect
	// waits for the server's INFO.
	fakeSilent fakeMode = iota
	// fakeNoPong completes the handshake (INFO, then PONG for the connect
	// PING) and then ignores everything, so a later Flush never gets its PONG.
	fakeNoPong
)

func startFakeNATS(t *testing.T, mode fakeMode) *fakeNATS {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	port := ln.Addr().(*net.TCPAddr).Port
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				if mode == fakeSilent {
					_, _ = c.Read(make([]byte, 1)) // returns when the client closes

					return
				}
				_, _ = fmt.Fprintf(c, "INFO {\"server_id\":\"fake\",\"server_name\":\"fake\","+
					"\"version\":\"2.10.20\",\"proto\":1,\"host\":\"127.0.0.1\",\"port\":%d,"+
					"\"headers\":true,\"max_payload\":1048576,\"jetstream\":true}\r\n", port)
				pongs := 0
				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if strings.HasPrefix(line, "PING") && pongs == 0 {
						pongs++
						_, _ = c.Write([]byte("PONG\r\n"))
					}
				}
			}()
		}
	}()

	return &fakeNATS{ln: ln}
}

func (f *fakeNATS) url() string { return "nats://" + f.ln.Addr().String() }

// waitForStack fails the test unless fn shows up on some goroutine's stack
// within 5 s. Without it a case can pass because the goroutine never reached
// the blocking call.
func waitForStack(t *testing.T, fn string) {
	t.Helper()
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(5 * time.Second)
	for {
		n := runtime.Stack(buf, true)
		if strings.Contains(string(buf[:n]), fn) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no goroutine is blocked in %s; the case does not exercise it\n%s", fn, buf[:n])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestTeardown_WhileOpenIsBlocked(t *testing.T) {
	tests := []struct {
		name      string
		mode      fakeMode
		blockedIn string
		// bound is how long Teardown may take. nats.Connect gives up on its
		// own after 2 s, so the bound for that case is below 2 s: otherwise
		// the case passes without the fix.
		bound time.Duration
	}{
		{name: "connect", mode: fakeSilent, blockedIn: "Options.Connect", bound: time.Second},
		{name: "advisory flush", mode: fakeNoPong, blockedIn: "(*Conn).FlushWithContext", bound: 5 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			srv := startFakeNATS(t, tc.mode)
			s := NewSource()
			is.NoErr(test.ConfigureSource(context.Background(), s,
				map[string]string{"urls": srv.url(), "stream": "S", "subject": "s.a"}))

			openDone := make(chan error, 1)
			go func() { openDone <- s.Open(context.Background(), nil) }()
			waitForStack(t, tc.blockedIn)

			start := time.Now()
			teardownDone := make(chan error, 1)
			go func() { teardownDone <- s.Teardown(context.Background()) }()
			select {
			case err := <-teardownDone:
				is.NoErr(err)
			case <-time.After(tc.bound):
				t.Fatalf("Teardown did not return within %s while Open was blocked", tc.bound)
			}
			t.Logf("Teardown returned after %s", time.Since(start))
			select {
			case err := <-openDone:
				is.True(err != nil) // the in-flight Open was cancelled
			default:
				t.Fatal("Teardown returned before the in-flight Open did")
			}

			is.True(s.Open(context.Background(), nil) != nil) // Open after Teardown errors
		})
	}
}

// Teardown without Open, and after an Open that failed, must return nil.
func TestTeardown_WithoutOpenAndAfterFailedOpen(t *testing.T) {
	is := is.New(t)
	is.NoErr(NewSource().Teardown(context.Background()))

	// Nothing listens here: Open fails in connect.
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	is.NoErr(err)
	addr := ln.Addr().String()
	is.NoErr(ln.Close())
	s := NewSource()
	is.NoErr(test.ConfigureSource(context.Background(), s,
		map[string]string{"urls": "nats://" + addr, "stream": "S", "subject": "s.a"}))
	err = s.Open(context.Background(), nil)
	is.True(err != nil)
	is.True(!errors.Is(err, context.Canceled))
	is.NoErr(s.Teardown(context.Background()))
}
