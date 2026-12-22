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
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
	"github.com/matryer/is"
	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog"
	"go.uber.org/goleak"
)

// SDK v0.18.4 cancels the Open ctx at Teardown, waits for an in-flight Open
// and Read, and skips the connector's Teardown when they have not returned
// after 30 s. These tests run the source behind the real middleware chain
// (NewSource) against a fake NATS server that stalls at one point, so the
// blocking site is hit without Docker.

// fakeNATS is a TCP server that speaks just enough of the NATS protocol to
// stall a client at a chosen point.
type fakeNATS struct {
	ln         net.Listener
	clientGone chan struct{}
}

type fakeMode int

const (
	// fakeSilent accepts the connection and sends nothing, so nats.Connect
	// waits for the server's INFO.
	fakeSilent fakeMode = iota
	// fakeNoPong completes the handshake (INFO, then PONG for the connect
	// PING) and then ignores everything, so a later Flush never gets its PONG.
	fakeNoPong
	// fakeSlowPong answers the connect PING after 600 ms, so a connect can
	// finish after the caller gave up. It signals clientGone when the client
	// closes the connection.
	fakeSlowPong
)

func startFakeNATS(t *testing.T, mode fakeMode) *fakeNATS {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	port := ln.Addr().(*net.TCPAddr).Port
	gone := make(chan struct{}, 8)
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
						gone <- struct{}{}

						return
					}
					if strings.HasPrefix(line, "PING") && pongs == 0 {
						pongs++
						if mode == fakeSlowPong {
							time.Sleep(600 * time.Millisecond)
						}
						_, _ = c.Write([]byte("PONG\r\n"))
					}
				}
			}()
		}
	}()

	return &fakeNATS{ln: ln, clientGone: gone}
}

func (f *fakeNATS) close() { _ = f.ln.Close() }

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
		// bound is how long the in-flight Open may take to return once Teardown
		// starts (the SDK waits for it, within 30 s). nats.Connect gives up on its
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

			type opened struct {
				err error
				at  time.Time
			}
			openDone := make(chan opened, 1)
			go func() {
				err := s.Open(context.Background(), nil)
				openDone <- opened{err, time.Now()}
			}()
			waitForStack(t, tc.blockedIn)

			start := time.Now()
			teardownDone := make(chan error, 1)
			go func() { teardownDone <- s.Teardown(context.Background()) }()
			// Teardown may also wait (bounded by closeWait) for an abandoned
			// connect attempt; that is separate from the SDK's 30 s limit.
			select {
			case err := <-teardownDone:
				is.NoErr(err)
			case <-time.After(tc.bound + closeWait + time.Second):
				t.Fatal("Teardown did not return")
			}
			select {
			case o := <-openDone:
				is.True(o.err != nil) // the in-flight Open was cancelled
				if d := o.at.Sub(start); d > tc.bound {
					t.Fatalf("Open returned %s after Teardown started, want within %s", d, tc.bound)
				}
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

// applyOptions applies connection options to a nats.Options so a test can call
// the handlers they install.
func applyOptions(t *testing.T, opts []nats.Option) nats.Options {
	t.Helper()
	var o nats.Options
	for _, opt := range opts {
		if err := opt(&o); err != nil {
			t.Fatal(err)
		}
	}

	return o
}

var nopLogger = zerolog.Nop()

// A late event from a connect attempt that lost the race with ctx must not
// write the Source's state, or it taints a later Open. The abandoned=false
// half shows the handlers do write it, so the test cannot pass vacuously.
func TestConnect_AbandonedAttemptDoesNotTouchSource(t *testing.T) {
	for _, abandoned := range []bool{true, false} {
		t.Run(fmt.Sprintf("abandoned=%v", abandoned), func(t *testing.T) {
			is := is.New(t)
			s := &Source{}
			flag := &atomic.Bool{}
			flag.Store(abandoned)
			o := applyOptions(t, s.handlerOptions(&nopLogger, flag, make(chan struct{})))
			o.AsyncErrorCB(nil, nil, nats.ErrPermissionViolation)
			o.DisconnectedErrCB(nil, errors.New("late"))
			is.Equal(s.permViolation.Load() == nil, abandoned)
			is.Equal(s.disconnectedAt.Load() == nil, abandoned)
		})
	}
}

// A new connect starts from clean state.
func TestConnect_ResetsState(t *testing.T) {
	is := is.New(t)
	srv := startFakeNATS(t, fakeSilent)
	raw := &Source{}
	is.NoErr(test.ConfigureSource(context.Background(), raw,
		map[string]string{"urls": srv.url(), "stream": "S", "subject": "s.a"}))
	msg := "stale"
	now := time.Now()
	raw.permViolation.Store(&msg)
	raw.disconnectedAt.Store(&now)
	raw.adminEvent.Store(&msg)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = raw.connect(ctx)
	is.True(raw.permViolation.Load() == nil)
	is.True(raw.disconnectedAt.Load() == nil)
	is.True(raw.adminEvent.Load() == nil)
	is.NoErr(raw.Teardown(context.Background()))
}

// Teardown waits for a connect attempt abandoned by a cancelled Open, so it
// leaves no goroutine behind.
func TestTeardown_WaitsForAbandonedConnect(t *testing.T) {
	is := is.New(t)
	srv := startFakeNATS(t, fakeSilent)
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	raw := &Source{}
	is.NoErr(test.ConfigureSource(context.Background(), raw,
		map[string]string{"urls": srv.url(), "stream": "S", "subject": "s.a"}))
	ctx, cancel := context.WithCancel(context.Background())
	openDone := make(chan error, 1)
	go func() { openDone <- raw.Open(ctx, nil) }()
	waitForStack(t, "Options.Connect")
	cancel()
	is.True(<-openDone != nil)

	start := time.Now()
	is.NoErr(raw.Teardown(context.Background()))
	is.True(time.Since(start) < closeWait) // bounded, not a hang
	// No retry: the abandoned connect must be gone the moment Teardown returns.
	buf := make([]byte, 1<<20)
	is.True(!strings.Contains(string(buf[:runtime.Stack(buf, true)]), "Options.Connect"))
	srv.close() // the fake's own goroutines are not the subject
}

// A connect that completes after Open gave up must be closed, not leaked.
func TestConnect_LateConnectionIsClosed(t *testing.T) {
	is := is.New(t)
	srv := startFakeNATS(t, fakeSlowPong)
	raw := &Source{}
	is.NoErr(test.ConfigureSource(context.Background(), raw,
		map[string]string{"urls": srv.url(), "stream": "S", "subject": "s.a"}))
	ctx, cancel := context.WithCancel(context.Background())
	openDone := make(chan error, 1)
	go func() { openDone <- raw.Open(ctx, nil) }()
	waitForStack(t, "Options.Connect")
	cancel()
	is.True(<-openDone != nil)
	is.NoErr(raw.Teardown(context.Background())) // waits for the attempt to end
	select {
	case <-srv.clientGone:
	case <-time.After(2 * time.Second):
		t.Fatal("the connection that completed after ctx ended was not closed")
	}
}

// Open gives up after the connect goroutine finished nats.Connect and before it
// handed the connection over. Ownership is decided by one compare-and-swap, so
// the goroutine sees it lost and closes the connection.
func TestConnect_GiveUpBetweenConnectAndHandover(t *testing.T) {
	is := is.New(t)
	srv := startFakeNATS(t, fakeNoPong) // the handshake completes
	entered, release := make(chan struct{}), make(chan struct{})
	raw := &Source{testAfterConnect: func() {
		close(entered)
		<-release
	}}
	is.NoErr(test.ConfigureSource(context.Background(), raw,
		map[string]string{"urls": srv.url(), "stream": "S", "subject": "s.a"}))
	ctx, cancel := context.WithCancel(context.Background())
	openDone := make(chan error, 1)
	go func() { openDone <- raw.Open(ctx, nil) }()
	<-entered // connected, ownership not decided yet
	cancel()
	is.True(<-openDone != nil)
	close(release)
	is.NoErr(raw.Teardown(context.Background()))
	select {
	case <-srv.clientGone:
	case <-time.After(2 * time.Second):
		t.Fatal("the connection was leaked")
	}
}

// Open gives up after the connect goroutine won ownership but before the
// hand-over: Open loses the compare-and-swap and must close the connection it
// receives.
func TestConnect_GiveUpAfterHandoverStarted(t *testing.T) {
	is := is.New(t)
	srv := startFakeNATS(t, fakeNoPong) // the handshake completes
	entered, release := make(chan struct{}), make(chan struct{})
	raw := &Source{testAfterOwn: func() {
		close(entered)
		<-release
	}}
	is.NoErr(test.ConfigureSource(context.Background(), raw,
		map[string]string{"urls": srv.url(), "stream": "S", "subject": "s.a"}))
	ctx, cancel := context.WithCancel(context.Background())
	openDone := make(chan error, 1)
	go func() { openDone <- raw.Open(ctx, nil) }()
	<-entered // the goroutine owns the connection and has not sent it
	cancel()
	time.Sleep(200 * time.Millisecond) // let Open lose the CAS and block on the receive
	close(release)
	is.True(<-openDone != nil)
	is.NoErr(raw.Teardown(context.Background()))
	select {
	case <-srv.clientGone:
	case <-time.After(2 * time.Second):
		t.Fatal("Open did not close the connection it received after giving up")
	}
}
