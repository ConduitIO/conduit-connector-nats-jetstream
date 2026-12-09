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

package destination

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"
)

// Stable error codes returned by the destination. They are part of the
// connector's public contract: operators and tools match on the code, not on
// the message.
const (
	// CodeStreamNotFound means no stream stores the subject (never created,
	// deleted, or its subjects were edited).
	CodeStreamNotFound = "nats.destination.stream_not_found"
	// CodeAckTimeout means no publish acknowledgement arrived within ackTimeout.
	// The record may or may not be stored.
	CodeAckTimeout = "nats.destination.ack_timeout"
	// CodePublishRejected means the server answered and refused the record
	// (stream full with discard new, message too large, ...).
	CodePublishRejected = "nats.destination.publish_rejected"
	// CodePublishFailed is any other publish failure.
	CodePublishFailed = "nats.destination.publish_failed"
)

// CodedError is an error with a stable code, a message and a suggested fix.
type CodedError struct {
	Code string
	Msg  string
	Fix  string
	Err  error
}

func (e *CodedError) Error() string {
	s := fmt.Sprintf("%s: %s", e.Code, e.Msg)
	if e.Fix != "" {
		s += " (fix: " + e.Fix + ")"
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}

	return s
}

// Unwrap returns the underlying error.
func (e *CodedError) Unwrap() error { return e.Err }

// classifyPublishError turns a publish error into a CodedError. A cancelled
// parent context is returned as is (Conduit is stopping, nothing is wrong
// with the stream). parentDone reports whether the caller's context ended,
// so that a deadline of our own ackTimeout is told apart from it.
func classifyPublishError(err error, subject string, parentDone bool) error {
	var apiErr *nats.APIError

	switch {
	case parentDone && errors.Is(err, context.Canceled):
		return fmt.Errorf("publish: %w", err)
	case errors.Is(err, nats.ErrNoStreamResponse), errors.Is(err, nats.ErrNoResponders),
		errors.Is(err, nats.ErrStreamNotFound):
		return &CodedError{
			Code: CodeStreamNotFound,
			Msg:  fmt.Sprintf("no stream answered a publish to subject %q", subject),
			Fix:  "create a stream that stores the subject, or correct the subject; nothing was written for this record",
			Err:  err,
		}
	case errors.As(err, &apiErr), errors.Is(err, nats.ErrMaxPayload):
		return &CodedError{
			Code: CodePublishRejected,
			Msg:  fmt.Sprintf("the server refused a publish to subject %q", subject),
			Fix:  "check the stream's limits (max messages, bytes, message size) and its discard policy",
			Err:  err,
		}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, nats.ErrTimeout):
		return &CodedError{
			Code: CodeAckTimeout,
			Msg:  fmt.Sprintf("no acknowledgement for a publish to subject %q", subject),
			Fix: "the server may be unreachable, overloaded or the connection may lack publish permission; " +
				"the record may or may not be stored, so a retry can duplicate it (at-least-once)",
			Err: err,
		}
	default:
		return &CodedError{
			Code: CodePublishFailed,
			Msg:  fmt.Sprintf("publish to subject %q failed", subject),
			Err:  err,
		}
	}
}
