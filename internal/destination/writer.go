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
	"fmt"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/internal"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/nats-io/nats.go"
)

type jetstreamPublisher interface {
	Publish(subj string, data []byte, opts ...nats.PubOpt) (*nats.PubAck, error)
}

// Writer implements a JetStream writer.
// It writes messages asynchronously.
type Writer struct {
	subject     string
	publisher   jetstreamPublisher
	publishOpts []nats.PubOpt
	ackTimeout  time.Duration
}

// writerParams is an incoming params for the NewWriter function.
type writerParams struct {
	nc            internal.NATSClient
	subject       string
	retryWait     time.Duration
	retryAttempts int
	ackTimeout    time.Duration
}

// getPublishOptions returns a NATS publish options based on the WriterParams's fields.
func (p writerParams) getPublishOptions() []nats.PubOpt {
	var opts []nats.PubOpt

	if p.retryWait != 0 {
		opts = append(opts, nats.RetryWait(p.retryWait))
	}

	if p.retryAttempts != 0 {
		opts = append(opts, nats.RetryAttempts(p.retryAttempts))
	}

	return opts
}

// NewWriter creates new instance of the Writer.
func NewWriter(params writerParams) (*Writer, error) {
	jetstream, err := params.nc.JetStream()
	if err != nil {
		return nil, fmt.Errorf("get jetstream context: %w", err)
	}

	w := &Writer{
		subject:     params.subject,
		publisher:   jetstream,
		publishOpts: params.getPublishOptions(),
		ackTimeout:  params.ackTimeout,
	}

	return w, nil
}

// write publishes a record and returns only after the stream acknowledged it.
//
// Invariant 1: the caller acks a record to Conduit only after write returned
// nil, that is after the stream's PubAck. A failed or timed-out publish is
// reported as an error and the record is not counted as written.
func (w *Writer) write(ctx context.Context, record opencdc.Record) error {
	pubCtx := ctx
	if w.ackTimeout > 0 {
		var cancel context.CancelFunc
		// guard: ack-timeout tests=TestDestination_PausedServerTimesOut
		// Without a deadline a publish to a server that stopped answering
		// (half-open connection) blocks the pipeline forever, with no error.
		pubCtx, cancel = context.WithTimeout(ctx, w.ackTimeout)
		defer cancel()
	}

	publishOpts := make([]nats.PubOpt, 0, len(w.publishOpts)+1)
	publishOpts = append(publishOpts, w.publishOpts...)
	publishOpts = append(publishOpts, nats.Context(pubCtx))

	if _, err := w.publisher.Publish(w.subject, record.Bytes(), publishOpts...); err != nil {
		return classifyPublishError(err, w.subject, ctx.Err() != nil)
	}

	return nil
}
