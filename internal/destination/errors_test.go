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
	"testing"

	"github.com/nats-io/nats.go"
)

func TestClassifyPublishError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		err        error
		parentDone bool
		wantCode   string
		wantIs     error
	}{
		{"no stream response", nats.ErrNoStreamResponse, false, CodeStreamNotFound, nats.ErrNoStreamResponse},
		{"no responders", nats.ErrNoResponders, false, CodeStreamNotFound, nats.ErrNoResponders},
		{
			"api error", &nats.APIError{Code: 400, ErrorCode: 10077, Description: "maximum messages exceeded"},
			false, CodePublishRejected, nil,
		},
		{"max payload", nats.ErrMaxPayload, false, CodePublishRejected, nats.ErrMaxPayload},
		{"own deadline", context.DeadlineExceeded, false, CodeAckTimeout, context.DeadlineExceeded},
		{"nats timeout", nats.ErrTimeout, false, CodeAckTimeout, nats.ErrTimeout},
		{"conduit stopping", context.Canceled, true, "", context.Canceled},
		{"other", errors.New("boom"), false, CodePublishFailed, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := classifyPublishError(tt.err, "s", tt.parentDone)

			var ce *CodedError
			switch {
			case tt.wantCode == "" && errors.As(err, &ce):
				t.Fatalf("got code %s, want none", ce.Code)
			case tt.wantCode != "" && (!errors.As(err, &ce) || ce.Code != tt.wantCode):
				t.Fatalf("got %v, want code %s", err, tt.wantCode)
			}
			if tt.wantIs != nil && !errors.Is(err, tt.wantIs) {
				t.Fatalf("%v does not wrap %v", err, tt.wantIs)
			}
		})
	}
}
