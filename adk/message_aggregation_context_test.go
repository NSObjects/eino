/*
 * Copyright 2026 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package adk

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/cloudwego/eino/schema"
)

func TestGetMessageWithContext(t *testing.T) {
	t.Run("message", func(t *testing.T) {
		testGetMessageWithContext(t, schema.UserMessage("input"))
	})
	t.Run("agentic", func(t *testing.T) {
		testGetMessageWithContext(t, schema.UserAgenticMessage("input"))
	})
}

func testGetMessageWithContext[M MessageType](t *testing.T, message M) {
	t.Helper()
	t.Run("success", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		mv := &TypedMessageVariant[M]{IsStreaming: true, MessageStream: schema.StreamReaderFromArray([]M{message})}
		got, err := mv.GetMessageWithContext(ctx)
		require.NoError(t, err)
		require.Equal(t, message, got)
	})
	t.Run("nonstream", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		mv := &TypedMessageVariant[M]{Message: message}
		got, err := mv.GetMessageWithContext(ctx)
		require.NoError(t, err)
		require.Equal(t, message, got)
	})
	t.Run("nil-context", func(t *testing.T) {
		mv := &TypedMessageVariant[M]{IsStreaming: true, MessageStream: schema.StreamReaderFromArray([]M{message})}
		got, err := mv.GetMessageWithContext(nil)
		require.NoError(t, err)
		require.Equal(t, message, got)
	})
	t.Run("producer-error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		r, w := schema.Pipe[M](1)
		defer w.Close()
		producerErr := errors.New("producer failed")
		require.False(t, w.Send(message, producerErr))
		mv := &TypedMessageVariant[M]{IsStreaming: true, MessageStream: r}
		_, err := mv.GetMessageWithContext(ctx)
		require.ErrorIs(t, err, producerErr)
		require.True(t, w.Send(message, nil), "reader must be closed on error")
	})
	t.Run("cancel-during-aggregation", func(t *testing.T) {
		testCancelMessageAggregation(t, message)
	})
}

func testCancelMessageAggregation[M MessageType](t *testing.T, message M) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r, w := schema.Pipe[M](1)
	defer w.Close()
	require.False(t, w.Send(message, nil))
	entered := make(chan struct{})
	converted := schema.StreamReaderWithConvert(r, func(m M) (M, error) {
		close(entered)
		return m, nil
	})
	mv := &TypedMessageVariant[M]{IsStreaming: true, MessageStream: converted}
	done := make(chan error, 1)
	go func() {
		_, err := mv.GetMessageWithContext(ctx)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("aggregation did not consume the first chunk")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("aggregation waited for producer EOF")
	}
	require.True(t, w.Send(message, nil), "reader must be closed after cancellation")
}
