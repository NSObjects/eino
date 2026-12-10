/*
 * Copyright 2025 CloudWeGo Authors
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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/cloudwego/eino/schema"
)

func TestSessionStreamScopeRelease(t *testing.T) {
	scope := &sessionStreamScope{}
	var closed int32
	closeReader := func() { atomic.AddInt32(&closed, 1) }
	release := scope.track(closeReader)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		release()
	}()
	go func() {
		defer wg.Done()
		scope.stop()
	}()
	wg.Wait()
	release()
	scope.stop()
	require.Equal(t, int32(1), atomic.LoadInt32(&closed))

	// A stream registered after stop must be disposed, not retained.
	late := scope.track(closeReader)
	late()
	require.Equal(t, int32(2), atomic.LoadInt32(&closed))
	require.Empty(t, scope.readers)
}

func TestRunnerStopReleasesRecordedSessionStream(t *testing.T) {
	t.Run("message", func(t *testing.T) {
		testRunnerStopReleasesRecordedSessionStream(t, schema.AssistantMessage("answer", nil))
	})
	t.Run("agentic", func(t *testing.T) {
		testRunnerStopReleasesRecordedSessionStream(t, schema.UserAgenticMessage("answer"))
	})
}

func testRunnerStopReleasesRecordedSessionStream[M MessageType](t *testing.T, message M) {
	t.Helper()
	a := &runnerConsumerProbe[M]{
		message: message, started: make(chan struct{}), release: make(chan struct{}), closed: make(chan bool, 1),
	}
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(a.release) })
	runner := NewTypedRunner(TypedRunnerConfig[M]{Agent: a, EnableStreaming: true})
	iter, stop := runner.RunWithConsumerCancellation(context.Background(), []M{message})
	defer stop()
	releaseOnce.Do(func() { close(a.release) })

	deadline, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	event, ok := iter.NextWithContext(deadline)
	require.True(t, ok)
	require.NoError(t, event.Err)
	require.NotNil(t, event.Output)
	// The caller owns one reader, and the session owns the other.
	event.Output.MessageOutput.MessageStream.Close()
	stop()
	select {
	case closed := <-a.closed:
		require.True(t, closed, "the session history reader must not retain the source")
	case <-deadline.Done():
		t.Fatal("session stream prevented producer from exiting")
	}
}

func TestSessionAggregationObservesConsumerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	scope := &sessionStreamScope{}
	defer scope.stop()
	ctx = context.WithValue(withEventConsumerWaitContext(ctx), sessionStreamScopeKey{}, scope)
	r, w := schema.Pipe[Message](1)
	defer w.Close()
	require.False(t, w.Send(schema.AssistantMessage("partial", nil), nil))
	entered := make(chan struct{})
	converted := schema.StreamReaderWithConvert(r, func(m Message) (Message, error) {
		close(entered)
		return m, nil
	})
	readers := converted.Copy(2)
	defer readers[0].Close()
	session := newRunSession()
	session.addEventWithContext(ctx, &AgentEvent{Output: &AgentOutput{MessageOutput: &MessageVariant{
		IsStreaming: true, MessageStream: readers[1],
	}}})
	wrapper := session.getEvents()[0]
	done := make(chan error, 1)
	go func() {
		_, err := getMessageFromWrappedEvent(wrapper)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("history aggregation did not start")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("history aggregation waited for producer EOF")
	}
	scope.mu.Lock()
	remaining := len(scope.readers)
	scope.mu.Unlock()
	require.Zero(t, remaining)
}
