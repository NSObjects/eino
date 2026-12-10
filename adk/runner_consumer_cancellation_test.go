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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/cloudwego/eino/schema"
)

// A non-cooperative producer waits for the test to release it, then publishes
// a late stream. Its writer can finish only when someone closes the reader.
type runnerConsumerProbe[M MessageType] struct {
	message M
	started chan struct{}
	release chan struct{}
	closed  chan bool
}

func (*runnerConsumerProbe[M]) Name(context.Context) string { return "consumer-probe" }

func (*runnerConsumerProbe[M]) Description(context.Context) string { return "consumer cancellation probe" }

func (a *runnerConsumerProbe[M]) Run(context.Context, *TypedAgentInput[M], ...AgentRunOption) *AsyncIterator[*TypedAgentEvent[M]] {
	iter, gen := NewAsyncIteratorPair[*TypedAgentEvent[M]]()
	go func() {
		defer gen.Close()
		close(a.started)
		<-a.release
		r, w := schema.Pipe[M](0)
		defer w.Close()
		gen.Send(&TypedAgentEvent[M]{Output: &TypedAgentOutput[M]{MessageOutput: &TypedMessageVariant[M]{
			IsStreaming: true, MessageStream: r,
		}}})
		a.closed <- w.Send(a.message, nil)
	}()
	return iter
}

func TestRunnerConsumerCancellation(t *testing.T) {
	t.Run("message", func(t *testing.T) {
		testRunnerConsumerCancellation(t, schema.UserMessage("input"))
	})
	t.Run("agentic", func(t *testing.T) {
		testRunnerConsumerCancellation(t, schema.UserAgenticMessage("input"))
	})
}

func testRunnerConsumerCancellation[M MessageType](t *testing.T, message M) {
	t.Helper()
	for _, explicitStop := range []bool{false, true} {
		name := "parent-cancel"
		if explicitStop {
			name = "explicit-stop"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			a := &runnerConsumerProbe[M]{
				message: message, started: make(chan struct{}), release: make(chan struct{}), closed: make(chan bool, 1),
			}
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(a.release) })
			runner := NewTypedRunner(TypedRunnerConfig[M]{Agent: a})
			iter, stop := runner.RunWithConsumerCancellation(ctx, []M{message})
			defer stop()
			select {
			case <-a.started:
			case <-time.After(3 * time.Second):
				t.Fatal("producer did not start")
			}

			deadline, end := context.WithTimeout(context.Background(), 3*time.Second)
			defer end()
			if explicitStop {
				stop()
				stop()
				require.NoError(t, ctx.Err(), "stop must not cancel the parent")
			} else {
				cancel()
				event, ok := iter.NextWithContext(deadline)
				require.True(t, ok)
				require.ErrorIs(t, event.Err, context.Canceled)
			}
			_, ok := iter.NextWithContext(deadline)
			require.False(t, ok)
			require.NoError(t, deadline.Err(), "forwarding must not wait for producer EOF")

			releaseOnce.Do(func() { close(a.release) })
			select {
			case closed := <-a.closed:
				require.True(t, closed, "late stream must be disposed")
			case <-time.After(3 * time.Second):
				t.Fatal("late stream was not closed")
			}
		})
	}
}

func TestRunnerConsumerPreservesSuccessAndError(t *testing.T) {
	ctx := context.Background()
	producerErr := errors.New("execution failed")
	runner := NewRunner(ctx, RunnerConfig{Agent: newMockRunnerAgent("probe", "probe", []*AgentEvent{
		{Output: &AgentOutput{MessageOutput: &MessageVariant{Message: schema.AssistantMessage("answer", nil)}}},
		{Err: producerErr},
	})})
	iter, stop := runner.RunWithConsumerCancellation(ctx, []Message{schema.UserMessage("input")})
	defer stop()
	deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	event, ok := iter.NextWithContext(deadline)
	require.True(t, ok)
	require.Equal(t, "answer", event.Output.MessageOutput.Message.Content)
	event, ok = iter.NextWithContext(deadline)
	require.True(t, ok)
	require.ErrorIs(t, event.Err, producerErr)
	_, ok = iter.NextWithContext(deadline)
	require.False(t, ok)
	require.NoError(t, deadline.Err())
}
