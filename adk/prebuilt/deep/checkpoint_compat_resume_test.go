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

package deep

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/cloudwego/eino/adk"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/compose"
	mockModel "github.com/cloudwego/eino/internal/mock/components/model"
	"github.com/cloudwego/eino/schema"
)

type compatCheckpointStore struct {
	data map[string][]byte
}

func newCompatCheckpointStore() *compatCheckpointStore {
	return &compatCheckpointStore{data: make(map[string][]byte)}
}

func (s *compatCheckpointStore) Set(_ context.Context, key string, value []byte) error {
	s.data[key] = append([]byte(nil), value...)
	return nil
}

func (s *compatCheckpointStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	v, ok := s.data[key]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), v...), true, nil
}

type interruptingSubAgentTool struct {
	name         string
	waitDeadline bool
	observed     chan error
}

func (t *interruptingSubAgentTool) Info(_ context.Context) (*schema.ToolInfo, error) {
	return &schema.ToolInfo{
		Name: t.name,
		Desc: "interrupts on first call and resumes from stored state",
		ParamsOneOf: schema.NewParamsOneOfByParams(map[string]*schema.ParameterInfo{
			"action": {Type: schema.String},
		}),
	}, nil
}

func (t *interruptingSubAgentTool) InvokableRun(ctx context.Context, argumentsInJSON string, _ ...tool.Option) (string, error) {
	_, _, _ = tool.GetInterruptState[string](ctx)
	if t.waitDeadline {
		<-ctx.Done()
		t.observed <- ctx.Err()
		return "", ctx.Err()
	}
	return "resumed", nil
}

func readTestdataBytes(t *testing.T, filename string) []byte {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	assert.True(t, ok)
	p := filepath.Join(filepath.Dir(file), "testdata", filename)
	b, err := os.ReadFile(p)
	assert.NoError(t, err)
	assert.NotEmpty(t, b)
	return b
}

func runDeepAgentCheckpointCompat(t *testing.T, checkpointID string, filename string, timeout time.Duration, expectTimeout bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	data := readTestdataBytes(t, filename)

	store := newCompatCheckpointStore()
	assert.NoError(t, store.Set(ctx, checkpointID, data))

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	interruptToolName := "interrupt_in_subagent_tool"
	subTool := &interruptingSubAgentTool{name: interruptToolName, waitDeadline: expectTimeout, observed: make(chan error, 1)}

	deepModel := mockModel.NewMockBaseChatModel(ctrl)
	subModel := mockModel.NewMockBaseChatModel(ctrl)

	deepModel.EXPECT().Generate(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, msgs []*schema.Message, opts ...model.Option) (*schema.Message, error) {
			return schema.AssistantMessage("deep done", nil), nil
		}).AnyTimes()

	subModel.EXPECT().Generate(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, msgs []*schema.Message, opts ...model.Option) (*schema.Message, error) {
			return schema.AssistantMessage("sub done", nil), nil
		}).AnyTimes()

	subAgent, err := adk.NewChatModelAgent(ctx, &adk.ChatModelAgentConfig{
		Name:        "sub_chatmodel_agent",
		Description: "sub agent",
		Model:       subModel,
		ToolsConfig: adk.ToolsConfig{
			ToolsNodeConfig: compose.ToolsNodeConfig{
				Tools: []tool.BaseTool{subTool},
			},
		},
		MaxIterations: 4,
	})
	assert.NoError(t, err)

	deepAgent, err := New(ctx, &Config{
		Name:                   "deep",
		Description:            "deep agent",
		ChatModel:              deepModel,
		SubAgents:              []adk.Agent{subAgent},
		MaxIteration:           4,
		WithoutWriteTodos:      true,
		WithoutGeneralSubAgent: true,
		TaskToolTimeout:        timeout,
	})
	assert.NoError(t, err)

	runner := adk.NewRunner(ctx, adk.RunnerConfig{
		Agent:           deepAgent,
		CheckPointStore: store,
	})

	it, err := runner.Resume(ctx, checkpointID)
	assert.NoError(t, err)

	var sawDeepDone bool
	var sawAnyOutput bool
	var sawTimeout bool
	for {
		ev, ok := it.NextWithContext(ctx)
		if !ok {
			break
		}
		if expectTimeout && errors.Is(ev.Err, context.DeadlineExceeded) {
			sawTimeout = true
			continue
		}
		assert.NoError(t, ev.Err)
		if ev.Output != nil && ev.Output.MessageOutput != nil && ev.Output.MessageOutput.Message != nil {
			sawAnyOutput = true
			msg := ev.Output.MessageOutput.Message
			if msg.Role == schema.Assistant && strings.Contains(msg.Content, "deep done") {
				sawDeepDone = true
			}
		}
	}

	require.NoError(t, ctx.Err(), "the task must finish before the parent deadline")
	if expectTimeout {
		require.True(t, sawTimeout, "the resumed task should report a deadline error")
		require.False(t, sawDeepDone)
		select {
		case err := <-subTool.observed:
			require.ErrorIs(t, err, context.DeadlineExceeded)
		case <-time.After(3 * time.Second):
			t.Fatal("resumed subagent did not observe its deadline")
		}
		return
	}
	assert.True(t, sawAnyOutput)
	assert.True(t, sawDeepDone)
}

func TestDeepAgentCheckpointCompat_V0_8_Resume(t *testing.T) {
	tests := []struct {
		name         string
		checkpointID string
		filename     string
	}{
		{
			name:         "v0.7.37",
			checkpointID: "checkpoint_compat_v0_7_37",
			filename:     "checkpoint_data_v0.7.37.bin",
		},
		{
			name:         "v0.8.2",
			checkpointID: "checkpoint_compat_v0_8_2",
			filename:     "checkpoint_data_v0.8.2.bin",
		},
		{
			name:         "v0.8.3",
			checkpointID: "checkpoint_compat_v0_8_3",
			filename:     "checkpoint_data_v0.8.3.bin",
		},
		{
			name:         "v0.8.4",
			checkpointID: "checkpoint_compat_v0_8_4",
			filename:     "checkpoint_data_v0.8.4.bin",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runDeepAgentCheckpointCompat(t, tc.checkpointID, tc.filename, 5*time.Second, false)
		})
	}
}

func TestDeepAgentCheckpointResumeTaskTimeout(t *testing.T) {
	runDeepAgentCheckpointCompat(t, "checkpoint_compat_v0_8_4", "checkpoint_data_v0.8.4.bin", time.Second, true)
}
