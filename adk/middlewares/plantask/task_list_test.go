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

package plantask

import (
	"context"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/bytedance/sonic"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTaskListTool(t *testing.T) {
	ctx := context.Background()
	backend := newInMemoryBackend()
	baseDir := "/tmp/tasks"
	lock := &sync.Mutex{}

	tool := newTaskListTool(backend, baseDir, lock)

	info, err := tool.Info(ctx)
	assert.NoError(t, err)
	assert.Equal(t, TaskListToolName, info.Name)
	assert.Equal(t, taskListToolDesc, info.Desc)

	result, err := tool.InvokableRun(ctx, `{}`)
	assert.NoError(t, err)
	assert.Equal(t, `{"result":"No tasks found."}`, result)

	task1 := &task{ID: "1", Subject: "Task 1", Status: taskStatusPending, BlockedBy: []string{"2"}}
	task1JSON, _ := sonic.MarshalString(task1)
	_ = backend.Write(ctx, &WriteRequest{FilePath: filepath.Join(baseDir, "1.json"), Content: task1JSON})

	task2 := &task{ID: "2", Subject: "Task 2", Status: taskStatusInProgress, Owner: "agent1"}
	task2JSON, _ := sonic.MarshalString(task2)
	_ = backend.Write(ctx, &WriteRequest{FilePath: filepath.Join(baseDir, "2.json"), Content: task2JSON})

	result, err = tool.InvokableRun(ctx, `{}`)
	assert.NoError(t, err)
	assert.Contains(t, result, "#1 ["+taskStatusPending+"] Task 1")
	assert.Contains(t, result, "[blocked by #2]")
	assert.Contains(t, result, "#2 ["+taskStatusInProgress+"] Task 2")
	assert.Contains(t, result, "[owner: agent1]")
}

func TestTaskListNumericOrder(t *testing.T) {
	ctx := context.Background()
	backend := newInMemoryBackend()
	baseDir := filepath.Clean("/tmp/tasks")
	for _, id := range []string{"11", "2", "10", "1", "3", "9223372036854775808"} {
		data, err := sonic.MarshalString(&task{ID: id, Subject: "Task " + id, Status: taskStatusPending})
		require.NoError(t, err)
		require.NoError(t, backend.Write(ctx, &WriteRequest{
			FilePath: filepath.Join(baseDir, id+".json"), Content: data,
		}))
	}
	result, err := newTaskListTool(backend, baseDir, &sync.Mutex{}).InvokableRun(ctx, "{}")
	require.NoError(t, err)
	last := -1
	for _, id := range []string{"1", "2", "3", "10", "11", "9223372036854775808"} {
		pos := strings.Index(result, "#"+id+" [")
		require.Greater(t, pos, last)
		last = pos
	}
}

func TestTaskIDLessTotalOrder(t *testing.T) {
	ids := []string{"invalid", "9223372036854775808", "2", "01", "10", "1", "00", "", "0", "9223372036854775807", "02", "-1"}
	want := []string{"0", "00", "01", "1", "02", "2", "10", "9223372036854775807", "9223372036854775808", "", "-1", "invalid"}
	sort.Slice(ids, func(i, j int) bool { return taskIDLess(ids[i], ids[j]) })
	require.Equal(t, want, ids)
	for i, a := range want {
		for j, b := range want {
			assert.Equal(t, i < j, taskIDLess(a, b), "%q vs %q", a, b)
		}
	}
}
