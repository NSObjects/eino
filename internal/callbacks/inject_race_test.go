/*
 * Copyright 2024 CloudWeGo Authors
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

package callbacks

import (
	"context"
	"sync"
	"testing"
)

type sliceRaceHandler struct {
	Handler
	id int
}

func TestOnPreservesSharedHandlerBackingArray(t *testing.T) {
	local := &sliceRaceHandler{id: 1}
	global := &sliceRaceHandler{id: 2}
	sentinel := &sliceRaceHandler{id: 3}
	backing := []Handler{local, sentinel}
	ctx := ctxWithManager(context.Background(), &manager{
		handlers:       backing[:1],
		globalHandlers: []Handler{global},
		runInfo:        &RunInfo{Name: "root"},
	})
	handle := func(ctx context.Context, input int, _ *RunInfo, handlers []Handler) (context.Context, int) {
		if len(handlers) != 2 || handlers[0] != local || handlers[1] != global {
			t.Errorf("unexpected handler order: %v", handlers)
		}
		return ctx, input
	}

	// The spare capacity belongs to another slice. On must not overwrite it.
	On(ctx, 1, handle, CallbackTiming(0), true)
	if backing[1] != sentinel {
		t.Fatal("On overwrote the shared handler backing array")
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 100; j++ {
				On(ctx, 1, handle, CallbackTiming(0), true)
				AppendHandlers(ctx, &RunInfo{Name: "child"}, sentinel)
			}
		}()
	}
	close(start)
	wg.Wait()
	if backing[1] != sentinel {
		t.Fatal("concurrent On overwrote the shared handler backing array")
	}
}
