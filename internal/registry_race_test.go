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

package internal

import (
	"reflect"
	"sync"
	"testing"
)

func TestConcurrentConcatMergeRegistration(t *testing.T) {
	type registryValue int
	typ := reflect.TypeOf(registryValue(0))
	fn := func(v []registryValue) (registryValue, error) {
		return v[0] + v[1], nil
	}
	RegisterStreamChunkConcatFunc(fn)
	RegisterValuesMergeFunc(fn)
	t.Cleanup(func() {
		concatFuncsMu.Lock()
		delete(concatFuncs, typ)
		concatFuncsMu.Unlock()
		mergeFuncsMu.Lock()
		delete(mergeFuncs, typ)
		mergeFuncsMu.Unlock()
	})

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 100; j++ {
				RegisterStreamChunkConcatFunc(fn)
				RegisterValuesMergeFunc(fn)
				concat := GetConcatFunc(typ)
				if concat == nil {
					t.Error("missing concat function")
					return
				}
				got, err := concat(reflect.ValueOf([]registryValue{1, 2}))
				if err != nil || got.Interface() != registryValue(3) {
					t.Errorf("concat: %v, %v", got, err)
				}
				merge := GetMergeFunc(typ)
				if merge == nil {
					t.Error("missing merge function")
					return
				}
				merged, err := merge([]any{registryValue(1), registryValue(2)})
				if err != nil || merged != registryValue(3) {
					t.Errorf("merge: %v, %v", merged, err)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
}
