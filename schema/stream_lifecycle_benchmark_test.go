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

package schema

import (
	"io"
	"testing"
)

// BenchmarkStreamLifecycle measures the existing Recv API against the same
// workload before and after adding context-aware receives.
func BenchmarkStreamLifecycle(b *testing.B) {
	for _, name := range []string{"Pipe", "CopySequential", "CopyConcurrent"} {
		b.Run(name, func(b *testing.B) {
			r, w := Pipe[int](64)
			readers := []*StreamReader[int]{r}
			if name != "Pipe" {
				readers = r.Copy(2)
			}
			for _, reader := range readers {
				defer reader.Close()
			}

			b.ReportAllocs()
			b.ResetTimer()
			go func() {
				defer w.Close()
				for i := 0; i < b.N; i++ {
					if w.Send(i, nil) {
						return
					}
				}
			}()

			if name == "CopyConcurrent" {
				done := make(chan error, 1)
				go func() {
					for i := 0; i < b.N; i++ {
						if _, err := readers[1].Recv(); err != nil {
							done <- err
							return
						}
					}
					_, err := readers[1].Recv()
					done <- err
				}()
				for i := 0; i < b.N; i++ {
					if _, err := readers[0].Recv(); err != nil {
						b.Fatal(err)
					}
				}
				_, err := readers[0].Recv()
				if err != io.EOF {
					b.Fatalf("expected EOF, got %v", err)
				}
				if err := <-done; err != io.EOF {
					b.Fatalf("expected sibling EOF, got %v", err)
				}
			} else {
				for i := 0; i < b.N; i++ {
					for _, reader := range readers {
						if _, err := reader.Recv(); err != nil {
							b.Fatal(err)
						}
					}
				}
				for _, reader := range readers {
					if _, err := reader.Recv(); err != io.EOF {
						b.Fatalf("expected EOF, got %v", err)
					}
				}
			}
			b.StopTimer()
		})
	}
}
