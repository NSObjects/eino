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

package schema

import (
	"testing"
	"unicode/utf8"
)

func TestTruncateStringRuneBoundaries(t *testing.T) {
	tests := []struct {
		input string
		limit int
		want  string
	}{
		{"hello", 10, "hello"},
		{"hello", 5, "hello"},
		{"abcdef", 3, "abc..."},
		{"你好世界", 4, "你好世界"},
		{"你好世界", 3, "你好世..."},
		{"a😀中b", 3, "a😀中..."},
		{"😀", 1, "😀"},
		{"你好", 0, "..."},
		{"你好", -1, "..."},
		{"", -1, ""},
	}
	for _, tt := range tests {
		got := truncateString(tt.input, tt.limit)
		if got != tt.want || !utf8.ValidString(got) {
			t.Errorf("truncateString(%q, %d) = %q, want %q", tt.input, tt.limit, got, tt.want)
		}
	}
}
