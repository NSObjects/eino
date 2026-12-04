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

package openai

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConcatRefusalPreservesInput(t *testing.T) {
	chunks := []*AssistantGenTextExtension{
		{Refusal: &OutputRefusal{Reason: "first"}},
		{},
		{Refusal: &OutputRefusal{Reason: " second"}},
	}
	for i := 0; i < 2; i++ {
		got, err := ConcatAssistantGenTextExtensions(chunks)
		require.NoError(t, err)
		require.NotNil(t, got.Refusal)
		assert.Equal(t, "first second", got.Refusal.Reason)
		assert.NotSame(t, chunks[0].Refusal, got.Refusal)
		assert.Equal(t, "first", chunks[0].Refusal.Reason)
		assert.Equal(t, " second", chunks[2].Refusal.Reason)
	}
	got, err := ConcatAssistantGenTextExtensions([]*AssistantGenTextExtension{{}})
	require.NoError(t, err)
	assert.Nil(t, got.Refusal)
	got, err = ConcatAssistantGenTextExtensions([]*AssistantGenTextExtension{{Refusal: &OutputRefusal{}}})
	require.NoError(t, err)
	require.NotNil(t, got.Refusal)
	assert.Empty(t, got.Refusal.Reason)
}

func TestConcatIndexedReasoningFragments(t *testing.T) {
	zero, one := 0, 1
	chunks := []*ReasoningExtension{
		{Content: []*ReasoningContent{{Index: &one, Text: "second"}}},
		nil,
		{Content: []*ReasoningContent{nil, {Index: &zero, Text: "first"}}},
		{Content: []*ReasoningContent{{Index: &one, Text: " result"}, {Index: &zero, Text: " result"}}},
	}
	got, err := ConcatReasoningExtensions(chunks)
	require.NoError(t, err)
	assert.Equal(t, []*ReasoningContent{{Text: "first result"}, {Text: "second result"}}, got.Content)
	assert.Equal(t, "second", chunks[0].Content[0].Text)
	assert.Equal(t, "first", chunks[2].Content[1].Text)

	got, err = ConcatReasoningExtensions([]*ReasoningExtension{
		{Content: []*ReasoningContent{{Text: "first"}, {Text: "second"}}},
	})
	require.NoError(t, err)
	assert.Equal(t, []*ReasoningContent{{Text: "first"}, {Text: "second"}}, got.Content)

	_, err = ConcatReasoningExtensions([]*ReasoningExtension{
		{Content: []*ReasoningContent{{Index: &zero, Text: "first"}, {Text: "second"}}},
	})
	require.Error(t, err)
}
