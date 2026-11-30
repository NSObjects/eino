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

package parent

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/cloudwego/eino/components/document"
	"github.com/cloudwego/eino/components/indexer"
	"github.com/cloudwego/eino/schema"
)

type testIndexer struct{}

func (t *testIndexer) Store(ctx context.Context, docs []*schema.Document, opts ...indexer.Option) (ids []string, err error) {
	ret := make([]string, len(docs))
	for i, d := range docs {
		ret[i] = d.ID
		if !strings.HasPrefix(d.ID, d.MetaData["parent"].(string)) {
			return nil, fmt.Errorf("invalid parent key")
		}
	}
	return ret, nil
}

type testTransformer struct {
}

func (t *testTransformer) Transform(ctx context.Context, src []*schema.Document, opts ...document.TransformerOption) ([]*schema.Document, error) {
	var ret []*schema.Document
	for _, d := range src {
		ret = append(ret, &schema.Document{
			ID:       d.ID,
			Content:  d.Content[:len(d.Content)/2],
			MetaData: deepCopyMap(d.MetaData),
		}, &schema.Document{
			ID:       d.ID,
			Content:  d.Content[len(d.Content)/2:],
			MetaData: deepCopyMap(d.MetaData),
		})
	}
	return ret, nil
}

func TestParentIndexer(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
		input  []*schema.Document
		want   []string
	}{
		{
			name: "success",
			config: &Config{
				Indexer:     &testIndexer{},
				Transformer: &testTransformer{},
				ParentIDKey: "parent",
				SubIDGenerator: func(ctx context.Context, parentID string, num int) ([]string, error) {
					ret := make([]string, num)
					for i := range ret {
						ret[i] = parentID + strconv.Itoa(i)
					}
					return ret, nil
				},
			},
			input: []*schema.Document{{
				ID:       "id",
				Content:  "1234567890",
				MetaData: map[string]interface{}{},
			}, {
				ID:       "ID",
				Content:  "0987654321",
				MetaData: map[string]interface{}{},
			}},
			want: []string{"id0", "id1", "ID0", "ID1"},
		},
	}
	ctx := context.Background()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index, err := NewIndexer(ctx, tt.config)
			if err != nil {
				t.Fatal(err)
			}
			ret, err := index.Store(ctx, tt.input)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(ret, tt.want) {
				t.Errorf("NewHeaderSplitter() got = %v, want %v", ret, tt.want)
			}
		})
	}
}

func deepCopyMap(in map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{})
	for k, v := range in {
		out[k] = v
	}
	return out
}

type interleavedTransformer struct {
	docs []*schema.Document
}

func (t *interleavedTransformer) Transform(context.Context, []*schema.Document, ...document.TransformerOption) ([]*schema.Document, error) {
	return t.docs, nil
}

type capturingParentIndexer struct {
	docs  []*schema.Document
	calls int
}

func (c *capturingParentIndexer) Store(_ context.Context, docs []*schema.Document, _ ...indexer.Option) ([]string, error) {
	c.calls++
	c.docs = docs
	ids := make([]string, len(docs))
	for i, doc := range docs {
		ids[i] = doc.ID
	}
	return ids, nil
}

func TestParentIndexerInterleavedSubDocuments(t *testing.T) {
	for _, scenario := range []string{"success", "generator-error", "wrong-count", "nil-document"} {
		t.Run(scenario, func(t *testing.T) {
			docs := []*schema.Document{
				{ID: "a", Content: "a first"},
				{ID: "b", Content: "b first", MetaData: map[string]any{"keep": true}},
				{ID: "a", Content: "a second"},
				{ID: "b", Content: "b second"},
				{ID: "c", Content: "c first"},
			}
			if scenario == "nil-document" {
				docs[3] = nil
			}
			backend := &capturingParentIndexer{}
			var calls []string
			genErr := errors.New("generator failed")
			idx, err := NewIndexer(context.Background(), &Config{
				Indexer:     backend,
				Transformer: &interleavedTransformer{docs: docs},
				ParentIDKey: "parent",
				SubIDGenerator: func(_ context.Context, parentID string, num int) ([]string, error) {
					calls = append(calls, fmt.Sprintf("%s:%d", parentID, num))
					if parentID == "b" {
						switch scenario {
						case "generator-error":
							return nil, genErr
						case "wrong-count":
							return []string{"b-0"}, nil
						}
					}
					ids := make([]string, num)
					for i := range ids {
						ids[i] = fmt.Sprintf("%s-%d", parentID, i)
					}
					return ids, nil
				},
			})
			require.NoError(t, err)
			ids, err := idx.Store(context.Background(), nil)
			if scenario == "success" {
				require.NoError(t, err)
				require.Equal(t, []string{"a-0", "b-0", "a-1", "b-1", "c-0"}, ids)
				require.Equal(t, []string{"a:2", "b:2", "c:1"}, calls)
				require.Equal(t, 1, backend.calls)
				require.Len(t, backend.docs, 5)
				for i, parentID := range []string{"a", "b", "a", "b", "c"} {
					require.Same(t, docs[i], backend.docs[i])
					require.Equal(t, parentID, backend.docs[i].MetaData["parent"])
				}
				require.Equal(t, true, docs[1].MetaData["keep"])
				return
			}
			require.Error(t, err)
			require.Nil(t, ids)
			require.Zero(t, backend.calls)
			switch scenario {
			case "generator-error":
				require.ErrorIs(t, err, genErr)
				require.Equal(t, []string{"a:2", "b:2"}, calls)
			case "wrong-count":
				require.ErrorContains(t, err, "generated sub IDs")
				require.Equal(t, []string{"a:2", "b:2"}, calls)
			case "nil-document":
				require.ErrorContains(t, err, "nil document")
				require.Empty(t, calls)
			}
			for i, parentID := range []string{"a", "b", "a", "b", "c"} {
				if docs[i] != nil {
					require.Equal(t, parentID, docs[i].ID)
					require.NotContains(t, docs[i].MetaData, "parent")
				}
			}
		})
	}
}
