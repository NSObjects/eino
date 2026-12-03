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

package compose

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestConvertToMapValueNestedWriteback(t *testing.T) {
	type leaf struct {
		X string
		Y string
	}
	type nested struct {
		Leaf leaf
		Items map[string]leaf
	}
	t.Run("direct struct fields", func(t *testing.T) {
		got := convertTo(map[string]any{
			(&FieldPath{"a", "X"}).join(): "x",
			(&FieldPath{"a", "Y"}).join(): "y",
		}, reflect.TypeOf(map[string]leaf{}))
		assert.Equal(t, map[string]leaf{"a": {X: "x", Y: "y"}}, got)
	})
	t.Run("nested struct and map", func(t *testing.T) {
		got := convertTo(map[string]any{
			(&FieldPath{"a", "Leaf", "X"}).join():       "x",
			(&FieldPath{"a", "Leaf", "Y"}).join():       "y",
			(&FieldPath{"a", "Items", "b", "X"}).join(): "bx",
			(&FieldPath{"a", "Items", "b", "Y"}).join(): "by",
		}, reflect.TypeOf(map[string]nested{}))
		assert.Equal(t, map[string]nested{
			"a": {Leaf: leaf{X: "x", Y: "y"}, Items: map[string]leaf{"b": {X: "bx", Y: "by"}}},
		}, got)
	})
	t.Run("interface map", func(t *testing.T) {
		got := convertTo(map[string]any{
			(&FieldPath{"a", "b", "x"}).join(): "x",
			(&FieldPath{"a", "b", "y"}).join(): "y",
		}, reflect.TypeOf(map[string]any{}))
		assert.Equal(t, map[string]any{"a": map[string]any{"b": map[string]any{"x": "x", "y": "y"}}}, got)
	})
	t.Run("pointer to map", func(t *testing.T) {
		got := convertTo(map[string]any{
			(&FieldPath{"a", "X"}).join(): "x",
			(&FieldPath{"a", "Y"}).join(): "y",
		}, reflect.TypeOf((*map[string]leaf)(nil)))
		want := map[string]leaf{"a": {X: "x", Y: "y"}}
		assert.Equal(t, &want, got)
	})
}
