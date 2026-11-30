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

package reduction

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/cloudwego/eino/adk"
	"github.com/cloudwego/eino/adk/filesystem"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/schema"
)

func TestCustomTruncationClosesUnusedStreamCopy(t *testing.T) {
	for _, enhanced := range []bool{false, true} {
		for _, fail := range []bool{false, true} {
			t.Run(map[bool]string{false: "plain", true: "enhanced"}[enhanced]+"/"+
				map[bool]string{false: "passthrough", true: "handler-error"}[fail], func(t *testing.T) {
				ctx := context.Background()
				failure := errors.New("handler failed")
				mw, err := New(ctx, &Config{
					Backend: filesystem.NewInMemoryBackend(),
					ToolConfig: map[string]*ToolReductionConfig{"custom": {
						TruncHandler: func(context.Context, *ToolDetail) (*TruncResult, error) {
							if fail {
								return nil, failure
							}
							return &TruncResult{NeedTrunc: false}, nil
						},
					}},
				})
				require.NoError(t, err)
				tc := &adk.ToolContext{Name: "custom", CallID: "call-1"}
				if enhanced {
					source, writer := schema.Pipe[*schema.ToolResult](1)
					defer writer.Close()
					endpoint, wrapErr := mw.WrapEnhancedStreamableToolCall(ctx,
						func(context.Context, *schema.ToolArgument, ...tool.Option) (*schema.StreamReader[*schema.ToolResult], error) {
							return source, nil
						}, tc)
					require.NoError(t, wrapErr)
					first := &schema.ToolResult{Parts: []schema.ToolOutputPart{{Type: schema.ToolPartTypeText, Text: "original"}}}
					if !fail {
						require.False(t, writer.Send(first, nil))
					}
					output, callErr := endpoint(ctx, &schema.ToolArgument{Text: "{}"})
					if fail {
						require.ErrorIs(t, callErr, failure)
					} else {
						require.NoError(t, callErr)
						require.NotNil(t, output)
						got, recvErr := output.Recv()
						require.NoError(t, recvErr)
						require.Equal(t, first, got)
						output.Close()
					}
					require.True(t, writer.Send(&schema.ToolResult{}, nil),
						"the discarded analysis copy must not keep the producer alive")
				} else {
					source, writer := schema.Pipe[string](1)
					defer writer.Close()
					endpoint, wrapErr := mw.WrapStreamableToolCall(ctx,
						func(context.Context, string, ...tool.Option) (*schema.StreamReader[string], error) {
							return source, nil
						}, tc)
					require.NoError(t, wrapErr)
					if !fail {
						require.False(t, writer.Send("original", nil))
					}
					output, callErr := endpoint(ctx, "{}")
					if fail {
						require.ErrorIs(t, callErr, failure)
					} else {
						require.NoError(t, callErr)
						require.NotNil(t, output)
						got, recvErr := output.Recv()
						require.NoError(t, recvErr)
						require.Equal(t, "original", got)
						output.Close()
					}
					require.True(t, writer.Send("late", nil),
						"the discarded analysis copy must not keep the producer alive")
				}
			})
		}
	}
}

func TestCustomTruncationStreamOwnership(t *testing.T) {
	for _, enhanced := range []bool{false, true} {
		for _, scenario := range []string{"nil-result", "nil-stream", "missing-backend", "write-error", "success"} {
			t.Run(map[bool]string{false: "plain", true: "enhanced"}[enhanced]+"/"+scenario, func(t *testing.T) {
				ctx := context.Background()
				failure := errors.New("write failed")
				cfg := &ToolReductionConfig{
					TruncHandler: func(_ context.Context, detail *ToolDetail) (*TruncResult, error) {
						switch scenario {
						case "nil-result":
							return nil, nil
						case "nil-stream":
							return &TruncResult{NeedTrunc: true}, nil
						default:
							return &TruncResult{
								NeedTrunc:        true,
								NeedOffload:      scenario != "success",
								StreamToolResult: detail.StreamToolResult,
								OffloadFilePath:  "/trunc/result",
								OffloadContent:   "original",
							}, nil
						}
					},
				}
				if scenario == "write-error" {
					cfg.Backend = &writeFailBackend{err: failure}
				}
				mw, err := New(ctx, &Config{
					Backend:    filesystem.NewInMemoryBackend(),
					ToolConfig: map[string]*ToolReductionConfig{"custom": cfg},
				})
				require.NoError(t, err)
				tc := &adk.ToolContext{Name: "custom", CallID: "ownership"}
				checkError := func(callErr error) {
					switch scenario {
					case "nil-result":
						require.ErrorContains(t, callErr, "nil result")
					case "nil-stream":
						require.ErrorContains(t, callErr, "nil stream")
					case "missing-backend":
						require.ErrorContains(t, callErr, "no backend")
					case "write-error":
						require.ErrorIs(t, callErr, failure)
					case "success":
						require.NoError(t, callErr)
					}
				}
				if enhanced {
					source, writer := schema.Pipe[*schema.ToolResult](1)
					defer writer.Close()
					value := &schema.ToolResult{Parts: []schema.ToolOutputPart{{Type: schema.ToolPartTypeText, Text: "original"}}}
					endpoint, wrapErr := mw.WrapEnhancedStreamableToolCall(ctx, func(context.Context, *schema.ToolArgument, ...tool.Option) (*schema.StreamReader[*schema.ToolResult], error) {
						return source, nil
					}, tc)
					require.NoError(t, wrapErr)
					output, callErr := endpoint(ctx, &schema.ToolArgument{Text: "{}"})
					checkError(callErr)
					if scenario == "success" {
						require.NotNil(t, output)
						require.False(t, writer.Send(value, nil))
						got, recvErr := output.Recv()
						require.NoError(t, recvErr)
						require.Equal(t, value, got)
						output.Close()
					} else {
						require.Nil(t, output)
					}
					// The buffer is empty, so an unclosed reader fails this
					// assertion without blocking or requiring a producer goroutine.
					require.True(t, writer.Send(value, nil), "source must be closed")
				} else {
					source, writer := schema.Pipe[string](1)
					defer writer.Close()
					endpoint, wrapErr := mw.WrapStreamableToolCall(ctx, func(context.Context, string, ...tool.Option) (*schema.StreamReader[string], error) {
						return source, nil
					}, tc)
					require.NoError(t, wrapErr)
					output, callErr := endpoint(ctx, "{}")
					checkError(callErr)
					if scenario == "success" {
						require.NotNil(t, output)
						require.False(t, writer.Send("original", nil))
						got, recvErr := output.Recv()
						require.NoError(t, recvErr)
						require.Equal(t, "original", got)
						output.Close()
					} else {
						require.Nil(t, output)
					}
					require.True(t, writer.Send("late", nil), "source must be closed")
				}
			})
		}
	}
}
