// Copyright 2026 The llm-d Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kvcache_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"k8s.io/apimachinery/pkg/util/sets"

	"github.com/llm-d/llm-d-router/pkg/common/observability/semconv"
	"github.com/llm-d/llm-d-router/pkg/kvcache"
	"github.com/llm-d/llm-d-router/pkg/kvcache/kvblock"
)

func TestBlockLifecycleStoreMatchRemoveClear(t *testing.T) {
	for _, walk := range []bool{false, true} {
		t.Run(map[bool]string{true: "walker", false: "lookup"}[walk], func(t *testing.T) {
			t.Setenv("LLMD_KV_BLOCK_LIFECYCLE_TRACING", "true")
			recorder := setupSpanRecorder(t)
			ctx, request := otel.Tracer("test").Start(context.Background(), "request")
			defer request.End()
			engine := u64ToBlockKeys([]uint64{101, 102, 103})
			keys := u64ToBlockKeys([]uint64{201, 202, 203})
			base, err := kvblock.NewInMemoryIndex(kvblock.DefaultInMemoryIndexConfig())
			require.NoError(t, err)
			var backing kvblock.Index = base
			if !walk {
				backing = &lookupOnlyIndex{Index: base}
			}
			idx := kvblock.NewTracedIndex(backing)
			indexer := kvcache.NewIndexerForTest(&mockTokenProcessor{blockKeys: keys}, idx,
				kvcache.DefaultKVCacheBackendConfig())
			require.NoError(t, idx.Add(ctx, engine, keys,
				[]kvblock.PodEntry{{PodIdentifier: testPodA, DeviceTier: "gpu"}}))
			require.NoError(t, idx.Add(ctx, engine[:1], keys[:1],
				[]kvblock.PodEntry{{PodIdentifier: testPodB, DeviceTier: "gpu"}}))
			matches, err := indexer.MatchBlockKeys(ctx, keys, sets.New(testPodA, testPodB))
			require.NoError(t, err)
			require.Equal(t, 3, matches[testPodA].MatchedBlocks)
			require.Equal(t, 1, matches[testPodB].MatchedBlocks)
			require.NoError(t, idx.Evict(ctx, kvblock.EngineKey, engine[1:2],
				[]kvblock.PodEntry{{PodIdentifier: testPodA, DeviceTier: "gpu"}}))
			matches, err = indexer.MatchBlockKeys(ctx, keys, sets.New(testPodA, testPodB))
			require.NoError(t, err)
			require.Equal(t, 1, matches[testPodA].MatchedBlocks)
			require.NoError(t, idx.Clear(ctx, testPodA))
			matches, err = indexer.MatchBlockKeys(ctx, keys, sets.New(testPodA))
			require.NoError(t, err)
			require.Empty(t, matches)

			queries := map[string]sdktrace.ReadOnlySpan{}
			matchesRecorded := 0
			var phases []string
			for _, span := range recorder.Ended() {
				require.Equal(t, request.SpanContext().TraceID(), span.SpanContext().TraceID())
				require.Zero(t, span.DroppedAttributes())
				require.Zero(t, span.DroppedEvents())
				if span.Name() == "match_block_keys" {
					queries[span.SpanContext().SpanID().String()] = span
				}
				attrs := lifecycleAttrs(span)
				if span.Name() == semconv.LLMDKVCacheSpanBlockObservation {
					phases = append(phases, attrs[semconv.LLMDKVCacheLifecyclePhaseKey].AsString())
				}
				if span.Name() == semconv.LLMDKVCacheSpanBlockMatch {
					// The parent request's query determines which ordered keys the match covers.
					require.Equal(t, request.SpanContext().TraceID(), span.SpanContext().TraceID())
					require.Positive(t, attrs[semconv.LLMDKVCacheLifecycleMatchedBlocksKey].AsInt64())
					matchesRecorded++
				}
			}
			require.Len(t, queries, 3)
			require.Equal(t, 4, matchesRecorded)
			for _, phase := range []string{"add", "query", "evict", "evict_resolved", "evict_unmapped", "evict_removed"} {
				require.Contains(t, phases, phase)
			}
			for _, span := range recorder.Ended() {
				if span.Name() == semconv.LLMDKVCacheSpanBlockMatch {
					require.Contains(t, queries, span.Parent().SpanID().String())
				}
				if span.Name() == semconv.LLMDKVCacheSpanBlockLifecycle &&
					(lifecycleAttrs(span)[semconv.LLMDKVCacheLifecyclePhaseKey].AsString() == "evict_resolved" ||
						lifecycleAttrs(span)[semconv.LLMDKVCacheLifecyclePhaseKey].AsString() == "evict_removed") {
					require.Equal(t, []string{"202"},
						lifecycleAttrs(span)[semconv.LLMDKVCacheLifecycleKeysKey].AsStringSlice())
				}
			}
			// Block identities survive the same JSON encoding used by console exports.
			exported, err := json.Marshal(tracetest.SpanStubsFromReadOnlySpans(recorder.Ended()))
			require.NoError(t, err)
			var decoded []map[string]any
			require.NoError(t, json.Unmarshal(exported, &decoded))
			require.Len(t, decoded, len(recorder.Ended()))
			require.Contains(t, string(exported), `"202"`)
		})
	}
}

type lookupOnlyIndex struct{ kvblock.Index }

func lifecycleAttrs(span sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	result := map[attribute.Key]attribute.Value{}
	for _, attr := range span.Attributes() {
		result[attr.Key] = attr.Value
	}
	return result
}
