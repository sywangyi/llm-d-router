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

package kvblock_test

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/llm-d/llm-d-router/pkg/common/observability/semconv"
	"github.com/llm-d/llm-d-router/pkg/kvcache/kvblock"
)

func TestBlockLifecycleChunksAndMappings(t *testing.T) {
	t.Setenv("LLMD_KV_BLOCK_LIFECYCLE_TRACING", "true")
	recorder := setupSpanRecorder(t)
	base, err := kvblock.NewInMemoryIndex(kvblock.DefaultInMemoryIndexConfig())
	require.NoError(t, err)
	idx := kvblock.NewTracedIndex(base)
	ctx, request := otel.Tracer("test").Start(context.Background(), "request")
	defer request.End()

	// More than 128 chunks exercises the SDK's default per-span event limit.
	keys := make([]kvblock.BlockHash, 9001)
	engine := make([]kvblock.BlockHash, len(keys))
	for i := range keys {
		keys[i] = kvblock.BlockHash(uint64(i) + 1<<63)
		engine[i] = kvblock.BlockHash(i + 1)
	}
	entries := []kvblock.PodEntry{{PodIdentifier: "pod-a", DeviceTier: "GPU", HasGroup: true, GroupIdx: 7}}
	require.NoError(t, idx.Add(ctx, engine, keys, entries))

	var captured, related []string
	var chunks int
	for _, span := range recorder.Ended() {
		require.Zero(t, span.DroppedAttributes())
		require.Zero(t, span.DroppedEvents())
		if span.Name() != semconv.LLMDKVCacheSpanBlockLifecycle {
			continue
		}
		attrs := spanAttributes(span)
		require.Equal(t, "add", attrs[semconv.LLMDKVCacheLifecyclePhaseKey].AsString())
		require.EqualValues(t, len(captured), attrs[semconv.LLMDKVCacheLifecycleOffsetKey].AsInt64())
		require.EqualValues(t, len(keys), attrs[semconv.LLMDKVCacheLifecycleTotalKey].AsInt64())
		batch := attrs[semconv.LLMDKVCacheLifecycleKeysKey].AsStringSlice()
		require.LessOrEqual(t, len(batch), 64)
		captured = append(captured, batch...)
		related = append(related, attrs[semconv.LLMDKVCacheLifecycleRelatedKeysKey].AsStringSlice()...)
		var decoded kvblock.PodEntry
		require.NoError(t, json.Unmarshal([]byte(attrs[semconv.LLMDKVCacheLifecycleEntriesKey].AsStringSlice()[0]), &decoded))
		require.Equal(t, entries[0], decoded)
		chunks++
	}
	require.Greater(t, chunks, 128)
	require.Len(t, captured, len(keys))
	require.Len(t, related, len(keys))
	for i := range keys {
		require.Equal(t, strconv.FormatUint(uint64(engine[i]), 10), captured[i])
		require.Equal(t, strconv.FormatUint(uint64(keys[i]), 10), related[i])
	}
	add := spanByName(t, recorder.Ended(), "index_add")
	require.Equal(t, request.SpanContext().SpanID(), add.Parent().SpanID())
	require.Len(t, add.Events(), 1)
	require.Equal(t, "index_operation_complete", add.Events()[0].Name)
}

func TestBlockLifecycleMappingGeometry(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		engine, request         []kvblock.BlockHash
		wantEngine, wantRequest []string
	}{
		{"many_to_one", []kvblock.BlockHash{1, 2, 3, 4}, []kvblock.BlockHash{9}, []string{"1", "2", "3", "4"}, []string{"9", "9", "9", "9"}},
		{"one_to_many", []kvblock.BlockHash{1}, []kvblock.BlockHash{9, 10, 11, 12}, []string{"1", "1", "1", "1"}, []string{"9", "10", "11", "12"}},
		{"speculative", nil, []kvblock.BlockHash{9}, []string{"9"}, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("LLMD_KV_BLOCK_LIFECYCLE_TRACING", "true")
			recorder := setupSpanRecorder(t)
			base, err := kvblock.NewInMemoryIndex(kvblock.DefaultInMemoryIndexConfig())
			require.NoError(t, err)
			require.NoError(t, kvblock.NewTracedIndex(base).Add(context.Background(), tc.engine, tc.request,
				[]kvblock.PodEntry{{PodIdentifier: "pod-a", Speculative: tc.engine == nil}}))
			chunk := spanByName(t, recorder.Ended(), semconv.LLMDKVCacheSpanBlockLifecycle)
			attrs := spanAttributes(chunk)
			require.Equal(t, tc.wantEngine, attrs[semconv.LLMDKVCacheLifecycleKeysKey].AsStringSlice())
			require.Equal(t, tc.wantRequest, attrs[semconv.LLMDKVCacheLifecycleRelatedKeysKey].AsStringSlice())
		})
	}
}

func TestBlockLifecycleErrorsAndClear(t *testing.T) {
	t.Setenv("LLMD_KV_BLOCK_LIFECYCLE_TRACING", "true")
	recorder := setupSpanRecorder(t)
	wantErr := errors.New("index failure")
	idx := kvblock.NewTracedIndex(&failingIndex{err: wantErr})
	keys := []kvblock.BlockHash{1}
	entries := []kvblock.PodEntry{{PodIdentifier: "pod-a", DeviceTier: "GPU"}}
	require.ErrorIs(t, idx.Add(context.Background(), keys, keys, entries), wantErr)
	require.ErrorIs(t, idx.Evict(context.Background(), kvblock.EngineKey, keys, entries), wantErr)
	require.ErrorIs(t, idx.Clear(context.Background(), "pod-a"), wantErr)
	for _, name := range []string{"index_add", "index_evict", semconv.LLMDKVCacheSpanIndexClear} {
		span := spanByName(t, recorder.Ended(), name)
		require.Equal(t, codes.Error, span.Status().Code)
		require.Equal(t, wantErr.Error(), span.Status().Description)
	}
}

func TestBlockLifecycleEvictionEffects(t *testing.T) {
	t.Setenv("LLMD_KV_BLOCK_LIFECYCLE_TRACING", "true")
	recorder := setupSpanRecorder(t)
	base, err := kvblock.NewInMemoryIndex(kvblock.DefaultInMemoryIndexConfig())
	require.NoError(t, err)
	idx := kvblock.NewTracedIndex(base)
	ctx := context.Background()
	gpu := kvblock.PodEntry{PodIdentifier: "pod-a", DeviceTier: "GPU"}
	cpu := kvblock.PodEntry{PodIdentifier: "pod-a", DeviceTier: "CPU"}
	keys := []kvblock.BlockHash{20}
	require.NoError(t, idx.Add(ctx, []kvblock.BlockHash{10}, keys, []kvblock.PodEntry{gpu, cpu}))
	require.NoError(t, idx.Evict(ctx, kvblock.EngineKey, []kvblock.BlockHash{10}, []kvblock.PodEntry{gpu}))
	// The engine mapping remains for the CPU entry, but removing GPU again is a no-op.
	require.NoError(t, idx.Evict(ctx, kvblock.EngineKey, []kvblock.BlockHash{10}, []kvblock.PodEntry{gpu}))
	require.NoError(t, idx.Evict(ctx, kvblock.EngineKey, []kvblock.BlockHash{99}, []kvblock.PodEntry{gpu}))
	var removed, unmapped [][]string
	for _, span := range recorder.Ended() {
		if span.Name() != semconv.LLMDKVCacheSpanBlockLifecycle {
			continue
		}
		attrs := spanAttributes(span)
		switch attrs[semconv.LLMDKVCacheLifecyclePhaseKey].AsString() {
		case "evict_removed":
			removed = append(removed, attrs[semconv.LLMDKVCacheLifecycleKeysKey].AsStringSlice())
			if len(removed) == 1 {
				var entry kvblock.PodEntry
				require.NoError(t, json.Unmarshal([]byte(attrs[semconv.LLMDKVCacheLifecycleEntriesKey].AsStringSlice()[0]), &entry))
				require.Equal(t, gpu, entry)
			}
		case "evict_unmapped":
			unmapped = append(unmapped, attrs[semconv.LLMDKVCacheLifecycleKeysKey].AsStringSlice())
		}
	}
	require.Equal(t, [][]string{{"20"}, {}, {}}, removed)
	require.Equal(t, [][]string{{}, {}, {"99"}}, unmapped)
	got, err := idx.Lookup(ctx, keys, nil)
	require.NoError(t, err)
	require.Equal(t, []kvblock.PodEntry{cpu}, got[20])
}

func TestBlockLifecycleDisabledAndUnsampled(t *testing.T) {
	for _, tc := range []struct {
		name, enabled string
		sampler       sdktrace.Sampler
	}{
		{"default_off", "", sdktrace.AlwaysSample()},
		{"explicit_off", "false", sdktrace.AlwaysSample()},
		{"unsampled", "true", sdktrace.NeverSample()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("LLMD_KV_BLOCK_LIFECYCLE_TRACING", tc.enabled)
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(tc.sampler), sdktrace.WithSpanProcessor(recorder))
			previous := otel.GetTracerProvider()
			otel.SetTracerProvider(provider)
			t.Cleanup(func() {
				otel.SetTracerProvider(previous)
				require.NoError(t, provider.Shutdown(context.Background()))
			})
			base, err := kvblock.NewInMemoryIndex(kvblock.DefaultInMemoryIndexConfig())
			require.NoError(t, err)
			idx := kvblock.NewTracedIndex(base)
			keys := []kvblock.BlockHash{1}
			require.NoError(t, idx.Add(context.Background(), keys, keys, []kvblock.PodEntry{{PodIdentifier: "pod-a"}}))
			require.NoError(t, idx.Evict(context.Background(), kvblock.EngineKey, keys, []kvblock.PodEntry{{PodIdentifier: "pod-a"}}))
			for _, span := range recorder.Ended() {
				require.NotEqual(t, semconv.LLMDKVCacheSpanBlockLifecycle, span.Name())
				require.NotEqual(t, semconv.LLMDKVCacheSpanBlockObservation, span.Name())
			}
			got, err := base.Lookup(context.Background(), keys, nil)
			require.NoError(t, err)
			require.Empty(t, got)
		})
	}
}
