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

package kvblock

import (
	"context"
	"encoding/json"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/llm-d/llm-d-router/pkg/common/observability/semconv"
	"github.com/llm-d/llm-d-router/pkg/common/observability/tracing"
)

const lifecycleChunkSize = 64

// TraceBlockKeys records ordered block identities without per-span event truncation.
// The parent operation determines success; a successful Evict can still be a no-op.
func TraceBlockKeys(ctx context.Context, phase string, keyType KeyType, keys []BlockHash,
	entries []PodEntry, extra ...attribute.KeyValue,
) {
	if !tracing.BlockLifecycleEnabled(trace.SpanFromContext(ctx)) {
		return
	}
	traceBlockChunks(ctx, phase, keyTypeLabel(keyType), len(keys), entries,
		func(i int) (BlockHash, *BlockHash) { return keys[i], nil }, extra)
}

func traceBlockMapping(ctx context.Context, engineKeys, requestKeys []BlockHash, entries []PodEntry) {
	if !tracing.BlockLifecycleEnabled(trace.SpanFromContext(ctx)) {
		return
	}
	if len(engineKeys) == 0 || len(requestKeys) == 0 {
		TraceBlockKeys(ctx, "add", RequestKey, requestKeys, entries)
		return
	}
	// Match the backend's proportional mapping, including many:1 and 1:many.
	total := max(len(engineKeys), len(requestKeys))
	traceBlockChunks(ctx, "add", "engine", total, entries, func(i int) (BlockHash, *BlockHash) {
		key := requestKeys[i*len(requestKeys)/total]
		return engineKeys[i*len(engineKeys)/total], &key
	}, nil)
}

func traceBlockChunks(ctx context.Context, phase, keyType string, total int, entries []PodEntry,
	at func(int) (BlockHash, *BlockHash), extra []attribute.KeyValue,
) {
	ctx, observation := tracing.Tracer(TracerScope).Start(ctx, semconv.LLMDKVCacheSpanBlockObservation)
	defer observation.End()
	observation.SetAttributes(
		semconv.LLMDKVCacheLifecyclePhase(phase),
		semconv.LLMDKVCacheLifecycleTotal(total),
	)
	observation.SetAttributes(extra...)
	encodedEntries := make([]string, len(entries))
	for i, entry := range entries {
		data, err := json.Marshal(entry)
		if err != nil {
			observation.SetStatus(codes.Error, err.Error())
			otel.Handle(err)
			return
		}
		encodedEntries[i] = string(data)
	}
	// Emit an empty chunk as well, distinguishing no forwarded keys from missing capture.
	for offset := 0; offset < max(total, 1); offset += lifecycleChunkSize {
		end := min(offset+lifecycleChunkSize, total)
		keys := make([]string, 0, end-offset)
		var related []string
		for i := offset; i < end; i++ {
			key, requestKey := at(i)
			keys = append(keys, key.String())
			if requestKey != nil {
				related = append(related, requestKey.String())
			}
		}
		_, span := tracing.Tracer(TracerScope).Start(ctx, semconv.LLMDKVCacheSpanBlockLifecycle)
		span.SetAttributes(
			semconv.LLMDKVCacheLifecyclePhase(phase),
			semconv.LLMDKVCacheLifecycleKeyType(keyType),
			semconv.LLMDKVCacheLifecycleKeys(keys),
			semconv.LLMDKVCacheLifecycleRelatedKeys(related),
			semconv.LLMDKVCacheLifecycleOffset(offset),
			semconv.LLMDKVCacheLifecycleTotal(total),
			semconv.LLMDKVCacheLifecycleEntries(encodedEntries),
		)
		span.SetAttributes(extra...)
		span.End()
	}
}
