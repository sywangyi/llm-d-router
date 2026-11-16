/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package prefixcacheaffinity

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/llm-d/llm-d-router/pkg/common/observability/semconv"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func TestAffinityDecisionTrace(t *testing.T) {
	for _, tc := range []struct {
		name    string
		limit   float64
		outcome string
		count   int
	}{
		{"sticky", 18000, outcomeSticky, 1},
		{"override", 3000, outcomeLoadOverride, 2},
		{"at_penalty_boundary", 96500.0 / 15928 * 1000, outcomeSticky, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			old := otel.GetTracerProvider()
			otel.SetTracerProvider(provider)
			t.Cleanup(func() {
				otel.SetTracerProvider(old)
				require.NoError(t, provider.Shutdown(context.Background()))
			})
			config := DefaultConfig
			config.MaxTTFTPenaltyMs = tc.limit
			p := newTestPlugin(config)
			endpoints := []fwksched.Endpoint{
				makeEndpoint("hot", 100, -1, 96500),
				makeEndpoint("cold", 0, -1, 0),
			}

			request := &fwksched.InferenceRequest{
				Headers: map[string]string{reqcommon.RequestIDHeaderKey: "trace-request"},
			}
			result := p.Filter(context.Background(), request, endpoints)
			require.Len(t, result, tc.count)
			spans := recorder.Ended()
			require.Len(t, spans, 1)
			attrs := make(map[attribute.Key]attribute.Value)
			for _, attr := range spans[0].Attributes() {
				attrs[attr.Key] = attr.Value
			}
			require.Equal(t, tc.outcome, attrs[semconv.LLMDEPPFilterDecisionKey].AsString())
			require.Equal(t, "trace-request", attrs[semconv.GenAIRequestIDKey].AsString())
			require.InDelta(t, 96500.0/15928*1000, attrs[semconv.LLMDEPPFilterTTFTPenaltyMsKey].AsFloat64(), 0.001)
			require.Equal(t, tc.limit, attrs[semconv.LLMDEPPFilterMaxTTFTPenaltyMsKey].AsFloat64())
			require.Equal(t, 15928.0, attrs[semconv.LLMDEPPFilterPeakPrefillThroughputKey].AsFloat64())
			require.Equal(t, "prefillThroughput", attrs[semconv.LLMDEPPFilterTTFTSourceKey].AsString())
			events := spans[0].Events()
			require.Len(t, events, 6)
			for i, event := range events {
				values := make(map[string]attribute.Value)
				for _, attr := range event.Attributes {
					values[string(attr.Key)] = attr.Value
				}
				if i < 2 {
					require.Equal(t, "affinity_candidate", event.Name)
					require.Equal(t, int64(100), values["llm_d.epp.decision.total_blocks"].AsInt64())
					require.Equal(t, int64(16), values["llm_d.epp.decision.block_size_tokens"].AsInt64())
					require.Equal(t, i == 0, values["llm_d.epp.decision.sticky"].AsBool())
				} else if event.Name == "affinity_load" {
					require.Equal(t, "affinity_load", event.Name)
					require.True(t, values["llm_d.epp.decision.signal_present"].AsBool())
				} else {
					require.Equal(t, "affinity_inflight", event.Name)
					require.True(t, values["llm_d.epp.decision.inflight_present"].AsBool())
				}
			}
		})
	}
}

func TestAffinityEarlyDecisionTrace(t *testing.T) {
	for _, tc := range []struct {
		name        string
		exploration float64
		threshold   float64
		single      bool
		missingLoad bool
		outcome     string
	}{
		{"exploration", 1, 0.8, false, false, outcomeExploration},
		{"disabled_gate", 0, 0, false, false, outcomeNotApplicable},
		{"single_endpoint", 0, 0.8, true, false, outcomeNotApplicable},
		{"missing_load", 0, 0.8, false, true, outcomeMissingSignal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			old := otel.GetTracerProvider()
			otel.SetTracerProvider(provider)
			t.Cleanup(func() {
				otel.SetTracerProvider(old)
				require.NoError(t, provider.Shutdown(context.Background()))
			})
			config := DefaultConfig
			config.ExplorationProbability = tc.exploration
			config.AffinityThreshold = tc.threshold
			config.MaxTTFTPenaltyMs = 18000
			load := int64(96500)
			if tc.missingLoad {
				load = -1
			}
			endpoints := []fwksched.Endpoint{
				makeEndpoint("hot", 100, -1, load),
				makeEndpoint("cold", 0, -1, 0),
			}
			if tc.single {
				endpoints = endpoints[:1]
			}
			result := newTestPlugin(config).Filter(context.Background(), &fwksched.InferenceRequest{}, endpoints)
			require.Equal(t, endpoints, result)
			require.Len(t, recorder.Ended(), 1)
			span := recorder.Ended()[0]
			attrs := map[attribute.Key]attribute.Value{}
			for _, attr := range span.Attributes() {
				attrs[attr.Key] = attr.Value
			}
			require.Equal(t, tc.outcome, attrs[semconv.LLMDEPPFilterDecisionKey].AsString())
			candidates, missing := 0, false
			for _, event := range span.Events() {
				if event.Name == "affinity_candidate" {
					candidates++
				}
				if event.Name == "affinity_load" {
					for _, attr := range event.Attributes {
						if attr.Key == semconv.LLMDEPPDecisionSignalPresentKey && !attr.Value.AsBool() {
							missing = true
						}
					}
				}
			}
			require.Equal(t, len(endpoints), candidates)
			require.Equal(t, tc.missingLoad, missing)
		})
	}
}
