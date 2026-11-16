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

package scheduling

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-router/pkg/common/observability/semconv"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/inflightload"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/filter/prefixcacheaffinity"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/picker/maxscore"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/scorer/tokenload"
	"github.com/llm-d/llm-d-router/test/utils"
)

func TestRoutingDecisionTraceChain(t *testing.T) {
	for _, tc := range []struct {
		name        string
		match       int
		inflight    int64
		limit       float64
		wantBackend string
		wantOutcome string
		scored      int
	}{
		{"sticky", 100, 96500, 18000, "hot", "sticky", 1},
		{"load_override", 100, 96500, 3000, "cold", "load_override", 2},
		{"no_match", 0, 96500, 18000, "cold", "no_match", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var untracedScores map[string]float64
			for _, enabled := range []bool{false, true} {
				recorder := tracetest.NewSpanRecorder()
				var output bytes.Buffer
				exporter, err := stdouttrace.New(stdouttrace.WithWriter(&output))
				require.NoError(t, err)
				sampler := sdktrace.NeverSample()
				if enabled {
					sampler = sdktrace.AlwaysSample()
				}
				provider := sdktrace.NewTracerProvider(
					sdktrace.WithSampler(sampler), sdktrace.WithSpanProcessor(recorder),
					sdktrace.WithSyncer(exporter),
				)
				old := otel.GetTracerProvider()
				otel.SetTracerProvider(provider)
				t.Cleanup(func() {
					otel.SetTracerProvider(old)
					require.NoError(t, provider.Shutdown(context.Background()))
				})
				ctx, root := provider.Tracer("test").Start(context.Background(), "request")
				handle := utils.NewTestHandle(ctx)
				load, err := inflightload.InFlightLoadProducerFactory("inflight-load-producer", nil, handle)
				require.NoError(t, err)
				cfg := `{"maxTTFTPenaltyMs":` + strconv.FormatFloat(tc.limit, 'f', -1, 64) + `}`
				filter, err := prefixcacheaffinity.Factory("affinity", json.NewDecoder(strings.NewReader(cfg)), nil)
				require.NoError(t, err)
				scorer, err := tokenload.TokenLoadScorerFactory("load", nil, nil)
				require.NoError(t, err)
				endpoints := []fwksched.Endpoint{}
				for i, name := range []string{"hot", "cold"} {
					ep := fwksched.NewEndpoint(&fwkdl.EndpointMetadata{
						ID: k8stypes.NamespacedName{Name: name, Namespace: "test"},
					}, nil, nil)
					match, tokens := 0, int64(0)
					if i == 0 {
						match, tokens = tc.match, tc.inflight
					}
					ep.Put(attrprefix.PrefixCacheMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(match, 100, 16))
					ep.Put(attrconcurrency.InFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: tokens, Requests: int64(1 - i)})
					endpoints = append(endpoints, ep)
				}
				request := &fwksched.InferenceRequest{
					RequestID: "internal-id", TargetModel: "test-model",
					Headers: map[string]string{reqcommon.RequestIDHeaderKey: "external-id"},
					Body: &fwkrequest.InferenceRequestBody{
						TokenizedRequest: &fwkrequest.TokenizedRequest{
							Prompts: []fwkrequest.PromptTokens{{TokenIDs: make([]uint32, 1600)}},
						},
					},
				}
				require.NoError(t, load.(fwkrh.DataProducer).Produce(ctx, request, endpoints))
				profile := NewSchedulerProfile().
					WithFilters(filter.(fwksched.Filter)).
					WithScorers(NewWeightedScorer(scorer.(fwksched.Scorer), 1)).
					WithPicker(maxscore.NewMaxScorePicker(1))
				result, err := profile.Run(ctx, request, endpoints)
				require.NoError(t, err)
				require.Len(t, result.TargetEndpoints, 1)
				require.Equal(t, tc.wantBackend, result.TargetEndpoints[0].GetMetadata().ID.Name)
				scores := map[string]float64{}
				for _, endpoint := range result.ScoredCandidates {
					scores[endpoint.GetMetadata().ID.String()] = endpoint.Score
				}
				require.Len(t, scores, tc.scored)
				root.End()
				if !enabled {
					untracedScores = scores
					require.Empty(t, recorder.Ended())
					require.Empty(t, output.String())
					continue
				}
				require.Equal(t, untracedScores, scores, "tracing must preserve every candidate score")
				counts := map[string]int{}
				var filterSpan sdktrace.ReadOnlySpan
				for _, span := range recorder.Ended() {
					require.Equal(t, root.SpanContext().TraceID(), span.SpanContext().TraceID())
					require.Zero(t, span.DroppedEvents())
					require.Zero(t, span.DroppedAttributes())
					if span.Name() == "filter_prefix_cache_affinity" {
						filterSpan = span
					}
					for _, event := range span.Events() {
						require.Zero(t, event.DroppedAttributeCount)
						counts[event.Name]++
						values := map[attribute.Key]attribute.Value{}
						for _, attr := range event.Attributes {
							values[attr.Key] = attr.Value
						}
						switch event.Name {
						case "request_load_projection":
							require.Equal(t, int64(1600), values[semconv.LLMDEPPDecisionInputTokensKey].AsInt64())
							want := int64(1600)
							if values[semconv.LLMDEPPDecisionEndpointKey].AsString() == "test/hot" {
								want -= int64(tc.match * 16)
							}
							require.Equal(t, want, values[semconv.LLMDEPPDecisionUncachedInputTokensKey].AsInt64())
							require.Equal(t, want, values[semconv.LLMDEPPDecisionProjectedRequestTokensKey].AsInt64())
							require.False(t, values[semconv.LLMDEPPDecisionAddEstimatedOutputTokensKey].AsBool())
						case "token_load_candidate":
							require.Contains(t, values, semconv.LLMDEPPDecisionInflightTokensKey)
							require.Contains(t, values, semconv.LLMDEPPDecisionProjectedRequestTokensKey)
							require.Contains(t, values, semconv.LLMDEPPDecisionScoreKey)
							require.Equal(t,
								scores[values[semconv.LLMDEPPDecisionEndpointKey].AsString()],
								values[semconv.LLMDEPPDecisionScoreKey].AsFloat64())
						case "affinity_inflight":
							want := int64(0)
							if values[semconv.LLMDEPPDecisionEndpointKey].AsString() == "test/hot" {
								want = tc.inflight
							}
							require.Equal(t, want, values[semconv.LLMDEPPDecisionInflightTokensKey].AsInt64())
						case "filtered_endpoints":
							require.Equal(t, "affinity", values[semconv.LLMDEPPFilterNameKey].AsString())
							require.Equal(t, prefixcacheaffinity.PluginType, values[semconv.LLMDEPPFilterTypeKey].AsString())
							want := []string{"test/hot"}
							if tc.scored == 2 {
								want = append(want, "test/cold")
							}
							require.Equal(t, want, values[semconv.LLMDEPPDecisionEndpointsKey].AsStringSlice())
						case "selected_endpoint":
							require.Equal(t, "test/"+tc.wantBackend, values[semconv.LLMDEPPDecisionEndpointKey].AsString())
						}
					}
				}
				require.NotNil(t, filterSpan)
				attrs := pickerSpanAttributes(filterSpan)
				require.Equal(t, tc.wantOutcome, attrs[semconv.LLMDEPPFilterDecisionKey].AsString())
				require.Equal(t, "external-id", attrs[semconv.GenAIRequestIDKey].AsString())
				require.Equal(t, 2, counts["request_load_projection"])
				require.Equal(t, 2, counts["affinity_candidate"])
				loadEvents := 2
				if tc.match == 0 {
					loadEvents = 0
				}
				require.Equal(t, loadEvents, counts["affinity_inflight"])
				require.Equal(t, loadEvents, counts["affinity_load"])
				require.Equal(t, 1, counts["filtered_endpoints"])
				require.Equal(t, tc.scored, counts["token_load_candidate"])
				require.Equal(t, 1, counts["selected_endpoint"])
				decoder := json.NewDecoder(&output)
				selected := 0
				for {
					var exported struct {
						Events []struct {
							Name       string
							Attributes []struct {
								Key   string
								Value struct {
									Value json.RawMessage
								}
							}
						}
					}
					err := decoder.Decode(&exported)
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					for _, event := range exported.Events {
						if event.Name != "selected_endpoint" {
							continue
						}
						for _, attr := range event.Attributes {
							if attr.Key == string(semconv.LLMDEPPDecisionEndpointKey) {
								var endpoint string
								require.NoError(t, json.Unmarshal(attr.Value.Value, &endpoint))
								require.Equal(t, "test/"+tc.wantBackend, endpoint)
								selected++
							}
						}
					}
				}
				require.Equal(t, 1, selected, "selected backend must survive JSON export")
			}
		})
	}
}
