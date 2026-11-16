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

package utilization

import (
	"context"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-router/pkg/common/observability/semconv"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
)

func TestFilterDecisionTrace(t *testing.T) {
	for _, sampled := range []bool{true, false} {
		t.Run(map[bool]string{true: "recording", false: "unsampled"}[sampled], func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			sampler := sdktrace.NeverSample()
			if sampled {
				sampler = sdktrace.AlwaysSample()
			}
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder), sdktrace.WithSampler(sampler))
			old := otel.GetTracerProvider()
			otel.SetTracerProvider(provider)
			t.Cleanup(func() {
				otel.SetTracerProvider(old)
				require.NoError(t, provider.Shutdown(context.Background()))
			})
			cfg := Config{
				QueueDepthThreshold: 5, KVCacheUtilThreshold: 0.8,
				MetricsStalenessThreshold: time.Minute,
			}
			d := NewDetector("test", cfg, logr.Discard())
			now := time.Now()
			healthy := makeSchedulingEndpoint("healthy", 1, 0.2, now)
			healthy.GetMetrics().RunningRequestsSize = 2
			compensated := makeSchedulingEndpoint("compensated", 1, 0.2, now)
			compensated.GetMetrics().RunningRequestsSize = 2
			compensated.Put(attrconcurrency.InFlightLoadDataKey, &attrconcurrency.InFlightLoad{Requests: 7})
			endpoints := []fwksched.Endpoint{
				healthy,
				fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: types.NamespacedName{Name: "missing"}}, nil, nil),
				makeSchedulingEndpoint("stale", 0, 0.1, now.Add(-2*time.Minute)),
				makeSchedulingEndpoint("queue", 5, 0.1, now),
				makeSchedulingEndpoint("kv", 0, 0.8, now),
				makeSchedulingEndpoint("both", 5, 0.8, now),
				compensated,
			}
			ctx, parent := provider.Tracer("test").Start(context.Background(), "request")
			request := &fwksched.InferenceRequest{
				Headers: map[string]string{reqcommon.RequestIDHeaderKey: "util-request"}, TargetModel: "model",
			}
			require.Equal(t, endpoints[:3], d.Filter(ctx, request, endpoints))
			parent.End()
			spans := recorder.Ended()
			if !sampled {
				require.Empty(t, spans)
				return
			}
			require.Len(t, spans, 2)
			span := spans[0]
			require.Equal(t, semconv.LLMDEPPSpanFilterUtilization, span.Name())
			require.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
			attrs := traceAttributes(span.Attributes())
			require.Equal(t, "util-request", attrs[semconv.GenAIRequestIDKey].AsString())
			require.Equal(t, "model", attrs[semconv.GenAIRequestModelKey].AsString())
			require.Equal(t, 5.0, attrs[semconv.LLMDEPPUtilizationQueueLimitKey].AsFloat64())
			require.Equal(t, 0.8, attrs[semconv.LLMDEPPUtilizationKVLimitKey].AsFloat64())
			require.Equal(t, 60000.0, attrs[semconv.LLMDEPPUtilizationStalenessLimitMsKey].AsFloat64())
			require.False(t, attrs[semconv.LLMDEPPUtilizationFailOpenKey].AsBool())
			require.Equal(t, int64(7), attrs[semconv.LLMDEPPFilterCandidateEndpointsKey].AsInt64())
			require.Equal(t, int64(3), attrs[semconv.LLMDEPPFilterFilteredEndpointsKey].AsInt64())
			reasons := []string{"accepted", "missing_metrics", "stale_metrics", "queue_limit", "kv_limit", "queue_and_kv_limit", "queue_limit"}
			events := span.Events()
			require.Len(t, events, len(endpoints))
			for i, event := range events {
				require.Equal(t, "utilization_candidate", event.Name)
				a := traceAttributes(event.Attributes)
				require.Equal(t, endpoints[i].GetMetadata().ID.String(), a[semconv.LLMDEPPDecisionEndpointKey].AsString())
				require.Equal(t, reasons[i], a[semconv.LLMDEPPUtilizationReasonKey].AsString())
				require.Equal(t, i != 1, a[semconv.LLMDEPPUtilizationMetricsPresentKey].AsBool())
				_, age := a[semconv.LLMDEPPUtilizationMetricsAgeMsKey]
				_, effective := a[semconv.LLMDEPPUtilizationEffectiveQueueKey]
				require.Equal(t, i != 1, age)
				require.Equal(t, i != 1 && i != 2, effective)
			}
			a := traceAttributes(events[0].Attributes)
			require.Equal(t, int64(1), a[semconv.LLMDEPPUtilizationWaitingRequestsKey].AsInt64())
			require.Equal(t, int64(2), a[semconv.LLMDEPPUtilizationRunningRequestsKey].AsInt64())
			require.Equal(t, 0.2, a[semconv.LLMDEPPUtilizationKVUsageKey].AsFloat64())
			require.Equal(t, int64(5), traceAttributes(events[6].Attributes)[semconv.LLMDEPPUtilizationEffectiveQueueKey].AsInt64())
			require.GreaterOrEqual(t, traceAttributes(events[2].Attributes)[semconv.LLMDEPPUtilizationMetricsAgeMsKey].AsFloat64(), 120000.0)
		})
	}
}

func TestFilterFallbackTrace(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	old := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(old)
		require.NoError(t, provider.Shutdown(context.Background()))
	})
	cfg := Config{
		QueueDepthThreshold: 5, KVCacheUtilThreshold: 0.8,
		MetricsStalenessThreshold: time.Minute, Headroom: 0.25,
	}
	d := NewDetector("test", cfg, logr.Discard())
	endpoints := []fwksched.Endpoint{makeSchedulingEndpoint("full", 0, 1, time.Now())}
	require.Equal(t, endpoints, d.Filter(context.Background(), nil, endpoints))
	require.Empty(t, d.Filter(context.Background(), nil, nil))
	spans := recorder.Ended()
	require.Len(t, spans, 2)
	a := traceAttributes(spans[0].Attributes())
	require.True(t, a[semconv.LLMDEPPUtilizationFailOpenKey].AsBool())
	require.Equal(t, 6.25, a[semconv.LLMDEPPUtilizationQueueLimitKey].AsFloat64())
	require.Equal(t, 1.0, a[semconv.LLMDEPPUtilizationKVLimitKey].AsFloat64())
	require.Equal(t, int64(1), a[semconv.LLMDEPPFilterFilteredEndpointsKey].AsInt64())
	require.Equal(t, "kv_limit", traceAttributes(spans[0].Events()[0].Attributes)[semconv.LLMDEPPUtilizationReasonKey].AsString())
	require.False(t, traceAttributes(spans[1].Attributes())[semconv.LLMDEPPUtilizationFailOpenKey].AsBool())
	require.Empty(t, spans[1].Events())
}

func traceAttributes(attrs []attribute.KeyValue) map[attribute.Key]attribute.Value {
	values := make(map[attribute.Key]attribute.Value, len(attrs))
	for _, attr := range attrs {
		values[attr.Key] = attr.Value
	}
	return values
}
