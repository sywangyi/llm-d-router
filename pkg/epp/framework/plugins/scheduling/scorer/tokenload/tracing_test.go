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

package tokenload

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
)

func TestTokenLoadDecisionTrace(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	scorer := &TokenLoadScorer{
		typedName:                    fwkplugin.TypedName{Type: TokenLoadScorerType, Name: TokenLoadScorerType},
		queueThresholdTokens:         1000,
		inFlightLoadDataKey:          attrconcurrency.InFlightLoadDataKey,
		uncachedRequestTokensDataKey: attrconcurrency.UncachedRequestTokensDataKey,
	}
	endpoint := fwksched.NewEndpoint(&fwkdl.EndpointMetadata{
		ID: types.NamespacedName{Name: "hot"},
	}, nil, nil)
	endpoint.Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: 900, Requests: 2})
	endpoint.Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 200})
	ctx, span := provider.Tracer("test").Start(context.Background(), "scorer.token-load")
	scores := scorer.Score(ctx, nil, []fwksched.Endpoint{endpoint})
	span.End()
	require.Equal(t, 0.0, scores[endpoint])
	require.Len(t, recorder.Ended(), 1)
	events := recorder.Ended()[0].Events()
	require.Len(t, events, 1)
	require.Equal(t, "token_load_candidate", events[0].Name)
	values := make(map[string]attribute.Value)
	for _, attr := range events[0].Attributes {
		values[string(attr.Key)] = attr.Value
	}
	require.Equal(t, int64(900), values["llm_d.epp.decision.inflight_tokens"].AsInt64())
	require.Equal(t, int64(2), values["llm_d.epp.decision.inflight_requests"].AsInt64())
	require.Equal(t, int64(200), values["llm_d.epp.decision.projected_request_tokens"].AsInt64())
	require.Equal(t, int64(1100), values["llm_d.epp.decision.total_tokens"].AsInt64())
	require.Equal(t, 1000.0, values["llm_d.epp.decision.queue_threshold_tokens"].AsFloat64())
	require.True(t, values["llm_d.epp.decision.inflight_present"].AsBool())
	require.True(t, values["llm_d.epp.decision.request_tokens_present"].AsBool())
	require.Equal(t, 0.0, values["llm_d.epp.decision.score"].AsFloat64())
}

func TestTokenLoadTraceDisabledPreservesScores(t *testing.T) {
	scorer, err := TokenLoadScorerFactory("test", nil, nil)
	require.NoError(t, err)
	endpoint := fwksched.NewEndpoint(&fwkdl.EndpointMetadata{
		ID: types.NamespacedName{Name: "missing"},
	}, nil, nil)
	require.Equal(t, 1.0, scorer.(*TokenLoadScorer).Score(context.Background(), nil, []fwksched.Endpoint{endpoint})[endpoint])
}
