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
	"math"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/log"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	tokenproducer "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/tokenizer"
)

func testShadowConfig() *PrefillCostShadowConfig {
	return &PrefillCostShadowConfig{
		LinearSeconds: 0.03873389851653125, ContextSeconds: 0.004029250967597881,
		QuadraticSeconds:  0.001990400841409898,
		MinUncachedTokens: 2048, MaxUncachedTokens: 32768, MaxCachedTokens: 196608,
	}
}

func TestPrefillShadowCandidate(t *testing.T) {
	cfg := DefaultConfig
	cfg.PrefillCostShadow = testShadowConfig()
	p := newTestPlugin(cfg)
	ep := makeEndpoint("a", 0, 0, 15928)
	ep.Put(p.prefixMatchDataKey, attrprefix.NewPrefixCacheMatchInfo(2048, 2560, 16))
	candidate, reason := p.prefillShadowCandidate(ep, 40960, shadowLoad{ttftMs: 1000, present: true})
	require.Empty(t, reason)
	require.Equal(t, 32768, candidate.CachedTokens)
	require.Equal(t, 8192, candidate.UncachedTokens)
	require.InDelta(t, 2468.7, candidate.EstimatedTotalMs, 0.2)

	_, reason = p.prefillShadowCandidate(ep, 32768+32769, shadowLoad{present: true})
	require.Equal(t, "outside_calibration", reason)
	_, reason = p.prefillShadowCandidate(ep, 10, shadowLoad{present: true})
	require.Equal(t, "invalid_prefix", reason)
	missing := makeEndpoint("b", -1, 0, 0)
	_, reason = p.prefillShadowCandidate(missing, 8192, shadowLoad{present: true})
	require.Equal(t, "missing_prefix", reason)
	_, reason = p.prefillShadowCandidate(ep, 40960, shadowLoad{})
	require.Equal(t, "missing_or_invalid_inflight", reason)
	_, reason = p.prefillShadowCandidate(ep, 40960, shadowLoad{present: true, ttftMs: -1})
	require.Equal(t, "missing_or_invalid_inflight", reason)
}

func TestPrefillUncachedExtrapolation(t *testing.T) {
	cfg := DefaultConfig
	cfg.PrefillCostShadow = testShadowConfig()
	p := newTestPlugin(cfg)
	ep := makeEndpoint("a", 0, 0, 0)
	ep.Put(p.prefixMatchDataKey, attrprefix.NewPrefixCacheMatchInfo(2048, 2560, 16))
	load := shadowLoad{present: true}

	for _, u := range []int{0, 2047, 32769, 229376} {
		_, reason := p.prefillShadowCandidate(ep, 32768+u, load)
		require.Equal(t, "outside_calibration", reason)
	}
	cfg.PrefillCostShadow.AllowUncachedExtrapolation = true
	for _, u := range []int{0, 2047, 32769, 229376} {
		candidate, reason := p.prefillShadowCandidate(ep, 32768+u, load)
		require.Empty(t, reason)
		require.True(t, candidate.UncachedExtrapolated)
		require.Equal(t, u, candidate.UncachedTokens)
	}
	candidate, reason := p.prefillShadowCandidate(ep, 32768+8192, load)
	require.Empty(t, reason)
	require.False(t, candidate.UncachedExtrapolated)
	ep.Put(p.prefixMatchDataKey, attrprefix.NewPrefixCacheMatchInfo(12289, 13000, 16))
	_, reason = p.prefillShadowCandidate(ep, 196624+8192, load)
	require.Equal(t, "outside_calibration", reason)
}

func TestPrefillShadowDoesNotChangeFilter(t *testing.T) {
	cfg := DefaultConfig
	cfg.PrefillCostShadow = testShadowConfig()
	cfg.MaxTTFTPenaltyMs = 1000
	p := newTestPlugin(cfg)
	hot := makeEndpoint("hot", 0, 0, 20000)
	cold := makeEndpoint("cold", 0, 0, 0)
	hot.Put(p.prefixMatchDataKey, attrprefix.NewPrefixCacheMatchInfo(2048, 2560, 16))
	cold.Put(p.prefixMatchDataKey, attrprefix.NewPrefixCacheMatchInfo(1536, 2560, 16))
	req := &fwksched.InferenceRequest{
		RequestID: "req", Body: &fwkrequest.InferenceRequestBody{
			TokenizedRequest: fwkrequest.NewTokenizedRequest([][]uint32{make([]uint32, 40960)}),
		},
	}
	var messages []string
	logger := funcr.New(func(prefix, args string) { messages = append(messages, prefix+args) }, funcr.Options{Verbosity: 5})
	ctx := log.IntoContext(context.Background(), logger)
	result := p.Filter(ctx, req, []fwksched.Endpoint{hot, cold})
	require.Equal(t, []fwksched.Endpoint{hot, cold}, result)
	joined := strings.Join(messages, "\n")
	require.Contains(t, joined, "Prefill cost shadow comparison")
	require.Contains(t, joined, `"originalBreak"=true`)
	require.Contains(t, joined, `"shadowBreak"=false`)

	p.config.PrefillCostShadow.MaxUncachedTokens = 10000
	messages = nil
	result = p.Filter(ctx, req, []fwksched.Endpoint{hot, cold})
	require.Equal(t, []fwksched.Endpoint{hot, cold}, result)
	require.Contains(t, strings.Join(messages, "\n"), "outside_calibration")
	p.config.PrefillCostShadow = nil
	messages = nil
	require.Equal(t, []fwksched.Endpoint{hot, cold}, p.Filter(ctx, req, []fwksched.Endpoint{hot, cold}))
	require.NotContains(t, strings.Join(messages, "\n"), "Prefill cost shadow")
}

func TestPrefillModelAppliedAndFallsBack(t *testing.T) {
	cfg := DefaultConfig
	cfg.PrefillCostShadow = testShadowConfig()
	cfg.PrefillCostShadow.ApplyToRouting = true
	cfg.MaxTTFTPenaltyMs = 1000
	p := newTestPlugin(cfg)
	hot := makeEndpoint("hot", 0, 0, 20000)
	cold := makeEndpoint("cold", 0, 0, 0)
	hot.Put(p.prefixMatchDataKey, attrprefix.NewPrefixCacheMatchInfo(2048, 2560, 16))
	cold.Put(p.prefixMatchDataKey, attrprefix.NewPrefixCacheMatchInfo(1536, 2560, 16))
	req := &fwksched.InferenceRequest{RequestID: "req", Body: &fwkrequest.InferenceRequestBody{
		TokenizedRequest: fwkrequest.NewTokenizedRequest([][]uint32{make([]uint32, 40960)}),
	}}
	var messages []string
	logger := funcr.New(func(prefix, args string) { messages = append(messages, prefix+args) }, funcr.Options{Verbosity: 5})
	ctx := log.IntoContext(context.Background(), logger)
	require.Equal(t, []fwksched.Endpoint{hot}, p.Filter(ctx, req, []fwksched.Endpoint{hot, cold}))
	require.Contains(t, strings.Join(messages, "\n"), `"appliedToRouting"=true`)

	p.config.PrefillCostShadow.MaxUncachedTokens = 10000
	messages = nil
	require.Equal(t, []fwksched.Endpoint{hot, cold}, p.Filter(ctx, req, []fwksched.Endpoint{hot, cold}))
	require.Contains(t, strings.Join(messages, "\n"), "outside_calibration")

	p.config.PrefillCostShadow.AllowUncachedExtrapolation = true
	p.config.PrefillCostShadow.MaxUncachedTokens = 32768
	cold.Put(p.prefixMatchDataKey, attrprefix.NewPrefixCacheMatchInfo(256, 2560, 16))
	messages = nil
	require.Equal(t, []fwksched.Endpoint{hot}, p.Filter(ctx, req, []fwksched.Endpoint{hot, cold}))
	require.Contains(t, strings.Join(messages, "\n"), `"appliedToRouting"=true`)

	p.config.PrefillCostShadow.AllowUncachedExtrapolation = false
	p.config.PrefillCostShadow.MaxUncachedTokens = 40000
	p.config.PrefillCostShadow.ContextSeconds = 1
	hot = makeEndpoint("hot", 0, 0, 0)
	hot.Put(p.prefixMatchDataKey, attrprefix.NewPrefixCacheMatchInfo(2048, 2560, 16))
	cold.Put(p.prefixMatchDataKey, attrprefix.NewPrefixCacheMatchInfo(256, 2560, 16))
	messages = nil
	require.Equal(t, []fwksched.Endpoint{hot, cold}, p.Filter(ctx, req, []fwksched.Endpoint{hot, cold}))
	require.Contains(t, strings.Join(messages, "\n"), `"originalBreak"=false`)
	require.Contains(t, strings.Join(messages, "\n"), `"shadowBreak"=true`)
}

func TestPrefillShadowValidation(t *testing.T) {
	cfg := DefaultConfig
	cfg.PrefillCostShadow = testShadowConfig()
	require.NoError(t, cfg.validate())
	cfg.PrefillCostShadow.LinearSeconds = math.NaN()
	require.Error(t, cfg.validate())
	cfg.PrefillCostShadow = testShadowConfig()
	cfg.TTFTSource = TTFTSourceLatencyPredictor
	require.Error(t, cfg.validate())
	cfg.TTFTSource = TTFTSourcePrefillThroughput
	cfg.PrefillCostShadow.MaxUncachedTokens = 0
	require.Error(t, cfg.validate())
}

func TestPrefillShadowRequestRequirements(t *testing.T) {
	cfg := DefaultConfig
	p := newTestPlugin(cfg)
	require.NotContains(t, p.Consumes().Required, tokenproducer.TokenizedPromptDataKey)
	cfg.PrefillCostShadow = testShadowConfig()
	p = newTestPlugin(cfg)
	require.Contains(t, p.Consumes().Required, tokenproducer.TokenizedPromptDataKey)
	var messages []string
	logger := funcr.New(func(prefix, args string) { messages = append(messages, prefix+args) }, funcr.Options{Verbosity: 5})
	ctx := log.IntoContext(context.Background(), logger)
	hot := makeEndpoint("hot", 90, 0, 0)
	cold := makeEndpoint("cold", 10, 0, 0)
	require.Equal(t, []fwksched.Endpoint{hot}, p.Filter(ctx, nil, []fwksched.Endpoint{hot, cold}))
	require.Contains(t, strings.Join(messages, "\n"), "missing_tokenized_prompt")

	messages = nil
	req := &fwksched.InferenceRequest{Body: &fwkrequest.InferenceRequestBody{
		TokenizedRequest: fwkrequest.NewTokenizedRequest([][]uint32{{1}, {2}}),
	}}
	require.Equal(t, []fwksched.Endpoint{hot}, p.Filter(ctx, req, []fwksched.Endpoint{hot, cold}))
	require.Contains(t, strings.Join(messages, "\n"), "unsupported_prompt")
}
