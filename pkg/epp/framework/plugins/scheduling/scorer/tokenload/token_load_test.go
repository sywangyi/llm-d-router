/*
Copyright 2025 The Kubernetes Authors.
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
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	tokenproducer "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/tokenizer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/prefillcost"
)

func TestTokenLoadScorer(t *testing.T) {
	threshold := 1000.0

	scorer := &TokenLoadScorer{
		typedName:                    fwkplugin.TypedName{Type: TokenLoadScorerType, Name: TokenLoadScorerType},
		queueThresholdTokens:         threshold,
		inFlightLoadDataKey:          attrconcurrency.InFlightLoadDataKey.WithNonEmptyProducerName(""),
		uncachedRequestTokensDataKey: attrconcurrency.UncachedRequestTokensDataKey.WithNonEmptyProducerName(""),
	}

	t.Run("in-flight load only", func(t *testing.T) {
		pod1NN := types.NamespacedName{Namespace: "default", Name: "pod1"}
		pod2NN := types.NamespacedName{Namespace: "default", Name: "pod2"}
		pod3NN := types.NamespacedName{Namespace: "default", Name: "pod3"}

		endpoints := []fwksched.Endpoint{
			fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: pod1NN}, &fwkdl.Metrics{}, nil),
			fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: pod2NN}, &fwkdl.Metrics{}, nil),
			fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: pod3NN}, &fwkdl.Metrics{}, nil),
		}

		// pod1: 0 in-flight, no current-request impact. Score = 1 - 0/1000 = 1.0
		// pod2: 500 in-flight, no current-request impact. Score = 1 - 500/1000 = 0.5
		endpoints[1].Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: 500})
		// pod3: 1000 in-flight, no current-request impact. Score = 1 - 1000/1000 = 0.0
		endpoints[2].Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: 1000})

		scores := scorer.Score(context.Background(), &fwksched.InferenceRequest{}, endpoints)

		assert.InDelta(t, 1.0, scores[endpoints[0]], 0.0001, "Pod1 (0 tokens) should have score 1.0")
		assert.InDelta(t, 0.5, scores[endpoints[1]], 0.0001, "Pod2 (500 tokens) should have score 0.5")
		assert.InDelta(t, 0.0, scores[endpoints[2]], 0.0001, "Pod3 (1000 tokens) should have score 0.0")
	})

	t.Run("in-flight load plus current request impact", func(t *testing.T) {
		pod1NN := types.NamespacedName{Namespace: "default", Name: "pod1"}
		pod2NN := types.NamespacedName{Namespace: "default", Name: "pod2"}
		pod3NN := types.NamespacedName{Namespace: "default", Name: "pod3"}

		endpoints := []fwksched.Endpoint{
			fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: pod1NN}, &fwkdl.Metrics{}, nil),
			fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: pod2NN}, &fwkdl.Metrics{}, nil),
			fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: pod3NN}, &fwkdl.Metrics{}, nil),
		}

		// pod1: 0 in-flight + 250 current = 250. Score = 1 - 250/1000 = 0.75
		endpoints[0].Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: 0})
		endpoints[0].Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 250})

		// pod2: 250 in-flight + 250 current = 500. Score = 1 - 500/1000 = 0.5
		endpoints[1].Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: 250})
		endpoints[1].Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 250})

		// pod3: 750 in-flight + 250 current = 1000. Score = 1 - 1000/1000 = 0.0
		endpoints[2].Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: 750})
		endpoints[2].Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 250})

		scores := scorer.Score(context.Background(), &fwksched.InferenceRequest{}, endpoints)

		assert.InDelta(t, 0.75, scores[endpoints[0]], 0.0001, "Pod1 (0 + 250 tokens) should have score 0.75")
		assert.InDelta(t, 0.5, scores[endpoints[1]], 0.0001, "Pod2 (250 + 250 tokens) should have score 0.5")
		assert.InDelta(t, 0.0, scores[endpoints[2]], 0.0001, "Pod3 (750 + 250 tokens) should have score 0.0")
	})

	t.Run("missing data key degrades gracefully", func(t *testing.T) {
		podNN := types.NamespacedName{Namespace: "default", Name: "pod-no-data"}
		endpoints := []fwksched.Endpoint{
			fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: podNN}, &fwkdl.Metrics{}, nil),
		}

		// No key set; should score as if 0 token load
		scores := scorer.Score(context.Background(), &fwksched.InferenceRequest{}, endpoints)
		assert.Equal(t, 1.0, scores[endpoints[0]], "Endpoint with missing key should have score 1.0 (0 load)")
	})

	t.Run("typed nil attribute handles gracefully", func(t *testing.T) {
		podNN := types.NamespacedName{Namespace: "default", Name: "pod-typed-nil"}
		endpoints := []fwksched.Endpoint{
			fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: podNN}, &fwkdl.Metrics{}, nil),
		}

		var nilLoad *attrconcurrency.InFlightLoad
		endpoints[0].Put(scorer.inFlightLoadDataKey, nilLoad)
		var nilUncached *attrconcurrency.UncachedRequestTokens
		endpoints[0].Put(scorer.uncachedRequestTokensDataKey, nilUncached)

		// Typed nil; should score as if 0 token load (no panic)
		scores := scorer.Score(context.Background(), &fwksched.InferenceRequest{}, endpoints)
		assert.Equal(t, 1.0, scores[endpoints[0]], "Endpoint with typed nil attribute should have score 1.0 (0 load)")
	})
}

func TestTokenLoadScorerPrefillCostSoftPreference(t *testing.T) {
	scorer := newPrefillCostScorer(t)
	cached := testEndpoint("cached")
	cold := testEndpoint("cold")
	cached.Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{})
	cached.Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 1124})
	cached.Put(scorer.prefixMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(1, 2, 1024))
	cold.Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{})
	cold.Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 2148})
	cold.Put(scorer.prefixMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(0, 2, 1024))
	request := testTokenizedRequest(2048)

	scores := scorer.Score(context.Background(), request, []fwksched.Endpoint{cached, cold})

	assert.Greater(t, scores[cached], scores[cold], "cache hit should improve the score when endpoint loads are comparable")
	assert.InDelta(t, 0.8, scores[cached], 0.0001, "cached prefill cost and output estimate should replace only input-token estimate")
	assert.InDelta(t, 0.7, scores[cold], 0.0001)
}

func TestTokenLoadScorerPrefillCostRemainsSoft(t *testing.T) {
	scorer := newPrefillCostScorer(t)
	cachedBusy := testEndpoint("cached-busy")
	coldIdle := testEndpoint("cold-idle")
	cachedBusy.Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: 800})
	cachedBusy.Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 1124})
	cachedBusy.Put(scorer.prefixMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(1, 2, 1024))
	coldIdle.Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{})
	coldIdle.Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 2148})
	coldIdle.Put(scorer.prefixMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(0, 2, 1024))

	scores := scorer.Score(context.Background(), testTokenizedRequest(2048), []fwksched.Endpoint{cachedBusy, coldIdle})

	assert.Greater(t, scores[coldIdle], scores[cachedBusy], "the cache hit must not override sufficiently higher in-flight load")
}

func TestTokenLoadScorerPrefillCostFallbackAndDependencies(t *testing.T) {
	scorer := newPrefillCostScorer(t)
	endpoint := testEndpoint("outside-calibration")
	endpoint.Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: 100})
	endpoint.Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 1124})
	endpoint.Put(scorer.prefixMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(1, 2, 1024))
	request := testTokenizedRequest(2048)

	// C=1024 is beyond this test model's C<=512 calibration; the old estimate
	// must be used for this candidate rather than returning a success-shaped zero.
	scorer.prefillCostModel.MaxCachedTokens = 512
	fallbackScore := scorer.Score(context.Background(), request, []fwksched.Endpoint{endpoint})[endpoint]
	legacy := &TokenLoadScorer{
		queueThresholdTokens:         scorer.queueThresholdTokens,
		inFlightLoadDataKey:          scorer.inFlightLoadDataKey,
		uncachedRequestTokensDataKey: scorer.uncachedRequestTokensDataKey,
	}
	assert.Equal(t, legacy.Score(context.Background(), request, []fwksched.Endpoint{endpoint})[endpoint], fallbackScore)

	dependencies := scorer.Consumes().Required
	assert.Contains(t, dependencies, scorer.prefixMatchInfoDataKey)
	assert.Contains(t, dependencies, tokenproducer.TokenizedPromptDataKey)
}

func TestTokenLoadScorerPrefillCostConfigJSON(t *testing.T) {
	params := `{
		"queueThresholdTokens": 1000,
		"prefillCostModel": {
			"linearSeconds": 1,
			"contextSeconds": 0,
			"quadraticSeconds": 0,
			"minUncachedTokens": 1024,
			"maxUncachedTokens": 4096,
			"maxCachedTokens": 512,
			"peakPrefillThroughput": 100
		}
	}`
	plugin, err := TokenLoadScorerFactory("test", json.NewDecoder(strings.NewReader(params)), nil)
	require.NoError(t, err)
	assert.NotNil(t, plugin.(*TokenLoadScorer).prefillCostModel)

	_, err = TokenLoadScorerFactory("test", json.NewDecoder(strings.NewReader(`{
		"prefillCostModel": {
			"linearSeconds": 1,
			"minUncachedTokens": 1,
			"maxUncachedTokens": 1,
			"maxCachedTokens": 1,
			"peakPrefillThroughput": 0
		}
	}`)), nil)
	require.ErrorContains(t, err, "peakPrefillThroughput")
}

func TestPrefillCostDecisionLogs(t *testing.T) {
	for _, test := range []struct {
		name     string
		load     int64
		fallback bool
		changed  bool
	}{
		{name: "ranking reversal on same snapshot", load: 200, changed: true},
		{name: "modeled tie", load: 100, changed: true},
		{name: "fallback retains U C and old score", load: 200, fallback: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			scorer := newPrefillCostScorer(t)
			scorer.queueThresholdTokens = 10000
			if test.fallback {
				scorer.prefillCostModel.MaxCachedTokens = 512
				scorer.prefillCostModel.MaxUncachedTokens = 1024
			}
			cached, cold := testEndpoint("cached"), testEndpoint("cold")
			cached.Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: test.load, Requests: 2})
			cached.Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 1124})
			cached.Put(scorer.prefixMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(1, 2, 1024))
			cold.Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{})
			cold.Put(scorer.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 2148})
			cold.Put(scorer.prefixMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(0, 2, 1024))
			var lines []string
			logger := funcr.NewJSON(func(line string) { lines = append(lines, line) }, funcr.Options{Verbosity: 2})
			ctx := log.IntoContext(context.Background(), logger)
			request := testTokenizedRequest(2048)
			request.RequestID = "decision-test"
			scores := scorer.Score(ctx, request, []fwksched.Endpoint{cached, cold})
			require.Len(t, lines, 1, "comparison must work without recording spans")
			var record struct {
				RequestID  string            `json:"requestID"`
				Candidates []prefillModelLog `json:"candidates"`
				OldBest    []string          `json:"oldBestCandidates"`
				NewBest    []string          `json:"newBestCandidates"`
				Changed    bool              `json:"bestCandidateSetChanged"`
			}
			require.NoError(t, json.Unmarshal([]byte(lines[0]), &record))
			require.Equal(t, "decision-test", record.RequestID)
			require.Len(t, record.Candidates, 2)
			require.Equal(t, test.changed, record.Changed)
			require.Equal(t, []string{"default/cached"}, record.OldBest)
			candidate := record.Candidates[0]
			assert.Equal(t, test.load, candidate.InflightTokens)
			assert.Equal(t, int64(2), candidate.InflightRequests)
			assert.True(t, candidate.InflightPresent)
			assert.True(t, candidate.RequestTokensPresent)
			assert.True(t, candidate.PrefixPresent)
			assert.Equal(t, 1024, candidate.UncachedTokens)
			assert.Equal(t, 1024, candidate.CachedTokens)
			assert.Equal(t, int64(1124), candidate.OldRequestTokens)
			assert.Equal(t, test.load+1124, candidate.OldTotalTokens)
			assert.Equal(t, scores[cached], candidate.NewScore)
			if test.fallback {
				assert.Equal(t, "outside_calibration", candidate.Reason)
				assert.Equal(t, candidate.OldScore, candidate.NewScore)
				assert.Equal(t, candidate.OldTotalTokens, candidate.NewTotalTokens)
			} else {
				assert.Equal(t, int64(200), candidate.NewRequestTokens)
				assert.Equal(t, test.load+200, candidate.NewTotalTokens)
				if test.load == 100 {
					assert.Equal(t, []string{"default/cached", "default/cold"}, record.NewBest)
				} else {
					assert.Equal(t, []string{"default/cold"}, record.NewBest)
				}
			}
		})
	}
}

func TestBestCandidatesPreservesClippedTiesAndEmpty(t *testing.T) {
	assert.Empty(t, bestCandidates(nil, false))
	scorer := newPrefillCostScorer(t)
	candidates := []prefillModelLog{
		{Endpoint: "b", OldScore: scorer.scoreTokens(2000)},
		{Endpoint: "a", OldScore: scorer.scoreTokens(1000)},
	}
	assert.Equal(t, []string{"a", "b"}, bestCandidates(candidates, false))
}

func TestKVCapacityShadow(t *testing.T) {
	for _, test := range []struct {
		name           string
		usage          float64
		cached         int
		age            time.Duration
		blocks         int
		prefix         bool
		classification string
		reason         string
	}{
		{name: "fits", usage: .2, cached: 1024, blocks: 1001, prefix: true, classification: "estimate_below_threshold"},
		{name: "uncached cost alone exceeds threshold", usage: .8, cached: 1024, blocks: 1001, prefix: true, classification: "estimate_at_or_above_threshold"},
		{name: "long cached prefix excluded", usage: .7, cached: 200000, blocks: 1001, prefix: true, classification: "estimate_below_threshold"},
		{name: "stale", usage: .2, blocks: 1001, prefix: true, age: time.Second, classification: "unknown", reason: "stale_or_future_metrics"},
		{name: "no capacity", usage: .2, prefix: true, classification: "unknown", reason: "missing_or_invalid_capacity"},
		{name: "no prefix", usage: .2, blocks: 1001, classification: "unknown", reason: "missing_or_invalid_prefix"},
		{name: "nonfinite usage", usage: math.NaN(), blocks: 1001, prefix: true, classification: "unknown", reason: "invalid_usage"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newPrefillCostScorer(t)
			s.kvCapacityShadow = &KVCapacityShadowConfig{
				UsageThreshold: .8, MetricsMaxAgeMs: 200, ReservedBlocks: 1, SafetyTokens: 16,
			}
			m := &fwkdl.Metrics{UpdateTime: time.Now().Add(-test.age), CacheBlockSize: 16,
				CacheNumBlocks: test.blocks, KVCacheUsagePercent: test.usage}
			ep := fwksched.NewEndpoint(&fwkdl.EndpointMetadata{}, m, nil)
			candidate := prefillModelLog{PrefixPresent: test.prefix, UncachedTokens: 1024, CachedTokens: test.cached}
			result := s.observeKVCapacity(ep, candidate)
			assert.Equal(t, test.classification, result.Classification)
			assert.Equal(t, test.reason, result.Reason)
			_, err := json.Marshal(result)
			require.NoError(t, err)
			if test.reason == "" {
				assert.Equal(t, 1000, result.UsableBlocks)
				assert.Equal(t, float64(65), result.RequestAdditionalBlocks)
				assert.InDelta(t, test.usage+.065, result.ProjectedUsageEstimate, 1e-12)
			}
		})
	}
}

func TestKVCapacityShadowDoesNotChangeScores(t *testing.T) {
	s := newPrefillCostScorer(t)
	ep := testEndpoint("shadow-only")
	ep.Put(s.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: 100})
	ep.Put(s.uncachedRequestTokensDataKey, &attrconcurrency.UncachedRequestTokens{Tokens: 2048})
	ep.Put(s.prefixMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(0, 2, 1024))
	req := testTokenizedRequest(2048)
	before := s.Score(context.Background(), req, []fwksched.Endpoint{ep})
	s.kvCapacityShadow = &KVCapacityShadowConfig{UsageThreshold: .8, MetricsMaxAgeMs: 200}
	assert.Equal(t, before, s.Score(context.Background(), req, []fwksched.Endpoint{ep}))
	s.kvCapacityShadow.IncludePendingKV = true
	assert.Equal(t, before, s.Score(context.Background(), req, []fwksched.Endpoint{ep}))
	ep.Put(s.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{
		Tokens: 100, PendingKVTracked: true, PendingKVRequests: 2, PendingKVUncachedTokens: 100000,
	})
	assert.Equal(t, before, s.Score(context.Background(), req, []fwksched.Endpoint{ep}))
	require.Error(t, (&KVCapacityShadowConfig{}).validate())
	require.NoError(t, s.kvCapacityShadow.validate())
}

func TestKVCapacityIncludesOnlyUncachedDemand(t *testing.T) {
	s := newPrefillCostScorer(t)
	s.kvCapacityShadow = &KVCapacityShadowConfig{
		UsageThreshold: .8, MetricsMaxAgeMs: 200, ReservedBlocks: 1, IncludePendingKV: true,
	}
	m := &fwkdl.Metrics{UpdateTime: time.Now(), CacheBlockSize: 16,
		CacheNumBlocks: 1001, KVCacheUsagePercent: .5}
	ep := fwksched.NewEndpoint(&fwkdl.EndpointMetadata{}, m, nil)
	candidate := prefillModelLog{PrefixPresent: true, UncachedTokens: 1024, CachedTokens: 1024}
	result := s.observeKVCapacity(ep, candidate)
	require.Equal(t, "unknown", result.Classification)
	require.Equal(t, "pending_kv_not_tracked", result.Reason)
	load := &attrconcurrency.InFlightLoad{PendingKVTracked: true,
		PendingKVRequests: 2, PendingKVUncachedTokens: 4000}
	ep.Put(s.inFlightLoadDataKey, load)
	result = s.observeKVCapacity(ep, candidate)
	assert.InDelta(t, .564, result.CandidateOnlyProjectedUsage, 1e-12)
	assert.Equal(t, float64(250), result.PendingAdditionalBlocks)
	assert.InDelta(t, .814, result.ProjectedUsageEstimate, 1e-12)
	assert.Equal(t, "estimate_at_or_above_threshold", result.Classification)
	candidate.CachedTokens = 200000
	assert.Equal(t, result.ProjectedUsageEstimate, s.observeKVCapacity(ep, candidate).ProjectedUsageEstimate)
	load.PendingKVUnknownRequests = 1
	ep.Put(s.inFlightLoadDataKey, load)
	result = s.observeKVCapacity(ep, candidate)
	assert.Equal(t, "unknown", result.Classification)
	assert.Equal(t, "unknown_pending_kv_requests", result.Reason)
	load.PendingKVUnknownRequests = 0
	load.PendingKVRequests, load.PendingKVUncachedTokens = 0, 0
	ep.Put(s.inFlightLoadDataKey, load)
	result = s.observeKVCapacity(ep, candidate)
	assert.Equal(t, "estimate_below_threshold", result.Classification)
	assert.Equal(t, result.CandidateOnlyProjectedUsage, result.ProjectedUsageEstimate)
	load.PendingKVRequests = 3
	ep.Put(s.inFlightLoadDataKey, load)
	result = s.observeKVCapacity(ep, candidate)
	assert.Zero(t, result.PendingAdditionalBlocks, "fully cached pending inputs add no U")
	assert.Equal(t, result.CandidateOnlyProjectedUsage, result.ProjectedUsageEstimate)
}

func TestProjectedKVFilter(t *testing.T) {
	s := newPrefillCostScorer(t)
	s.kvCapacityShadow = &KVCapacityShadowConfig{
		UsageThreshold: .8, MetricsMaxAgeMs: 200, ReservedBlocks: 1,
		IncludePendingKV: true, ApplyToRouting: true,
	}
	makeEndpoint := func(name string, usage float64, pending int64, tracked bool, age time.Duration) fwksched.Endpoint {
		ep := fwksched.NewEndpoint(&fwkdl.EndpointMetadata{ID: types.NamespacedName{Name: name}},
			&fwkdl.Metrics{UpdateTime: time.Now().Add(-age), CacheBlockSize: 16,
				CacheNumBlocks: 1001, KVCacheUsagePercent: usage}, nil)
		ep.Put(s.prefixMatchInfoDataKey, attrprefix.NewPrefixCacheMatchInfo(100, 200, 16))
		ep.Put(s.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{
			PendingKVTracked: tracked, PendingKVRequests: 1, PendingKVUncachedTokens: pending,
		})
		return ep
	}
	req := testTokenizedRequest(3200)               // U = 1600 = 100 blocks.
	gpu4 := makeEndpoint("gpu4", .5, 3200, true, 0) // .5 + .2 + .1 = .8
	gpu3 := makeEndpoint("gpu3", 0, 0, true, 0)
	assert.Equal(t, []fwksched.Endpoint{gpu3}, s.Filter(context.Background(), req, []fwksched.Endpoint{gpu4, gpu3}))
	assert.Equal(t, []fwksched.Endpoint{gpu4}, s.Filter(context.Background(), req, []fwksched.Endpoint{gpu4}), "all-excluded fail-open")
	stale := makeEndpoint("stale", .9, 0, true, time.Second)
	unknown := makeEndpoint("unknown", .9, 0, false, 0)
	assert.Equal(t, []fwksched.Endpoint{stale, unknown}, s.Filter(context.Background(), req, []fwksched.Endpoint{gpu4, stale, unknown}))
	assert.Equal(t, []fwksched.Endpoint{gpu4, gpu3}, s.Filter(context.Background(), nil, []fwksched.Endpoint{gpu4, gpu3}))
	s.kvCapacityShadow.ApplyToRouting = false
	assert.Equal(t, []fwksched.Endpoint{gpu4, gpu3}, s.Filter(context.Background(), req, []fwksched.Endpoint{gpu4, gpu3}))
	s.kvCapacityShadow.ApplyToRouting, s.kvCapacityShadow.IncludePendingKV = true, false
	require.Error(t, s.kvCapacityShadow.validate())
}

func newPrefillCostScorer(t *testing.T) *TokenLoadScorer {
	t.Helper()
	scorer := &TokenLoadScorer{
		queueThresholdTokens:         1000,
		inFlightLoadDataKey:          attrconcurrency.InFlightLoadDataKey,
		uncachedRequestTokensDataKey: attrconcurrency.UncachedRequestTokensDataKey,
		prefixMatchInfoDataKey:       attrprefix.PrefixCacheMatchInfoDataKey,
		prefillCostModel: &PrefillCostModelConfig{
			Model: prefillcost.Model{
				LinearSeconds: 1, MinUncachedTokens: 1024,
				MaxUncachedTokens: 4096, MaxCachedTokens: 2048,
			},
			PeakPrefillThroughput: 100,
		},
	}
	return scorer
}

func testEndpoint(name string) fwksched.Endpoint {
	return fwksched.NewEndpoint(&fwkdl.EndpointMetadata{
		ID: types.NamespacedName{Namespace: "default", Name: name},
	}, &fwkdl.Metrics{}, nil)
}

func testTokenizedRequest(inputTokens int) *fwksched.InferenceRequest {
	return &fwksched.InferenceRequest{Body: &fwkrequest.InferenceRequestBody{
		TokenizedRequest: &fwkrequest.TokenizedRequest{
			Prompts: []fwkrequest.PromptTokens{{TokenIDs: make([]uint32, inputTokens)}},
		},
	}}
}

func BenchmarkTokenLoadScorer_Score(b *testing.B) {
	numPods := 8
	endpoints := make([]fwksched.Endpoint, numPods)
	scorer := &TokenLoadScorer{
		typedName:                    fwkplugin.TypedName{Type: TokenLoadScorerType, Name: TokenLoadScorerType},
		queueThresholdTokens:         1000.0,
		inFlightLoadDataKey:          attrconcurrency.InFlightLoadDataKey.WithNonEmptyProducerName(""),
		uncachedRequestTokensDataKey: attrconcurrency.UncachedRequestTokensDataKey.WithNonEmptyProducerName(""),
	}

	for i := 0; i < numPods; i++ {
		ep := fwksched.NewEndpoint(&fwkdl.EndpointMetadata{
			ID: types.NamespacedName{Namespace: "default", Name: fmt.Sprintf("pod%d", i)},
		}, &fwkdl.Metrics{}, nil)
		ep.Put(scorer.inFlightLoadDataKey, &attrconcurrency.InFlightLoad{Tokens: int64(i * 100)})
		endpoints[i] = ep
	}

	req := &fwksched.InferenceRequest{}
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = scorer.Score(ctx, req, endpoints)
	}
}
