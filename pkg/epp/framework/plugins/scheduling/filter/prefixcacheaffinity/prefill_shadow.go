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

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
)

type shadowCandidate struct {
	Endpoint             string  `json:"endpoint"`
	CachedTokens         int     `json:"cachedTokens"`
	UncachedTokens       int     `json:"uncachedTokens"`
	UncachedExtrapolated bool    `json:"uncachedExtrapolated"`
	InFlightWaitMs       float64 `json:"inFlightWaitMs"`
	EstimatedTotalMs     float64 `json:"estimatedTotalMs"`
}

type shadowLoad struct {
	ttftMs  float64
	present bool
}

func (p *Plugin) observePrefillCostShadow(
	ctx context.Context, request *fwksched.InferenceRequest,
	sticky, nonSticky []fwksched.Endpoint, oldSticky, oldNonSticky float64, oldOK bool,
	loads map[types.NamespacedName]shadowLoad,
) (float64, bool) {
	logger := log.FromContext(ctx).V(logutil.DEFAULT)
	requestID := ""
	if request != nil {
		requestID = request.RequestID
	}
	if !oldOK {
		logger.Info("Prefill cost shadow unavailable", "requestID", requestID, "reason", "missing_original_signal")
		return 0, false
	}
	if request == nil || request.Body == nil || request.Body.TokenizedRequest == nil {
		logger.Info("Prefill cost shadow unavailable", "requestID", requestID, "reason", "missing_tokenized_prompt")
		return 0, false
	}
	tokenized := request.Body.TokenizedRequest
	if tokenized.LegacyTranslated || len(tokenized.Prompts) != 1 || len(tokenized.Prompts[0].MultiModalFeatures) != 0 {
		logger.Info("Prefill cost shadow unavailable", "requestID", requestID, "reason", "unsupported_prompt")
		return 0, false
	}
	inputTokens := len(tokenized.Prompts[0].TokenIDs)
	candidates := make([]shadowCandidate, 0, len(sticky)+len(nonSticky))
	best := [2]float64{math.MaxFloat64, math.MaxFloat64}
	for i, group := range [][]fwksched.Endpoint{sticky, nonSticky} {
		for _, endpoint := range group {
			candidate, reason := p.prefillShadowCandidate(endpoint, inputTokens, loads[endpoint.GetMetadata().ID])
			if reason != "" {
				logger.Info("Prefill cost shadow unavailable", "requestID", requestID,
					"endpoint", endpoint.GetMetadata().ID.String(), "reason", reason)
				return 0, false
			}
			candidates = append(candidates, candidate)
			best[i] = min(best[i], candidate.EstimatedTotalMs)
		}
	}
	oldPenalty := oldSticky - oldNonSticky
	newPenalty := best[0] - best[1]
	logger.Info("Prefill cost shadow comparison", "requestID", requestID,
		"originalPenaltyMs", oldPenalty, "shadowPenaltyMs", newPenalty,
		"thresholdMs", p.config.MaxTTFTPenaltyMs,
		"originalBreak", oldPenalty > p.config.MaxTTFTPenaltyMs,
		"shadowBreak", newPenalty > p.config.MaxTTFTPenaltyMs,
		"appliedToRouting", p.config.PrefillCostShadow.ApplyToRouting, "candidates", candidates)
	return newPenalty, true
}

func (p *Plugin) prefillShadowCandidate(endpoint fwksched.Endpoint, inputTokens int, load shadowLoad) (shadowCandidate, string) {
	raw, ok := endpoint.Get(p.prefixMatchDataKey)
	if !ok {
		return shadowCandidate{}, "missing_prefix"
	}
	info, ok := raw.(*attrprefix.PrefixCacheMatchInfo)
	if !ok || info == nil || info.BlockSizeTokens() <= 0 ||
		info.CachedBlockCount() < 0 || info.TotalBlocks() < info.CachedBlockCount() ||
		info.CachedBlockCount() > inputTokens/info.BlockSizeTokens() {
		return shadowCandidate{}, "invalid_prefix"
	}
	cached := info.CachedBlockCount() * info.BlockSizeTokens()
	uncached := inputTokens - cached
	cfg := p.config.PrefillCostShadow
	if !load.present || load.ttftMs < 0 || math.IsNaN(load.ttftMs) || math.IsInf(load.ttftMs, 0) {
		return shadowCandidate{}, "missing_or_invalid_inflight"
	}
	prefillSeconds, extrapolated, reason := cfg.model().Estimate(uncached, cached)
	if reason != "" {
		return shadowCandidate{}, reason
	}
	totalMs := load.ttftMs + prefillSeconds*1000
	if math.IsNaN(totalMs) || math.IsInf(totalMs, 0) {
		return shadowCandidate{}, "invalid_estimate"
	}
	return shadowCandidate{
		Endpoint: endpoint.GetMetadata().ID.String(), CachedTokens: cached,
		UncachedTokens: uncached, UncachedExtrapolated: extrapolated,
		InFlightWaitMs: load.ttftMs, EstimatedTotalMs: totalMs,
	}, ""
}
