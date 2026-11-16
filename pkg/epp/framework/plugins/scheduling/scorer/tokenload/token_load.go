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
	"slices"

	"go.opentelemetry.io/otel/trace"
	"sigs.k8s.io/controller-runtime/pkg/log"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	"github.com/llm-d/llm-d-router/pkg/common/observability/semconv"
	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
	tokenproducer "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/tokenizer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/prefillcost"
)

const (
	TokenLoadScorerType        = "token-load-scorer"
	tokenQueueThresholdDefault = 4194304 // 128 requests @ 32K per request
)

// Config holds the configuration for the TokenLoadScorer.
type Config struct {
	// QueueThresholdTokens defines the maximum number of in-flight tokens used for scoring normalization.
	// Defaults to 4194304 if unset.
	QueueThresholdTokens     int64                   `json:"queueThresholdTokens"`
	InFlightLoadProducerName string                  `json:"inFlightLoadProducerName,omitempty"`
	PrefillCostModel         *PrefillCostModelConfig `json:"prefillCostModel,omitempty"`
	KVCapacityShadow         *KVCapacityShadowConfig `json:"kvCapacityShadow,omitempty"`
}

type PrefillCostModelConfig struct {
	prefillcost.Model
	PeakPrefillThroughput       float64 `json:"peakPrefillThroughput"`
	PrefixMatchInfoProducerName string  `json:"prefixMatchInfoProducerName,omitempty"`
}

// compile-time type assertion
var _ fwksched.Scorer = &TokenLoadScorer{}

type TokenLoadScorer struct {
	typedName                    fwkplugin.TypedName
	queueThresholdTokens         float64
	inFlightLoadDataKey          fwkplugin.DataKey
	uncachedRequestTokensDataKey fwkplugin.DataKey
	prefixMatchInfoDataKey       fwkplugin.DataKey
	prefillCostModel             *PrefillCostModelConfig
	kvCapacityShadow             *KVCapacityShadowConfig
}

func TokenLoadScorerFactory(name string, params *json.Decoder, _ fwkplugin.Handle) (fwkplugin.Plugin, error) {
	cfg := Config{
		QueueThresholdTokens: tokenQueueThresholdDefault,
	}
	if params != nil {
		if err := params.Decode(&cfg); err != nil {
			return nil, fmt.Errorf("failed to unmarshal token load scorer config: %w", err)
		}
	}
	if cfg.QueueThresholdTokens <= 0 {
		cfg.QueueThresholdTokens = tokenQueueThresholdDefault
	}
	if cfg.PrefillCostModel != nil {
		if err := cfg.PrefillCostModel.Model.Validate(); err != nil {
			return nil, fmt.Errorf("invalid prefillCostModel: %w", err)
		}
		if cfg.KVCapacityShadow != nil {
			if cfg.PrefillCostModel == nil {
				return nil, fmt.Errorf("kvCapacityShadow requires prefillCostModel for prefix data dependencies")
			}
			if err := cfg.KVCapacityShadow.validate(); err != nil {
				return nil, err
			}
		}
		if cfg.PrefillCostModel.PeakPrefillThroughput <= 0 ||
			math.IsNaN(cfg.PrefillCostModel.PeakPrefillThroughput) ||
			math.IsInf(cfg.PrefillCostModel.PeakPrefillThroughput, 0) {
			return nil, fmt.Errorf("prefillCostModel.peakPrefillThroughput must be finite and positive")
		}
	}

	return &TokenLoadScorer{
		typedName:                    fwkplugin.TypedName{Type: TokenLoadScorerType, Name: name},
		queueThresholdTokens:         float64(cfg.QueueThresholdTokens),
		inFlightLoadDataKey:          attrconcurrency.InFlightLoadDataKey.WithNonEmptyProducerName(cfg.InFlightLoadProducerName),
		uncachedRequestTokensDataKey: attrconcurrency.UncachedRequestTokensDataKey.WithNonEmptyProducerName(cfg.InFlightLoadProducerName),
		prefixMatchInfoDataKey:       attrprefix.PrefixCacheMatchInfoDataKey.WithNonEmptyProducerName(prefillCostPrefixProducer(cfg.PrefillCostModel)),
		prefillCostModel:             cfg.PrefillCostModel,
		kvCapacityShadow:             cfg.KVCapacityShadow,
	}, nil
}

func (s *TokenLoadScorer) TypedName() fwkplugin.TypedName {
	return s.typedName
}

func (s *TokenLoadScorer) Category() fwksched.ScorerCategory {
	return fwksched.Distribution
}

func (s *TokenLoadScorer) Consumes() fwkplugin.DataDependencies {
	required := map[fwkplugin.DataKey]any{
		s.inFlightLoadDataKey:          attrconcurrency.InFlightLoad{},
		s.uncachedRequestTokensDataKey: attrconcurrency.UncachedRequestTokens{},
	}
	if s.prefillCostModel != nil {
		required[s.prefixMatchInfoDataKey] = attrprefix.PrefixCacheMatchInfo{}
		required[tokenproducer.TokenizedPromptDataKey] = fwkrequest.TokenizedRequest{}
	}
	return fwkplugin.DataDependencies{Required: required}
}

func (s *TokenLoadScorer) Score(ctx context.Context, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) map[fwksched.Endpoint]float64 {
	scores := make(map[fwksched.Endpoint]float64, len(endpoints))
	logger := log.FromContext(ctx)

	debugLogger := logger.V(logutil.DEBUG)
	debugEnabled := debugLogger.Enabled()
	span := trace.SpanFromContext(ctx)
	var inputTokens int
	requestReason := ""
	modelLogs := make([]prefillModelLog, 0, len(endpoints))
	if s.prefillCostModel != nil {
		inputTokens, requestReason = tokenizedInputTokens(request)
	}

	for _, endpoint := range endpoints {
		tokenLoad := 0.0
		var modelLog prefillModelLog

		// Read both accumulated in-flight load and the projected impact of the
		// request being scored, which are now carried on separate attributes.
		var tokens, inflightTokens, inflightRequests, requestTokens int64
		var loadPresent, requestPresent bool
		if val, ok := endpoint.Get(s.inFlightLoadDataKey); ok {
			if load, ok := val.(*attrconcurrency.InFlightLoad); ok && load != nil {
				tokens += load.Tokens
				inflightTokens, inflightRequests, loadPresent = load.Tokens, load.Requests, true
			}
		}
		if val, ok := endpoint.Get(s.uncachedRequestTokensDataKey); ok {
			if uncached, ok := val.(*attrconcurrency.UncachedRequestTokens); ok && uncached != nil {
				tokens += uncached.Tokens
				requestTokens, requestPresent = uncached.Tokens, true
			}
		}
		oldTotalTokens := tokens
		effectiveRequestTokens := requestTokens
		if s.prefillCostModel != nil {
			projected, estimate, reason := s.modelRequestTokens(endpoint, inputTokens, requestReason, requestPresent, requestTokens)
			modelLog = estimate
			modelLog.Endpoint = endpointID(endpoint)
			modelLog.Reason = reason
			if reason == "" {
				tokens += projected - requestTokens
				effectiveRequestTokens = projected
			}
		}
		tokenLoad = float64(tokens)

		score := 0.0
		if tokenLoad <= 0 {
			score = 1.0
		} else {
			if tokenLoad > s.queueThresholdTokens {
				tokenLoad = s.queueThresholdTokens
			}
			score = 1.0 - (tokenLoad / s.queueThresholdTokens)
		}
		scores[endpoint] = score
		if s.prefillCostModel != nil {
			modelLog.InflightPresent = loadPresent
			modelLog.RequestTokensPresent = requestPresent
			modelLog.InflightTokens = inflightTokens
			modelLog.InflightRequests = inflightRequests
			modelLog.OldRequestTokens = requestTokens
			modelLog.NewRequestTokens = effectiveRequestTokens
			modelLog.OldTotalTokens = oldTotalTokens
			modelLog.NewTotalTokens = tokens
			modelLog.OldScore = s.scoreTokens(oldTotalTokens)
			modelLog.NewScore = score
			if s.kvCapacityShadow != nil {
				modelLog.KVCapacity = s.observeKVCapacity(endpoint, modelLog)
			}
			modelLogs = append(modelLogs, modelLog)
		}
		if span.IsRecording() {
			endpointID := ""
			if md := endpoint.GetMetadata(); md != nil {
				endpointID = md.ID.String()
			}
			span.AddEvent("token_load_candidate", trace.WithAttributes(
				semconv.LLMDEPPDecisionEndpoint(endpointID),
				semconv.LLMDEPPDecisionInflightPresent(loadPresent),
				semconv.LLMDEPPDecisionRequestTokensPresent(requestPresent),
				semconv.LLMDEPPDecisionInflightTokens(int(inflightTokens)),
				semconv.LLMDEPPDecisionInflightRequests(int(inflightRequests)),
				semconv.LLMDEPPDecisionProjectedRequestTokens(int(requestTokens)),
				semconv.LLMDEPPDecisionTotalTokens(int(tokens)),
				semconv.LLMDEPPDecisionQueueThresholdTokens(s.queueThresholdTokens),
				semconv.LLMDEPPDecisionScore(score),
			))
		}
		if debugEnabled {
			debugLogger.Info("TokenLoadScorer scoring", "endpoint", endpointID(endpoint), "tokenLoad", tokenLoad, "score", score)
		}
	}
	if s.prefillCostModel != nil {
		oldBest := bestCandidates(modelLogs, false)
		newBest := bestCandidates(modelLogs, true)
		requestID := ""
		if request != nil {
			requestID = request.RequestID
		}
		logger.V(logutil.DEFAULT).Info("Token load scorer prefill cost candidates",
			"requestID", requestID, "scorer", s.typedName.String(),
			"queueThresholdTokens", s.queueThresholdTokens,
			"candidates", modelLogs, "oldBestCandidates", oldBest,
			"newBestCandidates", newBest, "bestCandidateSetChanged", !slices.Equal(oldBest, newBest))
	}

	return scores
}

type prefillModelLog struct {
	KVCapacity              *kvCapacityLog `json:"kvCapacity,omitempty"`
	Endpoint                string         `json:"endpoint"`
	Reason                  string         `json:"reason,omitempty"`
	UncachedTokens          int            `json:"uncachedTokens"`
	CachedTokens            int            `json:"cachedTokens"`
	PrefixPresent           bool           `json:"prefixPresent"`
	PrefillSeconds          float64        `json:"prefillSeconds,omitempty"`
	EquivalentRequestTokens int64          `json:"equivalentRequestTokens,omitempty"`
	UncachedExtrapolated    bool           `json:"uncachedExtrapolated,omitempty"`
	InflightPresent         bool           `json:"inflightPresent"`
	RequestTokensPresent    bool           `json:"requestTokensPresent"`
	InflightTokens          int64          `json:"inflightTokens"`
	InflightRequests        int64          `json:"inflightRequests"`
	OldRequestTokens        int64          `json:"oldRequestTokens"`
	NewRequestTokens        int64          `json:"newRequestTokens"`
	OldTotalTokens          int64          `json:"oldTotalTokens"`
	NewTotalTokens          int64          `json:"newTotalTokens"`
	OldScore                float64        `json:"oldScore"`
	NewScore                float64        `json:"newScore"`
}

func (s *TokenLoadScorer) scoreTokens(tokens int64) float64 {
	if tokens <= 0 {
		return 1
	}
	return 1 - min(float64(tokens), s.queueThresholdTokens)/s.queueThresholdTokens
}

// Best sets describe this scorer only, without simulating picker tie-breaking.
func bestCandidates(candidates []prefillModelLog, modeled bool) []string {
	best := math.Inf(-1)
	endpoints := make([]string, 0)
	for _, candidate := range candidates {
		score := candidate.OldScore
		if modeled {
			score = candidate.NewScore
		}
		if score > best {
			best = score
			endpoints = endpoints[:0]
		}
		if score == best {
			endpoints = append(endpoints, candidate.Endpoint)
		}
	}
	slices.Sort(endpoints)
	return endpoints
}

func prefillCostPrefixProducer(config *PrefillCostModelConfig) string {
	if config == nil {
		return ""
	}
	return config.PrefixMatchInfoProducerName
}

func tokenizedInputTokens(request *fwksched.InferenceRequest) (int, string) {
	if request == nil || request.Body == nil || request.Body.TokenizedRequest == nil {
		return 0, "missing_tokenized_prompt"
	}
	tokenized := request.Body.TokenizedRequest
	if tokenized.LegacyTranslated || len(tokenized.Prompts) != 1 || len(tokenized.Prompts[0].MultiModalFeatures) != 0 {
		return 0, "unsupported_prompt"
	}
	return len(tokenized.Prompts[0].TokenIDs), ""
}

func (s *TokenLoadScorer) modelRequestTokens(
	endpoint fwksched.Endpoint, inputTokens int, requestReason string, requestPresent bool, projectedTokens int64,
) (int64, prefillModelLog, string) {
	if requestReason != "" {
		return 0, prefillModelLog{}, requestReason
	}
	if !requestPresent {
		return 0, prefillModelLog{}, "missing_request_tokens"
	}
	raw, ok := endpoint.Get(s.prefixMatchInfoDataKey)
	if !ok {
		return 0, prefillModelLog{}, "missing_prefix"
	}
	info, ok := raw.(*attrprefix.PrefixCacheMatchInfo)
	if !ok || info == nil || info.BlockSizeTokens() <= 0 ||
		info.CachedBlockCount() < 0 || info.TotalBlocks() < info.CachedBlockCount() ||
		info.CachedBlockCount() > inputTokens/info.BlockSizeTokens() {
		return 0, prefillModelLog{}, "invalid_prefix"
	}
	cached := info.CachedBlockCount() * info.BlockSizeTokens()
	uncached := inputTokens - cached
	estimate := prefillModelLog{
		Endpoint: endpointID(endpoint), PrefixPresent: true,
		UncachedTokens: uncached, CachedTokens: cached,
	}
	seconds, extrapolated, reason := s.prefillCostModel.Model.Estimate(uncached, cached)
	estimate.UncachedExtrapolated = extrapolated
	if reason != "" {
		return 0, estimate, reason
	}
	equivalent := seconds * s.prefillCostModel.PeakPrefillThroughput
	if math.IsNaN(equivalent) || math.IsInf(equivalent, 0) || equivalent >= float64(math.MaxInt64) {
		return 0, estimate, "invalid_estimate"
	}
	modelTokens := int64(math.Round(equivalent))
	outputTokens := int64(0)
	if projectedTokens > int64(uncached) {
		outputTokens = projectedTokens - int64(uncached)
	}
	if outputTokens > math.MaxInt64-modelTokens {
		return 0, estimate, "invalid_estimate"
	}
	total := modelTokens + outputTokens
	estimate.PrefillSeconds = seconds
	estimate.EquivalentRequestTokens = modelTokens
	return total, estimate, ""
}

func endpointID(endpoint fwksched.Endpoint) string {
	if metadata := endpoint.GetMetadata(); metadata != nil {
		return metadata.ID.String()
	}
	return ""
}
