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
	"fmt"
	"math"
	"time"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// KVCapacityShadowConfig describes one homogeneous full-attention KV pool.
// ReservedBlocks excludes non-allocatable blocks (for vLLM, the null block).
type KVCapacityShadowConfig struct {
	UsageThreshold   float64 `json:"usageThreshold"`
	MetricsMaxAgeMs  int     `json:"metricsMaxAgeMs"`
	ReservedBlocks   int     `json:"reservedBlocks"`
	SafetyTokens     int     `json:"safetyTokens"`
	IncludePendingKV bool    `json:"includePendingKV,omitempty"`
	ApplyToRouting   bool    `json:"applyToRouting,omitempty"`
}

func (c KVCapacityShadowConfig) validate() error {
	if c.ApplyToRouting && !c.IncludePendingKV {
		return fmt.Errorf("kvCapacityShadow.applyToRouting requires includePendingKV")
	}
	if math.IsNaN(c.UsageThreshold) || math.IsInf(c.UsageThreshold, 0) ||
		c.UsageThreshold <= 0 || c.UsageThreshold > 1 ||
		c.MetricsMaxAgeMs <= 0 || c.MetricsMaxAgeMs > 3600000 ||
		c.ReservedBlocks < 0 || c.SafetyTokens < 0 {
		return fmt.Errorf("kvCapacityShadow requires finite usageThreshold in (0,1], metricsMaxAgeMs in [1,3600000], and non-negative reservedBlocks/safetyTokens")
	}
	return nil
}

var _ fwksched.Filter = (*TokenLoadScorer)(nil)

func (s *TokenLoadScorer) Filter(ctx context.Context, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) []fwksched.Endpoint {
	if s.kvCapacityShadow == nil || !s.kvCapacityShadow.ApplyToRouting {
		return endpoints
	}
	inputTokens, requestReason := tokenizedInputTokens(request)
	filtered := make([]fwksched.Endpoint, 0, len(endpoints))
	type evaluation struct {
		Endpoint string         `json:"endpoint"`
		Excluded bool           `json:"excluded"`
		Capacity *kvCapacityLog `json:"kvCapacity"`
	}
	evaluations := make([]evaluation, 0, len(endpoints))
	for _, endpoint := range endpoints {
		// Capacity depends on U, not on polynomial calibration or output estimates.
		_, candidate, _ := s.modelRequestTokens(endpoint, inputTokens, requestReason, true, 0)
		capacity := s.observeKVCapacity(endpoint, candidate)
		excluded := capacity.Classification == "estimate_at_or_above_threshold"
		evaluations = append(evaluations, evaluation{endpointID(endpoint), excluded, capacity})
		if !excluded {
			filtered = append(filtered, endpoint)
		}
	}
	failOpen := len(endpoints) > 0 && len(filtered) == 0
	requestID := ""
	if request != nil {
		requestID = request.RequestID
	}
	log.FromContext(ctx).V(logutil.DEFAULT).Info("Projected KV capacity filter",
		"requestID", requestID, "candidates", evaluations, "failOpen", failOpen)
	if failOpen {
		return endpoints
	}
	return filtered
}

type kvCapacityLog struct {
	Reason                      string  `json:"reason,omitempty"`
	Classification              string  `json:"classification"`
	MetricsAgeMs                float64 `json:"metricsAgeMs"`
	MetricsUpdatedAt            string  `json:"metricsUpdatedAt,omitempty"`
	UsageThreshold              float64 `json:"usageThreshold"`
	CurrentUsage                float64 `json:"currentUsage"`
	BlockSizeTokens             int     `json:"blockSizeTokens"`
	TotalBlocks                 int     `json:"totalBlocks"`
	UsableBlocks                int     `json:"usableBlocks"`
	EstimatedUsedBlocks         float64 `json:"estimatedUsedBlocks"`
	EstimatedFreeBlocks         float64 `json:"estimatedFreeBlocks"`
	RequestAdditionalBlocks     float64 `json:"requestAdditionalBlocks"`
	ProjectedUsageEstimate      float64 `json:"projectedUsageEstimate"`
	RunningRequests             int     `json:"runningRequests"`
	WaitingRequests             int     `json:"waitingRequests"`
	PendingKVTracked            bool    `json:"pendingKVTracked"`
	PendingKVRequests           int64   `json:"pendingKVRequests"`
	PendingKVUncachedTokens     int64   `json:"pendingKVUncachedTokens"`
	PendingKVUnknownRequests    int64   `json:"pendingKVUnknownRequests"`
	PendingAdditionalBlocks     float64 `json:"pendingAdditionalBlocks"`
	CandidateOnlyProjectedUsage float64 `json:"candidateOnlyProjectedUsage"`
}

func (s *TokenLoadScorer) observeKVCapacity(endpoint fwksched.Endpoint, candidate prefillModelLog) *kvCapacityLog {
	cfg := s.kvCapacityShadow
	result := &kvCapacityLog{Classification: "unknown", UsageThreshold: cfg.UsageThreshold}
	m := endpoint.GetMetrics()
	if m == nil || !m.Updated() {
		result.Reason = "missing_metrics"
		return result
	}
	result.MetricsUpdatedAt = m.UpdateTime.UTC().Format(time.RFC3339Nano)
	result.MetricsAgeMs = float64(time.Since(m.UpdateTime)) / float64(time.Millisecond)
	result.CurrentUsage = m.KVCacheUsagePercent
	result.BlockSizeTokens, result.TotalBlocks = m.CacheBlockSize, m.CacheNumBlocks
	result.RunningRequests, result.WaitingRequests = m.RunningRequestsSize, m.WaitingQueueSize
	if math.IsNaN(result.CurrentUsage) || math.IsInf(result.CurrentUsage, 0) ||
		result.CurrentUsage < 0 || result.CurrentUsage > 1 {
		// Avoid non-finite fields breaking the structured log encoder.
		result.CurrentUsage = 0
		result.Reason = "invalid_usage"
		return result
	}
	if result.MetricsAgeMs < 0 || result.MetricsAgeMs > float64(cfg.MetricsMaxAgeMs) {
		result.Reason = "stale_or_future_metrics"
		return result
	}
	if m.CacheBlockSize <= 0 || m.CacheNumBlocks <= cfg.ReservedBlocks {
		result.Reason = "missing_or_invalid_capacity"
		return result
	}
	if !candidate.PrefixPresent {
		result.Reason = "missing_or_invalid_prefix"
		return result
	}
	result.UsableBlocks = m.CacheNumBlocks - cfg.ReservedBlocks
	capacity := float64(result.UsableBlocks)
	result.EstimatedUsedBlocks = result.CurrentUsage * capacity
	result.EstimatedFreeBlocks = capacity - result.EstimatedUsedBlocks
	blockSize := float64(m.CacheBlockSize)
	safety := math.Ceil(float64(cfg.SafetyTokens) / blockSize)
	result.RequestAdditionalBlocks = math.Ceil(float64(candidate.UncachedTokens)/blockSize) + safety
	result.CandidateOnlyProjectedUsage = (result.EstimatedUsedBlocks + result.RequestAdditionalBlocks) / capacity
	result.ProjectedUsageEstimate = result.CandidateOnlyProjectedUsage
	if cfg.IncludePendingKV {
		raw, ok := endpoint.Get(s.inFlightLoadDataKey)
		load, typed := raw.(*attrconcurrency.InFlightLoad)
		if !ok || !typed || load == nil || !load.PendingKVTracked {
			result.Reason = "pending_kv_not_tracked"
			return result
		}
		result.PendingKVTracked = true
		result.PendingKVRequests = load.PendingKVRequests
		result.PendingKVUncachedTokens = load.PendingKVUncachedTokens
		result.PendingKVUnknownRequests = load.PendingKVUnknownRequests
		if load.PendingKVRequests < 0 || load.PendingKVUncachedTokens < 0 ||
			load.PendingKVUnknownRequests < 0 || load.PendingKVUnknownRequests > load.PendingKVRequests ||
			(load.PendingKVRequests == 0 && load.PendingKVUncachedTokens != 0) {
			result.Reason = "invalid_pending_kv"
			return result
		}
		if load.PendingKVUnknownRequests > 0 {
			result.Reason = "unknown_pending_kv_requests"
			return result
		}
		result.PendingAdditionalBlocks = math.Ceil(float64(load.PendingKVUncachedTokens) / blockSize)
		result.ProjectedUsageEstimate += result.PendingAdditionalBlocks / capacity
	}
	switch {
	case result.ProjectedUsageEstimate >= cfg.UsageThreshold:
		result.Classification = "estimate_at_or_above_threshold"
	default:
		result.Classification = "estimate_below_threshold"
	}
	return result
}
