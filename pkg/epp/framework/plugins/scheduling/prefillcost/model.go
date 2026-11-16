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

package prefillcost

import (
	"fmt"
	"math"
)

type Model struct {
	LinearSeconds              float64 `json:"linearSeconds"`
	ContextSeconds             float64 `json:"contextSeconds"`
	QuadraticSeconds           float64 `json:"quadraticSeconds"`
	MinUncachedTokens          int     `json:"minUncachedTokens"`
	MaxUncachedTokens          int     `json:"maxUncachedTokens"`
	MaxCachedTokens            int     `json:"maxCachedTokens"`
	AllowUncachedExtrapolation bool    `json:"allowUncachedExtrapolation,omitempty"`
}

func (m Model) Validate() error {
	for _, coefficient := range []float64{m.LinearSeconds, m.ContextSeconds, m.QuadraticSeconds} {
		if coefficient < 0 || math.IsNaN(coefficient) || math.IsInf(coefficient, 0) {
			return fmt.Errorf("prefill-cost coefficients must be finite and non-negative")
		}
	}
	if m.LinearSeconds == 0 || m.MinUncachedTokens <= 0 ||
		m.MaxUncachedTokens < m.MinUncachedTokens || m.MaxCachedTokens <= 0 {
		return fmt.Errorf("prefill-cost model requires positive linearSeconds and valid calibration bounds")
	}
	return nil
}

// Estimate returns the predicted prefill seconds, whether uncached-token
// extrapolation was used, and an empty reason when the model is applicable.
func (m Model) Estimate(uncachedTokens, cachedTokens int) (float64, bool, string) {
	if uncachedTokens < 0 || cachedTokens < 0 {
		return 0, false, "invalid_token_count"
	}
	extrapolated := uncachedTokens < m.MinUncachedTokens || uncachedTokens > m.MaxUncachedTokens
	if cachedTokens > m.MaxCachedTokens || (extrapolated && !m.AllowUncachedExtrapolation) {
		return 0, extrapolated, "outside_calibration"
	}
	u, c := float64(uncachedTokens)/1024, float64(cachedTokens)/1024
	seconds := m.LinearSeconds*u + m.ContextSeconds*u*c + m.QuadraticSeconds*u*u
	if math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		return 0, extrapolated, "invalid_estimate"
	}
	return seconds, extrapolated, ""
}
