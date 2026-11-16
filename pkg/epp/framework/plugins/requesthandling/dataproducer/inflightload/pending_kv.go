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

package inflightload

import (
	"sync"

	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
)

type pendingKVLedger struct {
	mu       sync.Mutex
	requests int64
	tokens   int64
	unknown  int64
}

// Reservations retain the ledger instance across endpoint deletion/replacement.
// Cloned plugin state shares the same lease so its release remains idempotent.
type pendingKVReservation struct {
	ledger   *pendingKVLedger
	tokens   int64
	unknown  bool
	released bool // protected by ledger.mu
}

func (r *pendingKVReservation) release() {
	if r == nil {
		return
	}
	l := r.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	if r.released {
		return
	}
	r.released = true
	l.requests--
	l.tokens -= r.tokens
	if r.unknown {
		l.unknown--
	}
}

func (p *InFlightLoadProducer) reservePendingKV(eid string, request *fwksched.InferenceRequest, endpoint fwksched.Endpoint) *pendingKVReservation {
	raw, _ := p.pendingKV.LoadOrStore(eid, &pendingKVLedger{})
	l := raw.(*pendingKVLedger)
	r := &pendingKVReservation{ledger: l, unknown: true}
	if request.Body != nil && request.Body.TokenizedRequest != nil &&
		!endpointHasDecodeOnlyRole(endpoint) {
		t := request.Body.TokenizedRequest
		if !t.LegacyTranslated && len(t.Prompts) == 1 &&
			len(t.Prompts[0].MultiModalFeatures) == 0 && len(t.Prompts[0].TokenIDs) > 0 {
			r.tokens = uncachedInputTokens(endpoint, int64(len(t.Prompts[0].TokenIDs)), p.prefixMatchInfoDK)
			r.unknown = false
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.requests++
	l.tokens += r.tokens
	if r.unknown {
		l.unknown++
	}
	return r
}

func (p *InFlightLoadProducer) loadSnapshot(eid string) *attrconcurrency.InFlightLoad {
	result := &attrconcurrency.InFlightLoad{
		Requests: p.GetRequests(eid), Tokens: p.GetTokens(eid),
		PendingKVTracked: p.trackPendingKV,
	}
	if raw, ok := p.pendingKV.Load(eid); ok && p.trackPendingKV {
		l := raw.(*pendingKVLedger)
		l.mu.Lock()
		result.PendingKVRequests = l.requests
		result.PendingKVUncachedTokens = l.tokens
		result.PendingKVUnknownRequests = l.unknown
		l.mu.Unlock()
	}
	return result
}
