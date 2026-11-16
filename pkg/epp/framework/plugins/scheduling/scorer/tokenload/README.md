# Token Load Scorer Plugin

**Type:** `token-load-scorer`

This plugin scores candidate endpoints based on the estimated number of in-flight tokens currently being processed by each model server.

## What it does

For each scheduling cycle, the plugin reads the `InFlightLoad` and projected current-request token attributes from each endpoint and computes a normalized score based on total estimated token load:

$$
\text{score(endpoint)} = 1.0 - \min\left(1.0, \frac{\text{tokens(endpoint)}}{\text{queueThresholdTokens}}\right)
$$

So:
- 0 tokens in flight → score `1.0`
- `queueThresholdTokens` or more tokens → score `0.0`
- others are linearly scaled between them

This scoring mechanism provides a more granular signal than simple request concurrency by accounting for the size of prompts being processed. The optional prefill-cost model adjusts the current request's input contribution according to the endpoint's prefix-cache hit.

## Scheduling intent

The scorer returns category `Distribution`, helping spread requests away from endpoints that are processing a high volume of tokens, which often correlates with higher latency and resource utilization.

## Inputs consumed

The plugin consumes:
- `attrconcurrency.InFlightLoadDataKey` (`*attrconcurrency.InFlightLoad`)
- `attrconcurrency.UncachedRequestTokensDataKey` (`*attrconcurrency.UncachedRequestTokens`)

When `prefillCostModel` is configured, it also consumes the tokenized single-prompt request and `PrefixCacheMatchInfo` for each candidate.

## Configuration

The scorer supports the following runtime parameters:

- `queueThresholdTokens` (integer, default: 4194304): The maximum number of in-flight tokens used for score normalization. Endpoints exceeding this threshold will receive a score of `0.0`. The default (4Mi tokens) is equivalent to 128 requests with an average size of 32K tokens.
- `prefillCostModel` (optional): Converts the current request's predicted uncached-prefill time into equivalent request tokens before scoring. The polynomial uses `u=U/1024` and `c=C/1024`, with `T=linearSeconds*u + contextSeconds*u*c + quadraticSeconds*u²` in seconds. `peakPrefillThroughput` converts those seconds to equivalent tokens (`T * peakPrefillThroughput`). `minUncachedTokens`, `maxUncachedTokens`, and `maxCachedTokens` define the calibration range; `allowUncachedExtrapolation` optionally permits U outside that range. `prefixMatchInfoProducerName` selects the prefix-cache data producer.

The model is a soft preference: it replaces the candidate's current uncached-input-token estimate, preserves any excess in `UncachedRequestTokens` as the existing optional output-token estimate, and adds the result to in-flight load. It does not filter candidates. If the prompt or candidate cache data is missing or unsupported, or its U/C is outside the configured range, that candidate uses the original token estimate. Omitting the model preserves the original scorer behavior.

When the model is enabled, `Token load scorer prefill cost candidates` logs a same-snapshot comparison even with tracing disabled. Each candidate records attribute presence, U/C, extrapolation or fallback reason, in-flight tokens and total requests, original and effective request tokens, unclipped old/new total token costs, and normalized old/new scores. `prefixPresent` indicates whether logged U/C counts are valid; valid zero counts are explicit. Calibration fallbacks retain valid U/C.

`oldBestCandidates` and `newBestCandidates` include all highest-scoring candidates, including normalization-induced ties. `bestCandidateSetChanged` compares those sets, not actual picker decisions. The log includes the request ID, scorer identity and normalization threshold for correlation with access logs. The comparison is only for this scorer and does not simulate other scorers or picker tie-breaking. In-flight requests are a total, not separate prefill/decode phase counts.

### Projected KV capacity

With `prefillCostModel` enabled, optional `kvCapacityShadow` adds a `kvCapacity`
object to each candidate log. It does not change scoring. Filtering is opt-in:

```yaml
kvCapacityShadow:
  usageThreshold: 0.8
  metricsMaxAgeMs: 200
  reservedBlocks: 1
  safetyTokens: 0
  includePendingKV: true
  applyToRouting: true
```

This observer assumes a homogeneous full-attention KV pool. Capacity and block size come from endpoint metrics; `reservedBlocks` excludes non-allocatable blocks (one null block for this vLLM deployment). Explicit `safetyTokens` is block-rounded and is not automatically inferred from backend watermark or output limits.

`projectedUsageEstimate` is current usage plus
`(ceil(sum(pendingU)/blockSize) + ceil(newRequestU/blockSize) + safetyBlocks) / usableBlocks`.
Cached tokens C are excluded for both existing and new requests.
`candidateOnlyProjectedUsage` omits pending U. Pending U is fixed at dispatch and
held until the first response, not reduced as chunk-prefill progresses.

`includePendingKV` defaults to false. When enabled, the configured in-flight
producer must enable `trackPendingKV`. Classification is
`estimate_at_or_above_threshold` or `estimate_below_threshold`. Missing tracking,
unknown pending inputs, or stale/invalid inputs produce `unknown` with a reason.
Logs include `pendingKVUncachedTokens`, `pendingAdditionalBlocks`,
`requestAdditionalBlocks`, and metrics timestamp/age and capacity. Ratios above
1 are not clipped.

`applyToRouting` defaults to false and requires `includePendingKV`. When true,
the scorer also acts as a filter before scoring: estimates at or above the
threshold exclude the candidate. Unknown or stale candidates are retained.
If every candidate is excluded, the original candidate set is returned
(fail-open). `Projected KV capacity filter` logs every evaluated candidate and
the fail-open decision, including candidates absent from subsequent score logs.

This heuristic can double count already allocated U. It omits reactivation of
reclaimable cached blocks, future decode growth, traffic outside participating
EPP replicas, and changes since the metrics/synchronization snapshot. Aggregate
pending-U rounding can differ from per-request block rounding. It is not an
allocator feasibility check or a prediction of remaining waiting time.

**Configuration Example:**
```yaml
plugins:
  - type: token-load-scorer
    name: token-load
    parameters:
      queueThresholdTokens: 4194304
      prefillCostModel:
        linearSeconds: 0.03873389851653125
        contextSeconds: 0.004029250967597881
        quadraticSeconds: 0.001990400841409898
        minUncachedTokens: 2048
        maxUncachedTokens: 32768
        maxCachedTokens: 196608
        peakPrefillThroughput: 15928
        prefixMatchInfoProducerName: precise-prefix-cache-producer
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: token-load
        weight: 1
```
