# The EndPoint Picker (EPP)
This package provides the reference implementation for the Endpoint Picker (EPP). As demonstrated in the diagram below, it implements the [extension protocol](https://github.com/kubernetes-sigs/gateway-api-inference-extension/blob/main/docs/proposals/004-endpoint-picker-protocol/README.md), enabling a proxy or gateway to request endpoint hints from an extension, and interacts with the model servers through the defined [model server protocol](https://github.com/kubernetes-sigs/gateway-api-inference-extension/blob/main/docs/proposals/003-model-server-protocol/README.md).

![Architecture Diagram](https://github.com/kubernetes-sigs/gateway-api-inference-extension/blob/main/docs/proposals/0683-epp-architecture-proposal/images/epp_arch.svg)


## Core Functions

An EPP instance handles a single `InferencePool` (and so for each `InferencePool`, one must create a dedicated EPP deployment), it performs the following core functions:

- Endpoint Selection
  - The EPP determines the appropriate Pod endpoint for the load balancer (LB) to route requests.
  - It selects from the pool of ready Pods designated by the assigned InferencePool's [Selector](https://github.com/kubernetes-sigs/gateway-api-inference-extension/blob/main/api/v1/inferencepool_types.go) field.
  - Endpoint selection is contingent on the request's ModelName matching an `InferenceObjective` that references the `InferencePool`.
  - Requests with unmatched ModelName values trigger an error response to the proxy.
- Traffic Splitting and ModelName Rewriting
  - The EPP facilitates controlled rollouts of new adapter versions by implementing traffic splitting between adapters within the same `InferencePool`, as defined by the `InferenceObjective`.
  - EPP rewrites the model name in the request to the [target model name](https://github.com/llm-d/llm-d-router/blob/main/apix/v1alpha2/inferencemodelrewrite_types.go) as defined on the `InferenceObjective` object.
- Observability
  - The EPP generates metrics to enhance observability.
  - It reports InferenceObjective-level metrics, further broken down by target model.
  - Detailed information regarding metrics can be found in the [metrics documentation](../../docs/metrics.md).

## Routing decision tracing

Start EPP with `--tracing=true` and configure its OTLP exporter. For complete
benchmark capture, set `OTEL_TRACES_SAMPLER=always_on`; the default sampler records
10% of root traces. The precise-prefix-cache producer also requires
`kvEventsConfig.tracing: true` to trace KV event reception and processing.
Both benchmark variants must use the same tracing settings.

Request spans carry the external `x-request-id` as `gen_ai.request.id` where
available. Child spans share the request trace ID, including asynchronous
approximate-index updates that finish after the request span ends.
Tokenizer spans identify the tokenization backend and token count. The following
events describe the inputs actually used by the affinity/token-load/max-score
routing chain:

| Event | Evidence |
|---|---|
| `request_load_projection` | Input tokens, uncached input tokens, projected request tokens, and whether output estimation is enabled, per endpoint. |
| `affinity_candidate` | Endpoint, prefix presence, matched/total blocks, block size, match ratio, and sticky classification. |
| `affinity_inflight` / `affinity_load` | The in-flight tokens read by the throughput-based gate, signal presence, and estimated TTFT in milliseconds, including endpoints excluded before scoring. The latency-predictor source emits `affinity_load` without `affinity_inflight`. |
| `filtered_endpoints` | Endpoint identities retained after each filter, on the filter-chain span. |
| `token_load_candidate` | In-flight tokens/requests, projected request tokens, unclipped total, normalization threshold, and resulting score. |
| `max_score_tie` | Sorted tied endpoints, score, and the counter used for round-robin rotation. |
| `selected_endpoint` | Final endpoint identities on the picker span. |
| `approx_prefix_indexed` | Endpoint and block count written to the approximate index after scheduling; this predicts future reuse and does not confirm GPU cache availability. |

Decision event fields use the `llm_d.epp.decision.*` namespace.
Affinity span attributes include the configured threshold, load-gate source,
peak prefill throughput in tokens/second, maximum penalty, measured penalty,
and decision outcome. Missing signals have explicit presence flags.
The [telemetry catalog](../../docs/telemetry.md) defines attribute types.
These decision events do not include prompt text, token IDs, or block hashes.
Approximate token counts are estimates; compare their units and tokenizer backend
before comparing them with precise-token counts.

KV event processing spans include the transport sequence, source endpoint, and
engine batch timestamp in seconds. Use the receive/process/index span timings
to distinguish transport arrival from index processing. The engine timestamp
does not identify when GPU computation finished. KV event traces are independent
of request traces; map source addresses to endpoint identities and align clocks
before comparing timelines. Aggregate block counts do not prove which exact
request blocks were present in a particular event batch.

Before a full benchmark, verify export completeness and inspect dropped
events/attributes and collector/exporter errors. The SDK's default per-span event
limit is 128; larger endpoint pools or filter chains can exceed it. The two-endpoint
decision-chain test checks that no events or span attributes are dropped and that
the selected endpoint survives JSON export. Unit tests do not establish that a
deployed collector retains every trace. Tracing adds overhead, so record the
tracing configuration alongside benchmark results.

### Block lifecycle diagnostics

Set `LLMD_KV_BLOCK_LIFECYCLE_TRACING=true` on EPP to include block identities in
recorded spans. The default is off; values other than `true`, `false`, or empty
fail tracing initialization. This also requires `--tracing=true` and
`kvEventsConfig.tracing: true`. Use `OTEL_TRACES_SAMPLER=always_on` for both
request and event traces when diagnosing cache overprediction.

The lifecycle spans use `llm_d.kv_cache.lifecycle.*` attributes:

| Observation | Evidence |
|---|---|
| `kv_block_event` | One engine event, its position in the parent transport batch, type, index pod identifier, and any skip reason or processing error. Its parent supplies the source, transport sequence, and engine batch timestamp. |
| `store_received` | Namespaced engine keys and the parent engine key before store validation. |
| `add` | Engine keys paired positionally with canonical request keys, including many:1 and 1:many mappings. Speculative or device-tier-only additions have request keys without engine keys. Consult the parent `index_add` status before treating a mapping as admitted. |
| `query` | All ordered canonical request keys supplied to the prefix matcher and the allowed pod identifiers. Keys beyond the first miss can be unvisited. |
| `kv_block_match` | Per-pod contiguous matched and confirmed lengths and per-tier lengths, referring to the ordered keys on the parent `match_block_keys` span. An absent pod has no match when that parent completes successfully. |
| `remove_received` / `remove_forwarded` | Namespaced engine keys before and after the removal reference-count filter. Compare them as multisets; duplicate occurrences are significant. An empty forwarded observation means all removals were suppressed. A skipped event has a reason and no forwarded observation. |
| `evict` | Keys and pod/tier/group selectors passed to the index eviction API, including calls that return errors. |
| `evict_resolved` / `evict_unmapped` | For the in-memory backend, the request keys actually resolved during eviction and engine keys whose mapping was missing. These observations do not perform extra lookups. |
| `evict_removed` | For the in-memory backend, request keys grouped by the exact pod entry removed under the per-key lock. An empty observation identifies a no-op removal. |
| `index_clear` | A pod-wide reset and the index API result. |

`kv_block_observation` groups each observation's `kv_block_lifecycle` child
chunks. Each chunk has at most 64 key positions, a zero-based offset, and the
complete observation's total. Empty observations still emit one empty chunk.
Reassemble by parent span ID and offset, and verify contiguous coverage against
the total. Keys are unsigned decimal strings so JSON consumers do not lose
64-bit precision. The `entries` attribute contains JSON-encoded `PodEntry`
records, preserving device tiers, speculative state, and cache groups.
No prompt text or token IDs are included; block identities are correlatable
diagnostic data and require the same access controls as request traces.

Use the `index_operation_complete` event on query/add/evict/clear spans as the
API completion timestamp, before those wrappers serialize detailed observations.
The in-memory eviction also emits `index_mutation_complete` before serializing
resolved-key and removed-entry observations. A successful eviction can be a
no-op; use `evict_removed` to distinguish removed entries from resolved targets.
Other backends expose API results without removed-entry observations. Query intervals can
overlap mutations, and a multi-key query is not an atomic index snapshot.
Account for intervening adds and clears before identifying a stale lookup.

Join the query's request trace to KV event traces using canonical request keys,
the recorded engine-key mappings, and pod/tier/group identities. Capture the
endpoint-to-Pod-UID mapping and engine incarnation for the entire run; IP
addresses alone are unsafe across restarts. Configure a distinct
`service.instance.id` resource attribute for each EPP process incarnation and
align engine and router clocks before comparing engine timestamps.

This mode increases span volume substantially. Size the exporter queue and
collector for the diagnostic workload, and check exporter errors, dropped
attributes/events, observation chunk coverage, and event-sequence continuity.
For example, `OTEL_BSP_MAX_QUEUE_SIZE=65536` increases the SDK queue; it does not
guarantee delivery. Limit capture duration rather than silently truncating keys.
These traces cover EPP and received engine events. They do not record vLLM's
per-request cache lookup, actual prefill start, or preemption/recomputation;
those engine-side timestamps are required to distinguish post-routing cache
loss from final-usage accounting differences.
