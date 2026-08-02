# The request id header

`X-Request-Id` needs no plumbing from this project. OpenSearch registers it as a copied REST header
in `ActionModule`, validates its length, copies it into the `ThreadContext`, propagates it over
transport to data nodes, stamps it onto every `Task`, and echoes it on the HTTP response. This
plugin reads it.

Header matching is case insensitive, so a client sending lowercase `x-request-id` works.

Writes generated internally inherit the request id of the request that triggered them, because the
header rides the `ThreadContext`. A reindex started by a request carrying `X-Request-Id: abc`
produces events tagged `abc`.

## What the value has to satisfy

Verified against a running node:

| Value | Result |
| --- | --- |
| 36-char UUID with hyphens | accepted |
| 32-char hex | accepted |
| 128 chars | accepted |
| 129 chars | `400 X-Request-Id length [129] exceeds maximum allowed length [128]` |
| empty | `400 X-Request-Id should not be null or empty` |
| header sent twice | `400 multiple values for single-valued header [X-Request-Id]` |

`http.request_id.max_length` defaults to 128, accepts 16 to 1024, and is dynamic.

## The documentation is wrong, and it bites UUIDs

[Common REST parameters](https://docs.opensearch.org/latest/api-reference/common-parameters/) still
says the value "must be a 32-character hexadecimal string". That was true of the original
implementation in PR #19798. A standard UUID is 36 characters and contains hyphens, so it would have
been rejected.
[Issue #20688](https://github.com/opensearch-project/OpenSearch/issues/20688) removed the hex check
and made the length configurable. The table above is 3.7.0 behaviour. Check your target version
rather than the docs.

## One version to avoid

[Issue #20601](https://github.com/opensearch-project/OpenSearch/issues/20601) is a 3.5.0 regression
where core adds `X-Request-Id` twice on internal transport flows and every request fails with
`value for key [X-Request-Id] already present`, including `GET /_cluster/health`. Fixed in 3.6.0.

The mechanism is worth knowing if you ever write a plugin that registers REST headers.
`RestHeaderDefinition` has no `equals`, so a header registered twice ends up in `ActionModule`'s set
twice, `RestController` then calls `putHeader` twice for it, and `ThreadContext.putSingleHeader`
throws. The failure happens at request time rather than startup, so a smoke test that does not send
the header will not catch it.

## Cardinality

There is no limit, and nothing accumulates distinct request ids.

The value is never used as a map key anywhere in the server. It is only ever a value in two maps
that are keyed by header name and scoped to a single request: `ThreadContext`'s `requestHeaders`,
held in a thread local for the life of the request, and `Task.headers` on the task object. Tasks live
in `TaskManager.tasks` and `cancellableTasks`, keyed by task id, and `unregister()` removes the entry
on completion. Retention is bounded by in-flight tasks, not by how many distinct ids have been seen.
The remaining uses are validation, the response echo, and the slow log line, none of which store
anything.

Measured with a controlled A/B on a 512 MB heap: 50,000 writes with 50,000 distinct 100-character
ids against 50,000 writes reusing one id, forcing a GC between runs. Retained heap grew the same
either way, and swapping the run order showed the growth followed the second run rather than the
distinct ids, so it was index size. After 100,000 writes, 2 tasks were retained.

So a high-cardinality id costs per-request churn, roughly two copies of the string freed when the
request completes, not retained heap. The one dimension that scales with id length is the wire:
`ThreadContext` headers are serialised onto every transport request, so a long id is re-sent on each
coordinator-to-data-node hop. That grows with shard fan-out, not with the number of distinct values.
