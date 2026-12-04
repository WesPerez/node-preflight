# node-preflight

One async Rust method, `node_preflight::collect`, for building a latency-ranked
pool of usable nodes. Applications pass the complete candidate list and target
URL list; the package has no Resin, account, credential or HTTP dependency.

Defaults: 64 nodes per batch, a pool of 10, at most 10 batches including the
first, and 10 seconds of anonymous work per batch. All are configurable through
`Options`. Internal retries mean **new batches of distinct input candidates**,
not ten repeated requests to a failed node. With 2, 5 and 3 successes across
three batches, the method stops after 192 probes and returns 10 successes sorted
by measured latency. Finish the current batch before selecting the fastest 10.
Exhaustion returns a partial pool with all failure evidence.
Applications can pass ordered `batch_boundaries` so each source's final partial
batch finishes before any candidate from the next source starts. These share
the same total batch/deadline budget; passing nodes are still sorted by latency.

The application supplies one batch adapter. It must check every supplied URL,
confirm the node's route, measure anonymous latency, and confirm temporary lease
cleanup before marking a node usable. The batch deadline bounds all network work, including cleanup. Adapters use
`Batch::probe_deadline()` to reserve cleanup time inside that same budget.
Unconfirmed cleanup stays in the application journal for its existing reconciler.
The collector never cancels a lease-owning adapter on timeout. On caller
cancellation or process exit the application's durable reconciler remains
responsible for cleanup. `Observation::stop` lets the application stop on site
denial or Retry-After without losing evidence or publishing a mixed batch pool.

The application reads Resin's catalog, filters duplicate nodes and physical
exits, adopts the selected candidate with its existing compare-and-swap lease
protocol, verifies the resulting route, and executes its business flow. Outer
business retries, credentials and unknown-write reconciliation stay outside
this package. Pin the Git dependency to the exact reviewed revision.

Tests run on GitHub-hosted Actions. No production endpoints are used.
