# Vendored Elle 0.2.7

Source and tests are copied from [jepsen-io/elle v0.2.7](https://github.com/jepsen-io/elle/tree/d1606aa7cf65146104d06d6a173e6f6d197237f7),
commit `d1606aa7cf65146104d06d6a173e6f6d197237f7`.
The upstream license is retained in `LICENSE`.

This module uses the distinct local Maven coordinate
`org.clojars.pingcap/elle:0.2.7-pingcap.1`; it does not replace the official
`elle:0.2.7` artifact and does not require a separate artifact publication.
Install this module before the local Jepsen framework and TiDB adapter:

```sh
(cd elle && lein do clean, install)
(cd jepsen && lein do clean, install)
(cd tidb && lein do clean, uberjar)
```

Keep upstream imports and downstream modifications in separate commits so
future upgrades can identify the local changes directly.

## Downstream change

An explicit `:search-unrequested-anomalies? false` filters only BFS cycle
exemplar specifications using the existing reportable-anomaly implication
closure. Omitted, nil and true keep upstream behavior. Existence proofs,
noncycle checks, required search timeouts and result priority are unchanged.
This avoids potentially expensive diagnostics for anomaly types permitted by
the caller's consistency contract; extra exemplars and model-boundary details
may be less complete. This is an opt-in capacity change, not an upstream
correctness fix or a general time/memory bound.

Focused regressions:

```sh
cd elle
lein test elle.cycle-search-test elle.txn-test elle.bfs-test elle.consistency-model-test
```

When updating the upstream baseline, keep this opt-in patch separate and
recheck its implication closure against both TiDB consistency contracts.

The small `histories/si-without-g-single.edn` fixture is retained for the upstream
default suite. Large performance-only history fixtures are not vendored.
