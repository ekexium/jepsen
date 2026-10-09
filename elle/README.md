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
