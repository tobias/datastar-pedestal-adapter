# datastar-pedestal-adapter

This provides a [SSE Datastar adapter](https://github.com/starfederation/datastar-clojure/blob/main/doc/implementing-adapters.md) that uses [Pedestal's](https://github.com/pedestal/pedestal) [SSE abstractions](https://pedestal.io/pedestal/0.8/reference/server-sent-events.html). This allows using Datastar with Pedestal on Jetty. 

Note that since it only uses the Pedestal SSE abstractions, it can only support a basic write profile, and doesn't support compression or buffered writes at this time.

## Usage

Add a dependency on:

```
org.tcrawley/datastar-pedestal-adapter {:mvn/version "<version>"}
```

See the [test](test/org/tcrawley/datastar_pedestal_adapter_test.clj) for usage.

## License

Copyright © 2026 Tobias Crawley

See [LICENSE.txt](LICENSE.txt).
