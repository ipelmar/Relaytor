# Interactive performance measurements

Measured on 2027-01-01, Linux amd64, AMD Ryzen 9 3900X, Go benchmark concurrency 8. The baseline is commit `e077a07`. These are local measurements, not Internet or anonymity-network capacity claims.

| Component | Before | After | Result |
|---|---:|---:|---:|
| Encode 64-byte session frame | 281 ns | 68.7 ns | 4.1× faster |
| Encode 256-byte session frame | 424 ns | 191 ns | 2.2× faster |
| Heap increase for 100 idle endpoint sessions, three paths each | 2,815,440 bytes | 1,272,064 bytes | 55% lower |
| Heap increase for 100 idle endpoint sessions, one path each | 994,576 bytes | 480,376 bytes | 52% lower |

Values are medians of three runs. Encoder results compare the prior reusable standard JSON encoder with the specialized encoder using identical frame contents. Both allocate zero bytes per warmed-up frame. Idle heap results compare separate test checkouts with identical `net.Pipe` fixtures and race detection enabled. Goroutine counts remain unchanged: two per path endpoint in this fixture.

Large-transfer throughput remained in roughly the same range. Faster frame encoding alone does not make messages cross the network four times faster: circuit latency, disk persistence, available bandwidth and peer load still dominate many workloads.

The tests exclude native Bettor allocations and real circuits. Bettor separately shares immutable RandomX seed caches between VMs, reducing the two-worker same-seed cache allocation from approximately 512 MiB to 256 MiB. Different seeds still require separate caches, and VM scratchpads and node memory are additional.

## Reproduce

```sh
./scripts/benchmark.sh -benchtime=1s -count=3
./scripts/test.sh -run '^TestIdleSessionResources$' -v -count=3
./scripts/test.sh
```

The full suite covers 100 concurrent transfers with path failures, slow-reader backpressure, lost acknowledgements, and a live path that silently drops acknowledgements while a prepared fallback remains usable. No claim of zero packet loss or zero delay is made.
