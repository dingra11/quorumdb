# Engineering validation protocol

1. Record commit, OS, CPU, memory, runtime version, configuration and exact commands.
2. Run automated tests before each experiment. Keep raw results in a separate results directory.
3. Warm up, run at least five repetitions, record median and tail measurements and report sample count. Compare only identical workloads and hardware. Never report hypothetical results as measured.
4. Exercise normal operation, invalid input, saturation, loss of a dependency and recovery. Record observed behavior and counterexamples, not only successful cases.
5. Capture screenshots of real dashboard state. Describe trust boundaries and known limitations in the README before publishing.

Measure acknowledged writes/second and p50/p95/p99 write latency at 1, 4, 16 concurrent clients; report timeout/unknown outcomes separately. Compare single node versus three nodes. Kill leader while writing, check committed keys after re-election. Test restart, asymmetric partitions, divergent uncommitted suffixes. A local snapshot check is not a linearizability proof.
