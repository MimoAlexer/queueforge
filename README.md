# Queueforge

Replay a fixed stream of jobs on a single processor. Compare a global FIFO queue with round-robin service across tenants. No crates, runtime services, network access or GPU required.

## Reproduce

From the extracted queueforge directory with Rust and Cargo (tested on Linux x86-64 with Rust 1.85.0) and a native linker, run

```sh
cargo build --offline --locked --release
target/release/queueforge traces/starvation.csv --window 12
target/release/queueforge traces/bursty.csv --quantum 2
target/release/queueforge - --window 12 --json < traces/starvation.csv > report.json
cmp report.json examples/starvation.json
cargo test --offline --locked
python3 tests/oracle.py
```

The last command optionally uses Python 3.9+ standard library to compare the release binary against a tick-by-tick model on 250 seeded cases and check eight malformed or oversized workloads. Run without Python optimization so assertions are enabled. Cargo integration tests execute the CLI, including byte-for-byte repeatability. Each simulation also checks service conservation, idle plus busy time, completion bounds, summed wait against the area under the waiting queue, and agreement between policies on end time and busy time before the cutoff.

## Read a comparison

```
5 jobs | fair quantum 1 | times in ticks
Policy       Busy    End     Util    P50    P95    P99    Max  Max resp     Jain
fifo          131    131  100.00%    120    122    122    122       122   0.3333
  Service before tick 12: backup=0, batch=12, interactive=0
fair          131    131  100.00%      9    111    111    111       111   0.9600
  Service before tick 12: backup=3, batch=5, interactive=4
```

In this finite starvation example, FIFO leaves two tenants unserved through tick 12. The interactive job ping first runs at tick 120 under FIFO and tick 1 under fair-share. Even with fair-share, the second batch job must wait behind its sibling. All jobs eventually finish. The bursty example shows a tradeoff at quantum 2. Median wait falls from 9 to 7 ticks while P95 rises from 14 to 15. Both policies idle for 11 ticks.

## Input and decisions

Pass a CSV path or `-` for stdin. Use the exact header below, no quoted fields, one row per job. Blank body lines are ignored. Surrounding field whitespace is trimmed.

```csv
id,tenant,arrival,service
j1,green,0,4
j2,blue,2,1
```

IDs must be unique. IDs and tenant names use ASCII letters, digits, underscore, dot or hyphen. Arrival and service use unsigned 64-bit integer ticks. Service must be positive. Arrival ties follow input order. Invalid input or arguments exit with status 2 and diagnostics on stderr.

* FIFO runs each job to completion in arrival order.
* Fair-share gives each active tenant one turn per rotation. Its oldest job runs for up to `--quantum N` ticks (default 1). Finishing early ends the turn. Any remaining job stays at the head of its tenant queue until complete. New tenants arriving during a slice or exactly at its end join the tail before the current tenant rotates back in. A tenant has at most one position. Short jobs can leave part of a turn unused, so equal turns need not deliver equal service.
* Both skip idle gaps and drain the full trace. No random decisions, wall clock, context-switch costs, parallelism, dependencies or I/O blocking. The model measures scheduling effects and cannot predict production throughput.

## Output contract

`--json` writes one version 1 object containing quantum and reports ordered fifo, fair. Each report includes jobs in stable arrival order, tenant service counts within the measurement window and aggregate metrics. See examples/starvation.json. Integer fields can exceed the exact range of JavaScript Number.

* busy counts processor ticks. end is final completion time. utilization is busy/end from tick zero, including initial idle time. slices counts dispatches.
* response = first start − arrival. wait = finish − arrival − service, including pauses. max_response and wait summaries cover all jobs. Percentiles use nearest rank, rounding p × count up with 1-based indexing.
* `--window END` sets an absolute exclusive cutoff after the first arrival and at most the final completion. Default is halfway between those times rounded up. Only service_by_tenant and jain use this cutoff. A slice crossing it contributes only the earlier portion.
* Jain’s index is (sum of service)² / (tenant count × sum of squared service), including zero service for tenants arriving before END. One means equal service. Demand and late arrivals affect this value. Compare identical windows and inspect individual counts. At final completion both policies necessarily serve identical totals.

The tool reads input and builds reports in memory. Latest arrival plus total service must fit u64. The simulation rejects more than ten million fair-share slices. Increase the quantum or split a large workload, bearing in mind either change can affect results.
