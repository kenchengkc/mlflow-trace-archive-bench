# Batching spans

**At 48 steps per trace, requests that packed eight spans from four traces made stock MLflow return 4.41 times as much earlier span content as requests with eight spans from one trace.** With one-second bursts and a 50 ms deadline, a hybrid batcher that fills requests from one trace first sent 28.5% fewer requests than strict per-trace batching. When we raised the load, batches that mixed traces fell behind first on both Linux and macOS. [All ingestion studies](README.md)

## Concurrent OTLP ingestion

**How many traces share a request matters, even at the same batch size.** At 48 steps, packing eight spans from four traces made stock MLflow return **4.41×** as much earlier span content as packing eight from one trace. Each timed replay sent 196 requests with a total of 154,563,736 bytes of protobuf data.

For an OpenTelemetry Protocol (OTLP) replay like the one reported in [MLflow #27044](https://github.com/mlflow/mlflow/issues/27044#issuecomment-7709463490), record both **spans per request** and **distinct traces per request**. The Linux results below show why the first number alone can hide repeated reads.

[![Linux throughput and 95th-percentile HTTP request time for stock MLflow and usage summaries at 16, 32 and 48 steps. Grouping spans from one trace improved throughput in all six comparisons.](otlp-mix.png)](otlp-mix.png)

### What changed at 48 steps

Timings and throughput are medians across six rounds. In each round, 95% of requests finished within the reported 95th percentile (p95). Earlier data counts the text returned for recomputation in a separate single-client replay on each host.

| Traces per batch | Reader | Earlier MiB per client | Linux spans/s | Linux p95 (ms) | macOS spans/s | macOS p95 (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Stock | 131.73 | 205.9 | 276.1 | 889.4 | 63.5 |
| 1 | Summaries | 0.24 | 238.4 | 222.8 | 1,089.0 | 46.0 |
| 4 | Stock | 580.49 | 120.4 | 540.5 | 462.7 | 139.4 |
| 4 | Summaries | 1.01 | 194.4 | 261.8 | 868.6 | 53.8 |

One client made 44 recomputation queries over 2,112 earlier rows with grouped requests. Mixing four traces increased that to 47 queries over 9,024 earlier rows. The [summary prototype](growing-traces.md#recomputing-usage-without-full-span-reads) reduced the bytes per row and kept the same row counts. With mixed requests it increased throughput and lowered p95 in all six pairs on both hosts at 32 and 48 steps.

Stock MLflow with grouped requests had higher median throughput than the prototype with mixed requests at every tested length. A collector may have to wait for more spans from one trace to group them. This replay starts with prepared requests and excludes that wait.

### Replay the HTTP workload

Four clients each sent four independent traces through [MLflow 3.18.0’s OTLP handler](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/server/otel_api.py#L110-L317) on a local FastAPI server. Each client waited for its response before sending again. Each eight-span request contained either four model and tool pairs from one trace or one pair from each of four traces. Each client finished with one request containing all four roots. The study used one server process and separate PostgreSQL databases for stock and prototype writes.

We alternated which reader ran first. Throughput counts spans from the first send through the last response. Each round’s p95 includes the final root requests. Across both hosts, all 149,760 timed spans in 19,008 HTTP requests matched the original traces, including exact token and cost totals. [Linux measurements](../otlp-mix/linux.json.gz) · [macOS measurements](../otlp-mix/macos.json.gz) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50472729546/job/155737273057) · [Workload](../../bench/ingestion/otlp_mix.py)

After [setup](README.md#reproduce-the-studies), check the four combinations of packing and reader.

```sh
.venv/bin/python -m bench.ingestion.otlp_mix --steps 8 --rounds 2 --output otlp-mix-quick.json.gz
```

Expect four rows. Run the full study to measure longer traces.

```sh
.venv/bin/python -m bench.ingestion.otlp_mix --output otlp-mix.json.gz
```

Plot the full study with Matplotlib.

```sh
.venv/bin/python results/ingestion/plot_otlp_mix.py --input otlp-mix.json.gz --output otlp-mix.png
```

## Trace-aware batching with arrival delays

**Start with a shared queue for staggered arrivals.** With one-second bursts, a separate queue per trace sometimes reduced latency. Neither policy consistently improved throughput on both hosts. The [earlier HTTP comparison](#concurrent-otlp-ingestion) started with full requests ready to send. This study includes the time each span spent waiting for a batch.

Mixed batching uses one queue per client, in arrival order. Trace-aware batching keeps a queue for each trace. Both release a batch when it reaches eight spans or its oldest span reaches the time limit. Partial batches, including final roots, follow the same rule.

[![Stock MLflow arrival-to-acknowledgment p95 and spans per second on Linux and macOS. At a 750 ms limit with staggered arrivals, trace-aware p95 exceeded 750 ms on both hosts.](otlp-arrivals.png)](otlp-arrivals.png)

### What a 50 ms limit changed

Latency and throughput show **mixed → trace-aware** for stock MLflow 3.18.0. Values are medians of six paired rounds. The p95 is the time by which 95% of spans received an acknowledgment.

| Replay | p95 (ms) | Spans/s |
| --- | ---: | ---: |
| Staggered, Linux | 340 → 519 | 152.3 → 147.5 |
| Staggered, macOS | 94 → 100 | 156.0 → 156.0 |
| Bursts, Linux | 812 → 595 | 161.8 → 162.4 |
| Bursts, macOS | 406 → 371 | 166.2 → 167.6 |

- **Staggered arrivals.** Trace-aware batching lowered p95 in zero of six Linux pairs and three of six macOS pairs at 50 ms. The shared queue averaged 3.13 spans per request and the per-trace queues averaged 2.03. At 750 ms, the p95 time waiting to form a batch rose to 203 ms and 695 ms respectively. Trace-aware end-to-end p95 was higher in all six pairs on both hosts at that longer limit.
- **One-second bursts.** At 50 ms, trace-aware batching lowered p95 in five of six Linux pairs and three of six macOS pairs. Both time limits expired before the next burst. Switching from 50 to 750 ms left every batch’s membership unchanged. The shorter limit lowered stock p95 in at least five of six pairs for each policy on both hosts.

The [usage-summary prototype](otlp-arrivals-projected.png) also showed a cost to waiting. With staggered arrivals at 750 ms, per-trace queues raised Linux p95 from 276 to 757 ms and macOS p95 from 238 to 720 ms.

### Replay the arrival schedules

Four clients each replayed four 32-step traces on Linux (PostgreSQL 16.16) and macOS (14.19). The [synthetic schedules](../../bench/ingestion/arrival_plan.py) stagger model completions by 140–260 ms within each trace. Tool spans follow 5–45 ms later. The burst schedule groups the same events into one-second releases in completion order. The clock starts when a span reaches the batcher, excluding any earlier collection delay.

Each client kept one HTTP request in flight at a time. Arrivals stayed on schedule during slow writes. End-to-end latency includes buffering, waiting behind earlier requests, protobuf encoding and the local MLflow HTTP round trip. Throughput divides 1,040 spans by the time from first arrival to last acknowledgment. It measures completion at this offered load, including the final partial batches. We verified all 199,680 timed spans across 43,192 requests, plus exact token and cost totals for every trace.

After [setup](README.md#reproduce-the-studies), try two clients with a 50 ms wait.

```sh
.venv/bin/python -m bench.ingestion.otlp_arrivals --steps 4 --clients 2 --rounds 2 --wait-ms 50 --output otlp-arrivals-quick.json.gz
```

Expect eight rows. Run the full sweep to compare wait times.

```sh
.venv/bin/python -m bench.ingestion.otlp_arrivals --output otlp-arrivals.json.gz
```

Plot the published runs with Matplotlib. Add `--reader projected` for the prototype.

```sh
.venv/bin/python results/ingestion/plot_otlp_arrivals.py --linux results/otlp-arrivals/linux.json.gz --macos results/otlp-arrivals/macos.json.gz --output otlp-arrivals.png
```

[Linux timings](../otlp-arrivals/linux.json.gz) · [macOS timings](../otlp-arrivals/macos.json.gz) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50515029511/job/155867496810) · [Replay and timing code](../../bench/ingestion/otlp_arrivals.py)

## Hybrid batching at the deadline

**For one-second bursts with a 50 ms deadline, hybrid batching cut requests by 28.5% versus trace-aware batching and lowered p95 versus mixed batching on both hosts running stock MLflow.** Hybrid kept all 584 full single-trace batches and combined the leftovers. Across six rounds per host, the clients sent 848 requests with hybrid or mixed batching and 1,186 with trace-aware batching.

The [hybrid batcher](../../bench/ingestion/arrival_plan.py) sends eight spans from one trace as soon as they arrive. When the oldest span reaches its deadline, the batcher takes that trace’s queued spans first and fills spare slots from other traces, oldest queue first. Spans left behind keep their original deadlines.

[![Stock MLflow p95 latency and throughput for mixed, trace-aware and hybrid batches on Linux and macOS at 50 and 750 ms.](otlp-hybrid.png)](otlp-hybrid.png)

### When mixing helped

For those bursts, hybrid lowered p95 versus mixed in six of six Linux rounds and five of six macOS rounds. It beat trace-aware p95 in two of six on Linux and four of six on macOS. The table shows medians across the six rounds.

| Host and policy | p95 (ms) | Spans/s |
| --- | ---: | ---: |
| Linux mixed | 1,182.7 | 148.0 |
| Linux trace-aware | 804.1 | 157.5 |
| Linux hybrid | 845.1 | 158.6 |
| macOS mixed | 410.9 | 167.7 |
| macOS trace-aware | 324.7 | 167.5 |
| macOS hybrid | 307.5 | 167.6 |

On Linux, the p95 wait behind earlier requests fell from 932 ms with mixed batching to 623 ms with hybrid. Raising the deadline to 750 ms left batch membership unchanged and delayed partial requests. Hybrid end-to-end p95 rose to 1,082.5 ms on Linux and 867.6 ms on macOS.

**Staggered arrivals** gave a different result. At 50 ms, no trace filled a batch. Hybrid and mixed grouped the same spans in all 1,996 requests and differed in scheduled release time only eight times. Hybrid had lower p95 in three of six pairs on each host. We kept every trial, including a macOS hybrid run with a 7.93 s p95 after all four clients experienced long HTTP waits.

With staggered arrivals at 750 ms, hybrid had the highest median throughput on both hosts. The last batch was ready earlier, at a median 7.02 s versus 7.20 s for mixed and 7.36 s for trace-aware. Individual spans could still wait longer. On macOS, hybrid p95 was 718.5 ms versus 251.9 ms for mixed.

### Replay all three policies

We tested all six policy orders with the [same synthetic arrivals and four HTTP clients](#replay-the-arrival-schedules). The charts show medians of six rounds for stock MLflow 3.18.0 and the [usage-summary prototype](otlp-hybrid-projected.png). Latency runs from scheduled arrival through HTTP acknowledgment. Throughput includes the final flush and measures completion at this arrival rate. The replay precomputes batch membership, excluding scheduling CPU time.

Across both hosts, we verified full readback of **299,520 timed spans** from 61,128 requests. All 4,608 traces matched the expected 8,576 tokens and exact cost of 0.5234375 per trace. We also checked each client’s per-trace span order and batch deadlines.

The first command runs the benchmark. The second plots the published runs. Add `--reader projected` to plot usage summaries.

```sh
.venv/bin/python -m bench.ingestion.otlp_arrivals --hybrid --output otlp-hybrid.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_otlp_arrivals.py --linux results/otlp-hybrid/linux.json.gz --macos results/otlp-hybrid/macos.json.gz --output otlp-hybrid.png
```

[Linux timings](../otlp-hybrid/linux.json.gz) · [macOS timings](../otlp-hybrid/macos.json.gz) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50517506016/job/155875253940) · [Replay and timing code](../../bench/ingestion/otlp_arrivals.py)

## OTLP saturation under repeated bursts

**Mixed batching fell behind first on both runners.** At 320 incoming spans/s on Linux, the mixed queue grew by 636 spans. The hybrid queue grew by two. On macOS, both sweeps put mixed batching into sustained overload at 480 spans/s. The ranking of trace-aware and hybrid batching changed on the repeat.

Each cell shows the previous tested rate → the first rate with sustained overload, in spans/s. These are workload-specific observations. A queue can grow below the threshold.

| Policy | Linux | macOS | macOS repeat |
| --- | ---: | ---: | ---: |
| Mixed | 260 → 320 | 400 → 480 | 400 → 480 |
| Trace-aware | 320 → 400 | 560 → 680 | 480 → 560 |
| Hybrid | 320 → 400 | 480 → 560 | 680 → 840 |

[![Latency, delivered spans per second and queue growth across the two full sweeps. Mixed batching reached sustained overload first on Linux and macOS.](otlp-saturation.png)](otlp-saturation.png)

### Compare at the same arrival rate

The table shows medians of three paired rounds from the full sweeps at **320 spans/s on Linux** and **480 spans/s on macOS**. Queue growth counts additional spans ready to send, excluding requests already in flight.

| Host and policy | p95 (ms) | Spans/s | Growth |
| --- | ---: | ---: | ---: |
| Linux mixed | 3,830 | 254.1 | +636 |
| Linux trace-aware | 1,401 | 305.0 | +138 |
| Linux hybrid | 816 | 319.4 | +2 |
| macOS mixed | 1,383 | 454.8 | +164 |
| macOS trace-aware | 391 | 480.0 | 0 |
| macOS hybrid | 416 | 472.8 | +15 |

We repeated the six highest macOS rates after a trace-aware trial at 560 spans/s recorded a 27.8 s p95. We kept it in the first sweep. At 560, one of three trace-aware trials met the overload rule initially and two of three did on the repeat. **Hybrid overloaded in all six trials at 560.** At 680, only one of three repeat trials qualified. That recovery moved the repeat’s sustained threshold to 840. Using 840 as a safe operating rate would miss the earlier backlog.

### Measure sustained overload

Four clients replayed the [same burst schedules](#hybrid-batching-at-the-deadline) through stock MLflow 3.18.0 with an eight-span cap and a 50 ms deadline. Each trial ran four cycles. Each cycle introduced 16 new 32-step traces, with 1,040 spans split across seven bursts. Shortening the gaps raised the offered rate from 100 to 1,040 spans/s without changing batch membership. Each rate started with a fresh PostgreSQL database. Policy order rotated across rounds.

Throughput counts spans acknowledged during cycles two through four, including any carried over from cycle one. Latency runs from scheduled arrival to HTTP acknowledgment for all 3,120 spans arriving in the measurement window, including late responses. We sampled the client queues just before each cycle ended.

A trial qualified if fewer than 2,964 spans were acknowledged in the window (95% of arrivals) and the queue grew both overall and in at least two of three intervals. Sustained overload required at least two of three trials to qualify at that rate and every higher tested rate. All three Linux trials qualified at each policy’s threshold. On macOS, two of three qualified for mixed and trace-aware and three of three for hybrid in both sweeps.

Across 270 trials, we verified **1,123,200 spans** from 173,280 requests, including the first cycles. All 17,280 traces preserved span order on export, matched full readback and returned exactly 8,576 tokens and 0.5234375 in model cost.

Check one rate on each host.

```sh
.venv/bin/python -m bench.ingestion.otlp_saturation --steps 4 --rates 400 --output otlp-saturation-quick.json.gz
```

Expect three rows at 400 spans per second. Run the full sweep below or add `--rates 400 480 560 680 840 1040` for the repeat.

```sh
.venv/bin/python -m bench.ingestion.otlp_saturation --output otlp-saturation.json.gz
```

Plot the published full sweeps with Matplotlib.

```sh
.venv/bin/python results/ingestion/plot_otlp_saturation.py --linux results/otlp-saturation/linux.json.gz --macos results/otlp-saturation/macos.json.gz --output otlp-saturation.png
```

[Linux timings](../otlp-saturation/linux.json.gz) · [macOS timings](../otlp-saturation/macos.json.gz) · [macOS repeat](../otlp-saturation/macos-repeat.json.gz) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50520773218/job/155885404961) · [Sweep and threshold code](../../bench/ingestion/otlp_saturation.py)
