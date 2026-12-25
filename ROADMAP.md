# Contribution roadmap

MLflow added an index so PostgreSQL can read traces in archival order. On our million-trace fixture, the indexed query selected 100 traces in 1.24 ms on a fresh queue and 1,315.50 ms after the oldest 95% of eligible traces were archived. Those are median database planning and execution times. The candidate finder still has the same implementation at the November 25, 2026 upstream revision. [Index change](https://github.com/mlflow/mlflow/pull/24976) · [Measurements](results/strategy-study/) · [Pinned MLflow finder](https://github.com/mlflow/mlflow/blob/dc89dad0dd603499fd71304c838e62ffbc14dfb9/mlflow/store/tracking/sqlalchemy_store.py#L7271-L7350)

Completed work includes index comparisons on PostgreSQL 14 and 16, a 45-case study at 100,000 traces, two million-trace cases and a standalone SQL reproducer. [Index comparison](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45566898505) · [Study matrix](results/strategy-study/matrix.md) · [SQL reproducer](results/strategy-study/late-queue.sql)

## 1. Same archive percentage, different queue

**Completed.** The 100,000-trace comparison matched archived counts by experiment and span count. Both layouts left 3,620 eligible traces. Scattering the archived traces moved the 100th eligible trace from header 85,489 to header 2,422 and made the global query the fastest of the three on PostgreSQL 16.16. Run `python3 matched_queues.py` to rebuild both queues and check the ordered results. [Matched-queue findings](results/strategy-study/README.md#two-queues-with-95-archived) · [Saved plans](results/strategy-study/matched-queues.json.gz)

## 2. Reproduce the result through MLflow

**Completed.** The MLflow 3.18.0 finder reproduced all three ordered batches on migrated PostgreSQL databases. The oldest-first queue still took the longest. A different tag-index order changed the fresh-queue plan. The driver runner now provides a baseline for testing the two-step query below. [Driver results](results/finder/README.md#through-mlflows-database-driver) · [Benchmark code](bench/selection/driver_study.py)

## 3. Run the expensive query only when needed

**Completed.** Sending the fallback separately reduced the fresh million-trace median from 14.79 ms to 1.40 ms. Both reads preserved their original snapshot across a concurrent commit. The oldest-first queue benefited from the full eligibility scan, while MLflow’s finder was 5.1× faster than the two-step selector on the scattered queue at the same archive percentage. The evidence supports contributing the contrasting benchmark cases and keeping the selector experimental. [Driver measurements](results/finder/README.md#deferring-the-fallback) · [Concurrency test](tests/selection/test_two_step.py)

## 4. Cross the experiment chunk boundary

**Completed.** With 1,000 selected experiments, one query supplied the entire 100-trace batch. Adding experiment 1,001 made MLflow fetch 100 candidates from each of two queries. On a fixture with tied timestamps across the boundary, 50 rows from each query survived the merge. Swapping the tied experiments between chunks preserved the exact order. [Measurements](results/finder/README.md#from-1000-to-1001-experiments) · [Boundary test](tests/selection/test_chunk_study.py)

## 5. Select candidates while ingesting traces

**Completed.** The concurrent chunk study measures both sides of the workload against finder-only and writer-only controls. A forced between-query commit also exercises the case where a new trace already meets the archival cutoff. [Latency and throughput](results/ingestion/README.md#selection-during-trace-ingestion) · [Live ordering test](tests/ingestion/test_chunk_ingest.py)

## 6. Vary incoming span size at a fixed trace count

**Completed.** Adding 64 KiB to each incoming span reduced concurrent ingestion throughput by about 25% on both sides of the experiment chunk boundary. The finder returned the same ordered batches at every payload size. [Measurements](results/ingestion/README.md#larger-incoming-spans) · [Benchmark code](bench/ingestion/payload_study.py)

## 7. Drain the queue three traces at a time

**Completed.** Seven 92-trace queues verified timestamp ties across passes and read back every archived span. Within database finalization, 24 SQL executions took a combined 2.38 ms per full pass and three commits took 0.35 ms. Follow-up studies measured 2.71 ms in session handling and 1.20 ms building queries. Across 210 full passes, SQLAlchemy reused compiled SQL on 4,998 of 5,040 lookups. [Driver timings](results/finder/README.md#inside-database-finalization) · [Session and object timings](results/finder/README.md#fetching-rows-building-objects-and-managing-sessions) · [Query timings and reproducer](results/finder/README.md#building-compiling-and-dispatching-queries)

## 8. Reduce database calls during finalization

**[Submitted for upstream review](https://github.com/mlflow/mlflow/pull/28241).** Filtering tag reads first helped on both runners at 50 extra tags per trace. Changing the writes gave a benefit even on default tags. MLflow’s existing upsert helper published both archival tags in one statement per trace, reducing full passes from 41 SQL statements to 35. All four PostgreSQL runners measured lower paired latency on both workloads. The patch passed rollback, readback, and concurrent-writer checks. [Tag-count crossover](results/finder/README.md#crossover-by-tag-count) · [Tag-write experiment](results/finder/README.md#writing-both-archival-tags-in-one-statement) · [Patch for MLflow](upstream/trace-archive-tag-upsert.patch)

## 9. Measure storage after archival

**Completed.** For two batches of 512 large spans, archiving the first batch before ordinary `VACUUM` reduced the final PostgreSQL tracking-table size from 72.06 to 38.25 MiB and wrote 32.09 MiB of archives. The next batch added about 35 MiB with either setting. The matched small-span runs ended only 24 KiB apart. [Measurement, chart and reproduction command](results/ingestion/README.md#storage-after-archival-and-vacuum)

## 10. Keep newer traces live during archival

**Completed.** In a four-cycle retention window, PostgreSQL reused the pages freed by archiving 64 KiB span payloads for the next batch. The span payload file stayed the same size while the retained traces and new arrivals remained readable. [Page counts, chart and reproduction command](results/ingestion/README.md#rolling-retention-with-live-traces)

## 11. Read archived spans through S3

**Completed.** The stock MLflow reader returned identical spans from PostgreSQL and a disk-backed S3-compatible archive on Linux and macOS. On Linux, the archived median was 7.03 ms for a small span and 8.07 ms with 64 KiB of extra text. Separate request counts confirmed one HTTP `HEAD` and one `GET` per diagnostic archive read. [Timings, chart and reproduction command](results/ingestion/README.md#reading-traces-from-postgresql-and-s3)

## 12. Remove the S3 archive metadata request

**Completed.** Streaming the archived protobuf through one GET saved about 23 ms per read on Linux with 20 ms of added delay per request. Both paths agreed on full reads, missing objects and restored objects. A follow-up tested the same reader across the multipart threshold. [Single-GET comparison](results/ingestion/README.md#reading-an-archived-trace-with-one-s3-get)

## 13. Interrupt S3 archive downloads

**Completed.** When the connection closed mid-download, stock MLflow retried automatically and returned the original span. The single-GET reader returned an empty span list and needed a second tracking-store call. We verified this for objects one byte below and above 8 MiB and at 12 MiB. [Request counts, latency and reproduction command](results/ingestion/README.md#interrupted-reads-across-the-s3-multipart-threshold)

## 14. Preserve checksum validation on a single-GET read

**Completed.** The prototype streams one full GET on the clean path and invokes MLflow’s managed downloader after a broken stream. We compared it with both stock SDK checksum settings and tested a changed span that still parsed. [Measured timings, corruption test and reproduction command](results/ingestion/README.md#recovering-a-single-get-with-checksum-validation)

## 15. Distinguish missing archives from failed reads

**Completed.** A deleted object and a checksum mismatch returned the same empty trace. A malformed protobuf failed the entire batch. We reproduced the distinction on a release and an upstream revision, then verified a warning-only patch against both healthy and failed reads. [Public API results and proposed patch](results/archive-read-outcomes/README.md)

## 16. Recover healthy traces from a failed batch

**Completed.** With one malformed archive among 32, both retry strategies recovered all 31 healthy traces in order. Splitting cut tracking requests from 33 to 11. When the malformed trace came last, splitting increased S3 downloads from 64 to 94 and took longer on both runners. [Recovery benchmark and chart](results/archive-read-outcomes/README.md#recovering-healthy-traces-from-a-failed-batch)

## 17. Measure the cost of Python client retries

**Completed.** One malformed archive in a group of 10 caused eight full downloads of the group before the Python SDK surfaced the error. Repairing the archive after the first failure let the next attempt return all 10 traces. [Request counts, retry timing and reproducer](results/archive-read-outcomes/README.md#what-the-python-client-retries)

## 18. Return healthy traces while damaged archives retry

**Completed.** The opt-in batch reader returned nine healthy traces on its first response and cut archive downloads from 80 to 17 at the same seven-retry budget. A repaired trace rejoined the page in order after a single additional download. [Partial results, timings and prototype](results/archive-read-outcomes/README.md#returning-healthy-traces-from-a-failed-batch)

## 19. Preserve successful batches across a search

**Completed.** Keeping successful batches recovered all ten healthy traces when the 11th failed. When the 10th failed, client-only recovery reread healthy archives 16 times. The per-trace server response avoided those repeats. [Boundary comparison and timings](results/archive-read-outcomes/README.md#recovering-across-the-10-trace-batch-boundary)

## 20. Measure repeated reads as an agent trace grows

**Completed.** At 128 steps, batches of eight reduced earlier span content fetched by 75.9% on both runners. A mixed-version test for [MLflow #27044](https://github.com/mlflow/mlflow/issues/27044) shows how a legacy writer can leave a proposed token column stale. [Measurements and regression case](results/ingestion/README.md#growing-agent-traces)

## 21. Keep usage totals correct across writer versions

**Completed.** PostgreSQL maintained a small per-span summary for both old and new writers. At 128 steps, one-span writes returned 99.93% fewer bytes from earlier spans. Whole-trace writes slowed down on both runners. The mixed-version replay retained the correct 30-token total after a retry. [Prototype and measurements](results/ingestion/README.md#recomputing-usage-without-full-span-reads)

## 22. Find when usage summaries save write time

**Completed.** Across 14 trace lengths, the first sustained win on both runners came at 16 steps with two spans per call. With 16 spans per call it took 80 steps. Stock MLflow kept the advantage for whole-trace writes. [Crossover table and paired timings](results/ingestion/README.md#usage-summary-crossover)

## 23. Measure concurrent OpenTelemetry ingestion

**Completed.** Packing eight spans from four traces instead of one increased earlier span content returned by 4.41× at 48 steps. Usage summaries reduced mixed-request latency on both hosts. [HTTP benchmark, read counts and reproduction commands](results/ingestion/README.md#concurrent-otlp-ingestion)

## 24. Include arrival and buffering delays

**Completed.** Trace-aware batching reduced p95 in five of six Linux pairs for one-second bursts at a 50 ms limit. With staggered arrivals and a 750 ms limit, the shared queue had lower p95 in every pair on both runners. [End-to-end timings, throughput and replay](results/ingestion/README.md#trace-aware-batching-with-arrival-delays)

## 25. Combine partial trace batches at the deadline

**Completed.** For one-second bursts with a 50 ms deadline, hybrid batching sent 28.5% fewer requests than trace-aware batching and lowered stock MLflow p95 versus mixed batching on both hosts. With staggered arrivals at the same deadline, hybrid and mixed grouped the same spans in every request. [Comparison, readback checks and replay](results/ingestion/README.md#hybrid-batching-at-the-deadline)

## 26. Find when batch queues stop keeping up

**Completed.** Mixed batching entered sustained overload first at 320 spans/s on Linux and 480 on macOS. At 320 spans/s on Linux, the hybrid queue grew by two spans while the mixed queue grew by 636. A repeat changed which trace grouping policy saturated last on macOS. [Rate sweeps, queue growth and readback](results/ingestion/README.md#otlp-saturation-under-repeated-bursts)

## 27. Explain the macOS hybrid batching reversal

**Completed.** None of 24 longer trials sustained overload. One queue at 560 spans/s grew to 3,513 spans and drained to 154 at the same rate. Database driver calls accounted for 81% of the slowdown across 81 matched requests. [Client, server and database timings](results/ingestion/README.md#why-the-hybrid-queue-grew-on-macos)

## 28. Identify slow database calls during hybrid ingestion

**Completed.** At both rates, one PostgreSQL writer growing the span data file blocked other writers. Of 43 slow fetches where PostgreSQL was waiting for client input, 41 overlapped a full Python garbage collection for most of the call. [Wait events, host activity and storage checks](results/ingestion/README.md#postgresql-waits-and-host-activity)

## 29. Trace disk bursts to checkpoint sync and background writes

**Completed.** Halving the write-ahead log limit moved disk bursts earlier at both rates. Slow span writers queued during 14 of 16 checkpoint completions. A separate file also revealed periodic writeback about every 30 seconds. [Checkpoint logs, per-process disk writes and page checks](results/ingestion/README.md#what-triggered-the-disk-writes-on-macos)

## 30. Identify the macOS writeback scheduler

**Completed.** The installed `launchd` has a 30-second sync timer. All nine cross-volume writebacks coincided with PID 1 CPU activity. Slow writers queued in three of five matched windows and none of the controls. [Timer evidence and two-filesystem replay](results/ingestion/README.md#who-schedules-the-30-second-writeback)

## 31. Match launchd sync calls to PostgreSQL extension waits

**Completed.** `fs_usage` confirmed that `launchd` called `sync()` during all nine writebacks. Eight calls fell inside ingestion. Slow writers queued during five of them and none of the eight controls. [Direct tracing at 560 and 680 spans/s](results/ingestion/README.md#direct-tracing-of-launchd-sync-calls)

## 32. Test whether a system-wide sync triggers stalls

**Completed.** Slow writers queued during 16 of 24 scheduled syncs and none of the matched control intervals. Median paired p95 latency in the next second rose by 99 ms at 560 spans/s and 26 ms at 680. [Timed syncs and matched controls](results/ingestion/README.md#timed-syncs-and-matched-controls)

## 33. Keep wait polling active during storage checks

**Completed.** With a dedicated storage worker, the median longest polling gap in the target second was about 6 ms at both rates. Of 346 polls completed during slow file queries and timed syncs, 307 saw an extension wait. [Sampling coverage and paired latency](results/ingestion/README.md#separate-storage-sampling-from-wait-polling)

## 34. Explain why extension waits and p95 diverged

**Completed.** At 680 spans/s, a different request set p95 in each paired trial. Client blocking moved with p95 in 10 of 12 pairs. In three pairs the span at the sync trial’s p95 slowed down even as p95 fell. [Per-request timing and database waits](results/ingestion/README.md#why-p95-rose-in-only-six-pairs)

## 35. Trace the requests behind the client backlog

**Completed.** At 680 spans/s, estimated PostgreSQL extension waits covered more than half the client delay in four sync trials. Full Python garbage collections overlapped most of the delay in two controls. During the longest delay, one request spent 126.7 ms closing database cursors. [Blocking requests by pair](results/ingestion/README.md#what-blocked-the-client-at-680-spans-per-second)

## 36. Separate PostgreSQL activity from Python pauses during cursor closes

**Completed.** At least 117.59 ms of the original 126.7 ms overlapped a system sync. The same request spent 0.226 ms closing cursors on replay. Individual timers distinguished a 161.6 ms close during Python garbage collection from a 95.7 ms pilot close while PostgreSQL was running `CLOSE`. [Cursor timings and backend activity](results/ingestion/README.md#what-delayed-cursor-closes)

## 37. Test whether a system sync stalls PostgreSQL CLOSE

**Completed.** At a 180 ms lead, all seven overlapping closes took 69–109 ms with utility tracking on. With tracking off for the target command, all nine overlaps finished within 0.043 ms. The difference between PostgreSQL active time and execution time makes the profiler setting important when interpreting slow closes. [Matched cursor experiment](results/ingestion/README.md#does-a-system-wide-sync-stall-close)

## 38. Isolate the query text write in pg_stat_statements

**Completed.** With utility tracking on, syncs overlapped ten closes with new cursor names (35–103 ms) and seven with reused names (7–19 µs). A separate replay caught both slow closes inside the call that writes new query text. [Cursor name comparison](results/ingestion/README.md#does-writing-new-query-text-stall-close)

## 39. Check whether utility tracking changes end-to-end ingestion

**Completed.** At 680 spans/s, enabling PostgreSQL utility tracking raised named cursor close p95 in 33 of 36 pairs. Span p95 rose in 18 pairs and fell in 18. Median paired throughput was unchanged. [Ingestion latency and cursor stalls](results/ingestion/README.md#does-utility-tracking-distort-ingestion-latency)

## 40. Explain the recovery at 680 spans/s

**Completed.** Mean request time exceeded the client budget in all 30 saturated trials and only one of the next 18. Host CPU use fell from 91% to 47% as the backlog drained. PostgreSQL reported fewer waits to send results in all 12 matched comparisons. [Trace the recovery](results/ingestion/README.md#why-did-both-tracking-settings-recover)

## 41. Test CPU contention under controlled load

**Completed.** Four CPU workers saturated hybrid ingestion in 12 of 12 trials at 680 spans/s. One of 12 matched controls saturated. The queue grew more in every loaded trial, and span p95 rose in 11 of 12 pairs. [CPU load comparison](results/ingestion/README.md#can-cpu-contention-cause-saturation)

## 42. Find the CPU saturation threshold

**Completed.** At 680 spans/s, two busy workers saturated two of three schedules with utility tracking on and off. Three workers saturated all six trials. A separate sweep saturated even at zero workers when the host was already busy. [CPU worker sweep](results/ingestion/README.md#how-many-cpu-workers-cause-saturation)

## 43. Explain the backlog at three CPU workers

**Completed.** At 680 spans/s, the four clients were busy at least 99.57% of the time. The server accounted for 92.2% of the average increase in request duration. All six pairs built larger queues while the share of polls with `ClientWrite` fell in four. [Request timing and queue growth](results/ingestion/README.md#why-did-the-backlog-grow-while-clientwrite-barely-changed)

## 44. Separate SQL driver time from PostgreSQL execution

**Completed.** We recorded 126,976 SQL calls by type at 680 spans/s. Across 11 types counted with utility tracking both on and off, the third worker added 3.64 ms of driver time per request. PostgreSQL execution increased by 0.81 ms, almost entirely in span upserts. [SQL calls and waits](results/ingestion/README.md#which-sql-calls-slowed-down-at-three-cpu-workers)

## What earns the next experiment

Start with an upstream report or an unexplained result, change one workload property, and publish the smallest case another contributor can replay. The original operator reported thousands of experiments and tens of gigabytes of span data. [Operator report](https://github.com/mlflow/mlflow/issues/24895)
