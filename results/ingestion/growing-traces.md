# Growing traces

**MLflow 3.18.0 reread 42.4 times the final span content when a 128-step agent trace arrived one span at a time.** Each new model span made it recompute token usage from the spans already stored. Sending eight spans per call cut those reads by 75.9%. A prototype that stores small usage summaries cut the data returned with one span per call by 99.93%. [All ingestion studies](README.md)

## Growing agent traces

**MLflow 3.18.0 reread 42.4 times the final span content size** when we sent a 128-step trace one span at a time. Batches of eight cut those reads by 75.9% and reduced median write time from 8.49 s to 3.14 s on Linux. On both runners, all 257 spans matched their inputs and the totals matched the expected 132,608 tokens and synthetic cost of 8.09375. [MLflow issue #27044](https://github.com/mlflow/mlflow/issues/27044)

![On PostgreSQL 16.16, earlier span content read per final byte grew from 10.4× at 32 steps to 42.4× at 128 steps. Batches of eight reduced the latter to 10.2×.](agent-reads.png)

Each step adds a model span with another 8 KiB of conversation history and a tool span. The agent root finishes last. The table shows the 128-step trace with 64.64 MiB of stored span content. Row and byte counts agreed on Linux (PostgreSQL 16.16) and macOS (14.19).

| Spans per call | Calls | Usage queries | Earlier rows | Earlier MiB | Current MiB | Linux | macOS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 257 | 127 | 16,256 | 2,739.05 | 64.57 | 8.49 s | 5.81 s |
| 8 | 33 | 31 | 3,968 | 660.84 | 64.55 | 3.14 s | 2.21 s |
| All | 1 | 0 | 0 | 0 | 0 | 2.23 s | 1.23 s |

[MLflow recomputes usage and cost](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L6195-L6238) after writing the incoming spans. PostgreSQL returns the current batch too, which MLflow skips in Python. The chart counts only earlier batches. With one span per call, each new model span reads two rows for every previous step. Doubling the steps from 64 to 128 quadrupled those rows and increased the bytes almost eightfold because the prompts also grew.

An untimed run checked each returned span ID and UTF-8 content length against PostgreSQL. These are logical content bytes. Network traffic and physical disk reads were outside the measurement. Timings are medians of three runs with the counters off, summing only `log_spans` calls in each run. Batching also reduces commits and delays visibility. To isolate a store optimization, compare it at the **same batch size**.

[Linux samples](../agent-reads/linux.json.gz) · [macOS samples](../agent-reads/macos.json.gz) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50465084292/job/155713224559) · [Measurement code](../../bench/ingestion/agent_reads_study.py)

### Mixed-version span updates

The [proposed per-span token columns](https://github.com/mlflow/mlflow/issues/27044#issuecomment-6798571047) let a reader skip the full payload when a flag says the row already has usage data. What happens if an older writer resends that span during a rolling upgrade?

We seeded a 10-token count and its flag in a disposable database. MLflow 3.18.0 rewrote the same span with 25 tokens and added a 5-token sibling. The old writer left the cached 10 and its flag intact. **Stock MLflow returned 30. A simulated reader that fell back to content only for missing flags returned 15.** Clearing the stale flag by hand restored 30 on both runners.

This test simulates two proposed fields. It exposes a risk for overlapping writer versions. A candidate fix should return 30 without manual intervention, including when a previously populated row changes. [Regression test](../../tests/ingestion/test_usage_upgrade.py) · [Linux snapshots](../agent-reads/usage-upgrade-linux.json) · [macOS snapshots](../agent-reads/usage-upgrade-macos.json)

### Reproduce the agent trace study

After [installing the driver and PostgreSQL tools](README.md#reproduce-the-studies), try this **quick check** from the repository root.

```sh
.venv/bin/python -m bench.ingestion.agent_reads_study \
  --steps 8 16 --rounds 1 \
  --growth-bytes 1024
```

Expect six rows, three each for 8 and 16 steps. At 16 steps, check the **Calls** column. The `single` row should show 33 calls and `whole` should show one. Timings vary by machine.

**Full study.** Measure 32, 64 and 128 steps and save the results.

```sh
.venv/bin/python -m bench.ingestion.agent_reads_study --output agent-reads.json.gz
```

**Mixed-version check.** Reproduce the stale token count separately.

```sh
.venv/bin/python -m bench.ingestion.usage_upgrade
```

**Optional plot.** Install Matplotlib once, then plot the full study’s results.

```sh
.venv/bin/python -m pip install matplotlib==3.11.2
```

```sh
.venv/bin/python results/ingestion/plot_agent_reads.py --input agent-reads.json.gz --output agent-reads.png
```

## Recomputing usage without full span reads

**The prototype reduced earlier span data returned by 99.93% at 128 steps.** With one span per call, 127 recomputation queries returned 1.83 MiB of summaries in place of 2,739.05 MiB of span content. The original 64.64 MiB trace stayed intact. [MLflow #27044](https://github.com/mlflow/mlflow/issues/27044)

![Median write times and earlier span data returned on Linux for the 128-step trace. Batches of eight reduced earlier data from 660.84 MiB to 458 KiB.](usage-projection.png)

The [PostgreSQL trigger](../../sql/usage_projection.sql) copies only token usage and cost into a small JSON summary whenever a writer inserts a span or replaces its content. The [prototype reader](../../bench/ingestion/usage_projection.py) still passes every live span ID and parent ID to MLflow’s aggregation code. That preserves the tree structure MLflow uses to avoid counting a parent and its children twice.

### Write time at 128 steps

| Spans per call | Linux stock | Linux prototype | macOS stock | macOS prototype |
| --- | ---: | ---: | ---: | ---: |
| 1 | 10.72 s | 4.15 s | 7.36 s | 2.46 s |
| 8 | 4.31 s | 3.11 s | 2.19 s | 1.56 s |
| All | 2.46 s | 2.55 s | 1.88 s | 2.11 s |

The prototype was faster in all six pairs on both hosts for batches of one and eight. **Sending the entire trace in one call was slower with the trigger**, by 3.5% on Linux and 12.2% on macOS. That case has no earlier spans to reread. The 257 summaries added 30,332 bytes of text. At 32 steps, batches of eight were 8.4% faster on Linux and 11.1% slower on macOS.

The table shows median time spent in MLflow 3.18.0’s `log_spans` calls. We replayed identical 32-, 64- and 128-step traces on Linux (PostgreSQL 16.16) and macOS (14.19). Only the prototype database had the trigger. Each reader went first in three of six paired rounds per batch size. Timings include commits and all trigger work. Each prototype recomputation also issues one timed `UPDATE` to fill missing summaries, even when no rows need updating. A separate run measured returned text bytes and checked every summary against the original attributes. Every run verified full span readback and the exact token and cost totals.

### Rolling upgrade check

In the disposable database, we installed the trigger before enabling the prototype reader. MLflow already locks each trace during recomputation. The reader fills missing summaries while it holds that lock.

1. Stock MLflow wrote a root and a 10-token span before installation.
2. The prototype added a 5-token sibling. It filled the two older rows and reported 15 tokens.
3. The stock writer replaced the 10-token span with a 25-token version.
4. The prototype retried the sibling and reported **30 tokens** from the updated 25 plus 5. No summaries needed backfilling on the retry.

[Integration tests](../../tests/ingestion/test_usage_projection.py) also cover changed costs, concurrent writers, rollback and retry, parent totals, cache token counts and archived span readback. If PostgreSQL cannot parse a payload, the summary retains the full text for MLflow’s parser. Those exceptional rows still incur full reads.

### Reproduce the comparison

With the [driver dependencies and PostgreSQL tools installed](README.md#reproduce-the-studies), run in the repository root. Both commands that write to PostgreSQL use disposable databases.

```sh
.venv/bin/python -m bench.ingestion.usage_upgrade --projected
```

```sh
.venv/bin/python -m bench.ingestion.agent_reads_study --compare-projection --rounds 6 --output usage-projection.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_usage_projection.py --input usage-projection.json.gz --output usage-projection.png
```

[Linux timings](../usage-projection/linux.json.gz) · [macOS timings](../usage-projection/macos.json.gz) · [Linux upgrade](../usage-projection/rolling-upgrade-linux.json) · [macOS upgrade](../usage-projection/rolling-upgrade-macos.json) · [Linux run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50467790043/job/155721741319)

## Usage summary crossover

**Two spans per call gave the earliest consistent speedup, at 16 steps.** Batches of eight needed 48 steps and batches of sixteen needed 80. Sending the whole trace in one call favored stock MLflow at every tested length on both runners. With a single call, the [summary trigger](#recomputing-usage-without-full-span-reads) adds work without avoiding any earlier reads.

For each batch size, we report the first step count where summaries won **at least five of six pairs** on that runner and at every longer length tested. The last column shows median paired time saved on Linux and macOS, respectively, at the first length that qualified on both. These thresholds apply to the tested lengths with prompts growing by 8 KiB per step.

| Batch | Linux | macOS | Both | Saved (%) |
| --- | ---: | ---: | ---: | ---: |
| 1 | 24 | 32 | 32 | 8.8 / 18.3 |
| 2 | 16 | 16 | 16 | 5.4 / 4.6 |
| 4 | 16 | 32 | 32 | 10.0 / 11.3 |
| 8 | 32 | 48 | 48 | 9.3 / 5.0 |
| 16 | 40 | 80 | 80 | 10.2 / 1.3 |
| All | None | None | None | — |

[![Median paired savings by step count and batch size on Linux and macOS. Positive values favor summaries. With 128 steps, two-span batches saved 56% on Linux and 68% on macOS.](usage-crossover.png)](usage-crossover.png)

Each step pairs one model span with one tool span. At 16 steps, sending those together cut calls from 33 to 17. Both schedules still triggered 15 usage queries over the same 240 earlier rows. The prototype won six of six two-span pairs on Linux and five on macOS. With one span per call it won just four on macOS.

**A consistent win can be small.** At 80 steps and 16 spans per call, the median paired saving on macOS was only 1.3%. At 128 steps it grew to 11.5%. The chart shows the median of `(stock − prototype) / stock` for each set of six pairs. Color shows how often the prototype was faster. [Open the full-size chart](usage-crossover.png)

### Reproduce the crossover

Each runner used MLflow 3.18.0 and a fresh PostgreSQL cluster per length, with separate stock and prototype databases. Each batch size occupied every position once. The readers alternated going first. We timed only `log_spans`, then verified every span and the exact token and cost totals on all 2,016 timed trace writes. Another 336 untimed writes checked totals after every batch and measured the returned data.

After [setup](README.md#reproduce-the-studies), check two trace lengths.

```sh
.venv/bin/python -m bench.ingestion.usage_crossover --steps 4 8 --output usage-crossover-quick.json.gz
```

Expect 12 rows across the two lengths. To measure the full range, run the following command.

```sh
.venv/bin/python -m bench.ingestion.usage_crossover --output usage-crossover.json.gz
```

Analyze or plot the published measurements independently.

```sh
python3 -m bench.ingestion.usage_crossover --compare results/usage-crossover/linux.json.gz results/usage-crossover/macos.json.gz
```

```sh
.venv/bin/python results/ingestion/plot_usage_crossover.py --linux results/usage-crossover/linux.json.gz --macos results/usage-crossover/macos.json.gz --output usage-crossover.png
```

[Linux · PostgreSQL 16.16](../usage-crossover/linux.json.gz) · [macOS · PostgreSQL 14.19](../usage-crossover/macos.json.gz) · [Linux benchmark](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/50470435012/job/155730049027) · [Crossover calculation](../../bench/ingestion/usage_crossover.py)
