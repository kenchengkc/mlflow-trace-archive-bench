# Selection during writes

**Selection took about 16% longer and ingestion throughput fell about 13% when MLflow’s archival finder and a trace writer shared one PostgreSQL database.** The result held with 1,000 selected experiments, which use one candidate query, and with 1,001, which use two queries and merge the results. [Experiment chunk boundary](../finder/README.md#from-1000-to-1001-experiments) · [All ingestion studies](README.md)

## Selection during trace ingestion

A separate writer process committed one completed, single-span trace per call to MLflow’s `log_spans`, alternating between experiments 1,000 and 1,001. Incoming timestamps were newer than the archival cutoff. The expected oldest 100 traces therefore stayed fixed while the finder and writer used the same database. [Writer](../../bench/ingestion/chunk_ingest.py) · [MLflow ingestion path](https://github.com/mlflow/mlflow/blob/ba41106d110b67096384da12b6b85473457598db/mlflow/store/tracking/sqlalchemy_store.py#L5802-L5823)

The writer alone committed **126.95 traces/s**. Percentage changes use the finder-only and writer-only controls measured in this run.

| Selected experiments | Finder alone (ms) | Finder with writer (ms) | Writer with finder (traces/s) |
| ---: | ---: | ---: | ---: |
| 1,000 | 4.98 | 5.77 (+15.8%) | 110.20 (−13.2%) |
| 1,001 | 6.53 | 7.58 (+16.0%) | 110.56 (−12.9%) |

Five rounds rotated the workload order, each trial starting from a fresh copy of the 101,101-trace fixture. Finder latency is the median of the five per-trial transaction medians. For concurrent latency, only complete finder calls inside the writer’s measured interval counted. Throughput is the median of five rates, each measured over 512 committed traces. [Raw transaction intervals and write acknowledgments](../chunk-ingest.json.gz) · [PostgreSQL 16.16 run](https://github.com/kenchengkc/mlflow-trace-archive-bench/actions/runs/45740632341)

All **6,761 finder calls** in the mixed trials returned the same ordered 100 traces as the idle controls, including ties across the chunk boundary. A separate session verified the committed trace header and root span for all 7,680 measured writes.

An ordering test made two backdated traces eligible in **one commit between the two SELECTs**. The in-flight batch saw only the arrival in the unread chunk. The next finder call saw both. Each batch matched its expected timestamp and trace-ID order. PostgreSQL’s default read-committed isolation gives each SELECT its own snapshot. [Ordering test](../../tests/ingestion/test_chunk_ingest.py) · [PostgreSQL snapshot rules](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-READ-COMMITTED)

## Reproduce the measurements

After [installing the driver and PostgreSQL tools](README.md#reproduce-the-studies), compare the finder alone, the writer alone and both together.

```sh
.venv/bin/python -m bench.ingestion.chunk_ingest_study --output chunk-ingest.json.gz
```
