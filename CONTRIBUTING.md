# Contributing

An independent rerun, a trace ordering case, or a correction to a study guide is a useful contribution. Run the commands below from the repository root.

## First check

With Python 3.10+ you can test the report reader against the published measurements. One test regenerates the 45-case timing table and checks it against the saved Markdown.

```sh
python3 -m unittest -v tests.selection.test_summarize
```

## Find a study

The five standalone commands at the root use only Python’s standard library. `benchmark.py`, `study.py` and `matched_queues.py` run SQL workloads, `reproduce.py` exports a SQL script and `summarize.py` reads saved results. Published `benchmark.py` runs, with and without MLflow’s ordering index, are saved for [PostgreSQL 16 on Linux](results/postgresql-16-linux.json) and [PostgreSQL 14 on macOS](results/postgresql-14-macos.json).

| Study area | Code | Example module |
| --- | --- | --- |
| Candidate selection and ordering | [bench/selection](bench/selection/) | `bench.selection.driver_study` |
| Concurrent ingestion and storage reuse | [bench/ingestion](bench/ingestion/) | `bench.ingestion.storage_reuse_study` |
| Archival passes and tag writes | [bench/archival](bench/archival/) | `bench.archival.drain_study` |
| Archive reads and recovery | [bench/reads](bench/reads/) | `bench.reads.batch_boundary_study` |

The [tests](tests/) follow the same layout. [bench/shared](bench/shared/) starts local PostgreSQL and S3 services and opens the MLflow store. SQL scripts live in [sql](sql/), and proposed MLflow patches live in [upstream](upstream/).

To update an older command, replace the study filename with `-m` and the dotted module name. Keep the same arguments. For example, the former `batch_boundary_study.py` command and its reader tests now run as follows.

```sh
.venv/bin/python -m bench.reads.batch_boundary_study --help
.venv/bin/python -m unittest tests.reads.test_boundary_readers
```

## Install PostgreSQL

On macOS with Homebrew, install PostgreSQL 16 and add its server tools to your current shell.

```sh
brew install postgresql@16
export PATH="$(brew --prefix postgresql@16)/bin:$PATH"
```

On Ubuntu 24.04, use the distribution packages.

```sh
sudo apt update
sudo apt install postgresql-16 postgresql-contrib
export PATH="/usr/lib/postgresql/16/bin:$PATH"
```

Run `initdb --version`, `pg_ctl --version`, and `psql --version` to check that all three use the intended PostgreSQL installation. Run the benchmarks as your normal, non-root user. They start a private temporary cluster and remove it on exit.

## Working on a query

[Queue fixtures](bench/selection/queues.py) build both layouts and derive the expected rows from committed tables. [Timing](bench/selection/timing.py) checks the rows in order before collecting plans. It discards one warm-up per strategy and rotates through all six orders for three strategies.

Start with the SQL strategy tests for changes to the queries in the reduced schema.

```sh
python3 -m unittest -v tests.selection.test_strategies
```

For changes to the MLflow finder or ingestion benchmarks, install the pinned driver dependencies. These studies exercise MLflow’s tracking store against tables created by its migrations. The full suite also uses PostgreSQL’s `pg_stat_statements` extension for the span-upsert tests.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-driver.txt
.venv/bin/python -m unittest -v
```

To check [retrieval export](results/retrieval/export.md), run the same focused
suite as the PostgreSQL workflow. This includes an instrumented retriever
using the local HTTP tracing endpoint.

```sh
MLFLOW_ENABLE_TELEMETRY=false .venv/bin/python -m unittest -v \
  tests.reads.test_retrieval_roundtrip tests.reads.test_export_retrieval \
  tests.reads.test_export_study tests.reads.test_export_candidates \
  tests.reads.test_live_study tests.reads.test_paired_rerank \
  tests.ingestion.test_trace_creation_race
```

## Sharing a result

- **Report an observation.** Include the command, PostgreSQL and Python versions, workload settings, and result JSON. For a comparison, run both queries on the same fixture and identify what the timing includes. [Open an issue](https://github.com/kenchengkc/mlflow-trace-archive-bench/issues/new)
- **Change a query.** Include a small test with the expected trace IDs in order. A timestamp tie at the last place in a batch can expose a bug that a row-count check would miss. In the pull request, explain the change and list the checks you ran. [Ordering tests](tests/selection/test_strategies.py) · [Pull requests](https://github.com/kenchengkc/mlflow-trace-archive-bench/pulls)

The study guides give the exact commands for each published workload. [SQL strategies](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/strategy-study/#replay) · [MLflow finder](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/finder/#reproduce-these-studies) · [Trace ingestion](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/ingestion/#reproduce-the-studies) · [Archive reads](https://kenchengkc.github.io/mlflow-trace-archive-bench/guides/archive-read-outcomes/#reproduce)

For a new experiment, start with an upstream report or an unexplained measurement. Change one workload property and publish the smallest case that reproduces the effect. The [experiment history](https://github.com/kenchengkc/mlflow-trace-archive-bench/blob/81ac187d4baf75b668cd6f2dd9adc10332f57891/ROADMAP.md) traces the first 44 studies from [slow candidate selection](https://github.com/mlflow/mlflow/issues/24895) to ingestion under CPU contention.

## Preview the study guides

Each guide is Markdown in a study directory under `results/`. GitHub Pages rebuilds the guides and their page outlines when a change reaches `main`. To add a page, list its file name in [docs/guides.mjs](docs/guides.mjs) and link it in [docs/layout.html](docs/layout.html).

Keep section titles stable because other sites link to them. If a section moves to another page, leave `<a id="old-title"></a>[Old title](new-page.md#old-title)` on the original page. The site forwards the old link, and `docs/check-site.mjs` fails if a published anchor stops working. The overview reads its numbers and queue maps from the saved reports in `results/` when the site is built.

To preview the site locally, use Node.js 24 and Python 3.

```sh
npm ci --prefix docs
npm run build --prefix docs
node docs/check-site.mjs
python3 -m http.server --directory _site 8000
```

Open [the local site](http://localhost:8000/) and select a guide from the sidebar.
