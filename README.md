# BFSI Lakehouse Migration Harness

Reference patterns translating core **Ab Initio** graph components into clean, deterministic **PySpark** equivalents for banking and financial services (BFSI) migrations.

## Core Pattern Matrix

| Ab Initio Pattern | PySpark Equivalent | Key BFSI / Migration Consideration |
|---|---|---|
| **Reformat** | `select()` + `coalesce()` / `when()` | Use `decimal(18,2)` instead of floating point for monetary values; keep projections in a single `select()` to avoid Catalyst plan bloat. |
| **Rollup** | `groupBy().agg()` + `min_by()` / `max_by()` | Use `min_by`/`max_by` (ordered by event timestamp) instead of bare `first()`/`last()` for deterministic outputs across shuffles. |
| **Join / Lookup** | `join()` + `broadcast()` + `left_anti` | Broadcast small reference tables (FX rates, branch codes) and deduplicate the lookup key first to prevent row fan-out; use `left_anti` for Ab Initio `unused` ports. |
| **Partition-by-Key** | `df.repartition(n, "key")` | Separates in-memory hash routing (MFS equivalent) from physical disk partitioning (`write.partitionBy("txn_date")`). Never disk-partition by high-cardinality `account_id`. |
| **Dedup-Sorted** | `Window` + `row_number()` | Never rely on `dropDuplicates()` when survival order (`first`/`last`) matters; split `rn == 1` (`out`) and `rn > 1` (`dup`) for auditability. |

# BFSI Lakehouse Migration Harness

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5%2B-E25A1C?logo=apachespark&logoColor=white)
![Domain](https://img.shields.io/badge/Domain-BFSI%20ETL%20Migration-0A66C2)
![Data](https://img.shields.io/badge/Data-100%25%20Synthetic-2EA043)

A structured reference harness that maps **core Ab Initio graph components and XFR/DML syntax** to clean, deterministic, production-grade **PySpark** equivalents for banking, financial services, and insurance (BFSI) lakehouse migrations.

> **Why this matters:** Straight syntax translation from Ab Initio to Spark often fails silent parity checks in BFSI workloads—floating-point rounding drifts ledger balances, bare `first()`/`last()` or `dropDuplicates()` produce non-deterministic winners across shuffles, and un-deduplicated lookups silently multiply rows. Every pattern in this repository enforces deterministic ordering, explicit decimal precision, and auditable reject/duplicate ports.

---

## Table of Contents

1. [Repository Structure](#repository-structure)
2. [Core Pattern Matrix](#core-pattern-matrix)
3. [Reference Pipeline Architecture](#reference-pipeline-architecture)
4. [Detailed Pattern Reference & Side-by-Side Syntax](#detailed-pattern-reference--side-by-side-syntax)
   - [1. Reformat](#1-reformat--reformat_transactions)
   - [2. Rollup](#2-rollup--rollup_daily_account_summary)
   - [3. Join & Broadcast Lookup](#3-join--broadcast-lookup--join_and_lookup_transactions)
   - [4. Partition-by-Key](#4-partition-by-key--partition_by_account_key)
   - [5. Dedup-Sorted](#5-dedup-sorted--dedup_sorted_by_account)
5. [Ab Initio to PySpark Expression Cheat Sheet](#ab-initio-to-pyspark-expression-cheat-sheet)
6. [Real-World BFSI Use Cases](#real-world-bfsi-use-cases)
7. [Quickstart & Installation Syntax](#quickstart--installation-syntax)
8. [End-to-End Runnable Demo](#end-to-end-runnable-demo)
9. [Common Migration Pitfalls](#common-migration-pitfalls)
10. [Roadmap](#roadmap)
11. [Data Safety & Contributing](#data-safety--contributing)

---

## Repository Structure

```text
bfsi-lakehouse-migration-harness/
├── .gitignore
├── requirements.txt
├── README.md
└── patterns/
    └── abinitio_to_pyspark.py   # 5 core Ab Initio → PySpark transform functions
```

---

## Core Pattern Matrix

| # | Ab Initio Component | PySpark Function | Primary PySpark API | Key BFSI Parity Guarantee |
|---|---|---|---|---|
| 1 | **Reformat** | [`reformat_transactions`](#1-reformat--reformat_transactions) | `filter()` + single `select()` + `coalesce()` + `when()` | `decimal(18,2)` monetary precision; lean Catalyst plan |
| 2 | **Rollup** | [`rollup_daily_account_summary`](#2-rollup--rollup_daily_account_summary) | `groupBy().agg()` + `min_by()` / `max_by()` | Deterministic first/last values ordered by `txn_ts` |
| 3 | **Join / Lookup** | [`join_and_lookup_transactions`](#3-join--broadcast-lookup--join_and_lookup_transactions) | `join()` + `F.broadcast()` + `left_anti` | Lookup dedup prevents fan-out; `left_anti` captures `unused` port |
| 4 | **Partition-by-Key** | [`partition_by_account_key`](#4-partition-by-key--partition_by_account_key) | `df.repartition(n, F.col("account_id"))` | Separates in-memory shuffle routing from disk `write.partitionBy()` |
| 5 | **Dedup-Sorted** | [`dedup_sorted_by_account`](#5-dedup-sorted--dedup_sorted_by_account) | `Window` + `F.row_number()` | Deterministic tie-breaking (`txn_ts`, `txn_id`); preserves `dup` audit port |

---

## Reference Pipeline Architecture

```mermaid
flowchart LR
    A[Raw Transactions] --> B[Reformat\nfilter + trim + decimal 18,2 + DR/CR]
    B --> C[Partition-by-Key\nrepartition by account_id]
    C --> D[Join + Broadcast Lookup\nAccounts + FX Rates]
    D --> E[Dedup-Sorted\nWindow row_number]
    E --> F[Out Port\nSurviving Records]
    E --> G[Dup Audit Port\n_rn > 1]
    D --> H[Unused Port\nleft_anti Orphans]
    D --> I[Rollup\nDaily Account Summary]
```

---

## Detailed Pattern Reference & Side-by-Side Syntax

Import all five functions from `patterns/abinitio_to_pyspark.py`:

```python
from patterns.abinitio_to_pyspark import (
    reformat_transactions,
    rollup_daily_account_summary,
    join_and_lookup_transactions,
    partition_by_account_key,
    dedup_sorted_by_account,
)
```

---

### 1. Reformat → `reformat_transactions`

Cleans strings, handles nulls, enforces exact monetary typing, filters invalid transaction IDs, and derives the debit/credit indicator (`DR`/`CR`) in a single projection.

#### Signature

```python
def reformat_transactions(txns_df: DataFrame) -> DataFrame
```

#### Input & Output Schema

| Stage | Columns & Types |
|---|---|
| **Expected Input** | `txn_id` (string), `account_id` (string), `txn_date` (string `yyyy-MM-dd` or date), `amount` (numeric/string/decimal), `currency` (string), `txn_ts` (timestamp or ISO string) |
| **Output** | `txn_id` (string), `account_id` (string), `txn_date` (date), `amount` (`decimal(18,2)`), `currency` (string, uppercased, default `"INR"`), `dr_cr_flag` (string: `"DR"` or `"CR"`), `txn_ts` (timestamp) |

#### Side-by-Side Syntax

**Ab Initio (Reformat XFR — illustrative DML/XFR syntax)**

```text
/* select expression on Reformat input */
is_defined(in.txn_id)

/* transform */
out :: reformat(in) =
begin
  let decimal(18,2) amt = first_defined(in.amount, 0);

  out.txn_id     :: string_lrtrim(in.txn_id);
  out.account_id :: string_lrtrim(in.account_id);
  out.txn_date   :: (date("YYYY-MM-DD")) in.txn_date;
  out.amount     :: amt;
  out.currency   :: string_upcase(first_defined(in.currency, "INR"));
  out.dr_cr_flag :: if (amt < 0) "DR" else "CR";
  out.txn_ts     :: (datetime("YYYY-MM-DD HH24:MI:SS")) in.txn_ts;
end;
```

**PySpark (`patterns/abinitio_to_pyspark.py`)**

```python
valid_df = txns_df.filter(F.col("txn_id").isNotNull())
amount_expr = F.coalesce(F.col("amount"), F.lit(0)).cast("decimal(18,2)")

return valid_df.select(
    F.trim(F.col("txn_id")).alias("txn_id"),
    F.trim(F.col("account_id")).alias("account_id"),
    F.to_date(F.col("txn_date"), "yyyy-MM-dd").alias("txn_date"),
    amount_expr.alias("amount"),
    F.upper(F.coalesce(F.col("currency"), F.lit("INR"))).alias("currency"),
    F.when(amount_expr < 0, F.lit("DR")).otherwise(F.lit("CR")).alias("dr_cr_flag"),
    F.to_timestamp(F.col("txn_ts")).alias("txn_ts"),
)
```

#### Migration Notes
- **Single `select()` vs. chained `.withColumn()`:** Chaining many `.withColumn()` calls inflates Catalyst analysis time on wide banking records; combining projections inside one `select()` keeps the logical plan compact.
- **Exact decimals:** Always cast monetary values to `decimal(18,2)` (never `float`/`double`).

---

### 2. Rollup → `rollup_daily_account_summary`

Aggregates daily transactions per account and date, replacing stateful Ab Initio `initialize` / `rollup` / `finalize` accumulators with declarative SQL-style aggregation.

#### Signature

```python
def rollup_daily_account_summary(txns_df: DataFrame) -> DataFrame
```

#### Input & Output Schema

| Stage | Columns |
|---|---|
| **Expected Input** | `account_id`, `txn_date`, `txn_id`, `amount`, `currency`, `txn_ts` |
| **Output** | `account_id`, `txn_date`, `net_amount` (`decimal(18,2)`), `txn_count` (long), `max_txn_amount` (`decimal(18,2)`), `first_txn_id`, `latest_currency` |

#### Side-by-Side Syntax

**Ab Initio (Rollup XFR — `key {account_id; txn_date}`)**

```text
type temporary_type = record
  decimal(18,2) net_amount;
  long          txn_count;
  decimal(18,2) max_txn_amount;
  string("\x01") first_txn_id;
  string("\x01") latest_currency;
end;

temp :: initialize(in) =
begin
  temp.net_amount      :: in.amount;
  temp.txn_count       :: 1;
  temp.max_txn_amount  :: in.amount;
  temp.first_txn_id    :: in.txn_id;
  temp.latest_currency :: in.currency;
end;

out :: rollup(temp, in) =
begin
  out.net_amount      :: temp.net_amount + in.amount;
  out.txn_count       :: temp.txn_count + 1;
  out.max_txn_amount  :: if (in.amount > temp.max_txn_amount) in.amount else temp.max_txn_amount;
  out.first_txn_id    :: temp.first_txn_id;       /* relies on prior Sort by txn_ts */
  out.latest_currency :: in.currency;             /* relies on prior Sort by txn_ts */
end;

out :: finalize(temp, in) =
begin
  out.account_id      :: in.account_id;
  out.txn_date        :: in.txn_date;
  out.net_amount      :: temp.net_amount;
  out.txn_count       :: temp.txn_count;
  out.max_txn_amount  :: temp.max_txn_amount;
  out.first_txn_id    :: temp.first_txn_id;
  out.latest_currency :: temp.latest_currency;
end;
```

**PySpark (`patterns/abinitio_to_pyspark.py`)**

```python
return txns_df.groupBy("account_id", "txn_date").agg(
    F.sum("amount").cast("decimal(18,2)").alias("net_amount"),
    F.count("txn_id").alias("txn_count"),
    F.max("amount").cast("decimal(18,2)").alias("max_txn_amount"),
    F.min_by("txn_id", "txn_ts").alias("first_txn_id"),
    F.max_by("currency", "txn_ts").alias("latest_currency"),
)
```

#### Migration Notes
- **PySpark 3.3+ required:** `F.min_by()` and `F.max_by()` guarantee deterministic ordering by `txn_ts` regardless of partition/shuffle order. Do **not** substitute bare `F.first()` / `F.last()`.

---

### 3. Join & Broadcast Lookup → `join_and_lookup_transactions`

Performs two classic Ab Initio enrichment operations together:
1. **Large-to-large `Join`** (`txns_df` left-joined with `accounts_df` on `account_id`) while routing unmatched/orphaned transactions to a dedicated `left_anti` output (Ab Initio `unused0` port).
2. **In-memory `Lookup`** (`F.broadcast()` on deduplicated `fx_rates_df` keyed by `currency`) to convert transaction amounts into base INR without shuffling transactions.

#### Signature

```python
def join_and_lookup_transactions(
    txns_df: DataFrame,
    accounts_df: DataFrame,
    fx_rates_df: DataFrame,
) -> tuple[DataFrame, DataFrame]
```

#### Input & Output Schema

| Dataset | Columns |
|---|---|
| `txns_df` | `account_id`, `currency`, `amount`, plus transaction attributes |
| `accounts_df` | `account_id`, `customer_segment`, `account_status` |
| `fx_rates_df` | `currency`, `fx_to_inr` |
| **Returns** | `(enriched_df, unmatched_txns_df)` — `enriched_df` adds `customer_segment`, `account_status`, `fx_to_inr`, `amount_base_inr` (`decimal(18,2)`); `unmatched_txns_df` contains rows missing from `accounts_df` |

#### Side-by-Side Syntax

**Ab Initio (Join on `account_id` + Lookup file `fx_rates_lkp`)**

```text
/* Join: in0 (txns), in1 (accounts), key {account_id}, join_type: Left Outer */
/* Records with no match on in1 routed to Join unused0 port */
out :: join(in0, in1) =
begin
  let decimal(10,4) fx = first_defined(lookup("fx_rates_lkp", in0.currency).fx_to_inr, 1);

  out.*                :: in0.*;
  out.customer_segment :: in1.customer_segment;
  out.account_status   :: in1.account_status;
  out.fx_to_inr        :: fx;
  out.amount_base_inr  :: (decimal(18,2)) (in0.amount * fx);
end;
```

**PySpark (`patterns/abinitio_to_pyspark.py`)**

```python
acct_cols = accounts_df.select("account_id", "customer_segment", "account_status")
fx_lookup = fx_rates_df.select("currency", "fx_to_inr").dropDuplicates(["currency"])

unmatched_txns_df = txns_df.join(
    acct_cols.select("account_id"),
    on="account_id",
    how="left_anti",
)

enriched_df = (
    txns_df.join(acct_cols, on="account_id", how="left")
    .join(F.broadcast(fx_lookup), on="currency", how="left")
    .withColumn(
        "amount_base_inr",
        (F.col("amount") * F.coalesce(F.col("fx_to_inr"), F.lit(1))).cast(
            "decimal(18,2)"
        ),
    )
)
return enriched_df, unmatched_txns_df
```

#### Migration Notes
- **Fan-out protection:** `dropDuplicates(["currency"])` ensures the lookup behaves like Ab Initio's single-match `lookup()` instead of multiplying rows if a reference file carries duplicate keys.
- **Production FX caveat:** The reference code defaults missing `fx_to_inr` rates to `1` via `coalesce`. For strict multi-currency production settlements, route rows where `fx_to_inr` is `NULL` to a separate exception/reject table instead of silently treating foreign currency as INR.

---

### 4. Partition-by-Key → `partition_by_account_key`

Co-locates all records sharing the same `account_id` into the same in-memory Spark partition prior to stateful operations (`Rollup`, `Dedup-Sorted`, `Window`), mirroring Ab Initio's `Partition by Key` into an N-way Multifile System (MFS).

#### Signature

```python
def partition_by_account_key(df: DataFrame, num_partitions: int = 8) -> DataFrame
```

#### Side-by-Side Syntax

**Ab Initio (Partition by Key → N-way MFS)**

```text
Component : Partition by Key
Key       : {account_id}
Output    : mfile:$AI_MFS/mfs_8way/txns_part.dat   (8-way hash-partitioned layout)
```

**PySpark (`patterns/abinitio_to_pyspark.py`)**

```python
return df.repartition(num_partitions, F.col("account_id"))
```

#### In-Memory Shuffle vs. Physical Disk Partitioning

| Syntax | What It Does | When to Use in BFSI |
|---|---|---|
| `df.repartition(n, F.col("account_id"))` | Hash-shuffles data **in memory** across `n` executors/tasks | Before key-based `Window`, `Rollup`, or `Join` (high-cardinality keys OK) |
| `df.write.partitionBy("txn_date")` | Splits Parquet/Delta files into **folder directories on disk** | Low-cardinality pruning columns like `txn_date` or `region` — **never** `account_id` (causes millions of tiny files) |

---

### 5. Dedup-Sorted → `dedup_sorted_by_account`

Replaces Ab Initio's `Sort → Dedup Sorted` pair with an explicit `Window` + `row_number()` rank, outputting both surviving records (`out` port) and discarded duplicates (`dup` audit port).

#### Signature

```python
def dedup_sorted_by_account(
    txns_df: DataFrame,
    keep: str = "last",   # allowed: "first" | "last"
) -> tuple[DataFrame, DataFrame]
```

#### Side-by-Side Syntax

**Ab Initio (Sort + Dedup Sorted)**

```text
Component 1 : Sort
  key       : {account_id; txn_ts ascending; txn_id ascending}

Component 2 : Dedup Sorted
  key       : {account_id}
  keep      : last       /* or "first" / "unique-only" */
  Ports     : out (surviving record), dup (duplicate records for audit)
```

**PySpark (`patterns/abinitio_to_pyspark.py`)**

```python
if keep not in ("first", "last"):
    raise ValueError("keep must be 'first' or 'last'")

order_cols = (
    [F.col("txn_ts").asc(), F.col("txn_id").asc()]
    if keep == "first"
    else [F.col("txn_ts").desc(), F.col("txn_id").desc()]
)
dedup_window = Window.partitionBy("account_id").orderBy(*order_cols)

ranked_df = txns_df.withColumn("_rn", F.row_number().over(dedup_window))
out_df = ranked_df.filter(F.col("_rn") == 1).drop("_rn")
dup_df = ranked_df.filter(F.col("_rn") > 1).drop("_rn")
return out_df, dup_df
```

#### Optional Variant: Ab Initio `keep = unique-only`

To emit **only** keys that appear once (zero duplicates):

```python
key_window = Window.partitionBy("account_id")
unique_only_df = (
    txns_df.withColumn("_cnt", F.count("*").over(key_window))
    .filter(F.col("_cnt") == 1)
    .drop("_cnt")
)
```

#### Migration Notes
- **Why not `dropDuplicates(["account_id"])`?** Spark's `dropDuplicates()` gives no guarantee about which record survives after distributed shuffles. Adding `txn_id` as a secondary tie-breaker makes survival 100% deterministic even when two events share the exact same `txn_ts`.
- **Caching note:** Because `out_df` and `dup_df` both descend from `ranked_df`, consider calling `ranked_df = ranked_df.cache()` (and `unpersist()` after writing) in large production jobs so Spark does not compute the sort/window twice.

---

## Ab Initio to PySpark Expression Cheat Sheet

| Ab Initio DML / XFR Syntax | PySpark Equivalent |
|---|---|
| `first_defined(in.col, default)` | `F.coalesce(F.col("col"), F.lit(default))` |
| `is_null(in.col)` / `is_defined(in.col)` | `F.col("col").isNull()` / `F.col("col").isNotNull()` |
| `string_lrtrim(in.col)` | `F.trim(F.col("col"))` |
| `string_upcase(in.col)` | `F.upper(F.col("col"))` |
| `string_substring(in.col, 1, 4)` *(1-based)* | `F.substring(F.col("col"), 1, 4)` *(1-based)* |
| `(decimal(18,2)) in.amount` | `F.col("amount").cast("decimal(18,2)")` |
| `(date("YYYY-MM-DD")) in.txn_date` | `F.to_date(F.col("txn_date"), "yyyy-MM-dd")` |
| `if (cond) a else b` | `F.when(cond, a).otherwise(b)` |
| `lookup("lkp_name", key).val` | `df.join(F.broadcast(lkp_df), on=key, how="left")` |
| `Join` `unused0` port | `df.join(ref_keys, on=key, how="left_anti")` |
| `Dedup Sorted` `dup` port | `ranked_df.filter(F.col("_rn") > 1).drop("_rn")` |
| Rollup `first(x)` / `last(x)` *(sorted)* | `F.min_by("x", "sort_col")` / `F.max_by("x", "sort_col")` |

---

## Real-World BFSI Use Cases

| Use Case | Patterns Combined | Migration Problem Solved |
|---|---|---|
| **EOD Core Banking Ledger Rollup** | `Reformat` → `Partition-by-Key` → `Rollup` | Replaces N-way MFS batch graphs with deterministic `decimal(18,2)` balances and `min_by`/`max_by` event ordering. |
| **Multi-Currency Card Settlement** | `Reformat` → `Join / Broadcast Lookup` | Broadcasts deduplicated FX reference data without shuffling large transaction sets; isolates orphaned accounts via `left_anti`. |
| **Duplicate Payment Quarantine** | `Partition-by-Key` → `Dedup-Sorted` | Replaces non-deterministic `dropDuplicates()` with deterministic `(txn_ts, txn_id)` ranking and preserves discarded rows for audit review. |

---

## Quickstart & Installation Syntax

### Prerequisites
- **Python:** 3.10+
- **PySpark:** 3.5+ (specified in `requirements.txt`; `min_by`/`max_by` require PySpark 3.3+)
- **Java (JDK 11 or 17):** Required only to **execute** Spark DataFrames locally (not required for `py_compile` syntax checks)
- **Windows local execution note:** Running PySpark locally on Windows also requires `HADOOP_HOME` / `winutils.exe` when writing files to disk.

### 1. Clone the repository

```bash
git clone [https://github.com/iamss30/bfsi-lakehouse-migration-harness.git](https://github.com/iamss30/bfsi-lakehouse-migration-harness.git)
cd bfsi-lakehouse-migration-harness
```

### 2. Syntax check (no Java/Spark needed)

**macOS / Linux:**
```bash
python3 -m py_compile patterns/abinitio_to_pyspark.py
```

**Windows (Git Bash / PowerShell):**
```bash
python -m py_compile patterns/abinitio_to_pyspark.py
# or, if using the Windows Python launcher:
py -m py_compile patterns/abinitio_to_pyspark.py
```

Zero output and exit code `0` confirm clean Python syntax.

### 3. Install dependencies in a virtual environment

**macOS / Linux:**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**Windows (PowerShell):**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**Windows (Git Bash):**
```bash
python -m venv .venv
source .venv/Scripts/activate
pip install -r requirements.txt
```

---

## End-to-End Runnable Demo

Save the script below temporarily (e.g., `demo_run.py`) and run `python demo_run.py` inside your activated virtual environment to exercise all five patterns with 100% synthetic BFSI records:

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from patterns.abinitio_to_pyspark import (
    reformat_transactions,
    partition_by_account_key,
    join_and_lookup_transactions,
    dedup_sorted_by_account,
    rollup_daily_account_summary,
)

spark = (
    SparkSession.builder
    .appName("bfsi-migration-harness-demo")
    .master("local[*]")
    .getOrCreate()
)

# Synthetic input covering whitespace, nulls, negative debit, duplicate FX key, and orphan account
raw_txns = spark.createDataFrame(
    [
        (" T001 ", " A100 ", "2026-12-17", "-250.50", "usd", "2026-12-17 09:00:00"),
        ("T002", "A100", "2026-12-17", "1000.00", None, "2026-12-17 10:30:00"),
        (None, "A100", "2026-12-17", "99.00", "INR", "2026-12-17 11:00:00"),
        ("T003", "A999", "2026-12-17", "500.00", "INR", "2026-12-17 12:00:00"),
    ],
    ["txn_id", "account_id", "txn_date", "amount", "currency", "txn_ts"],
)

accounts = spark.createDataFrame(
    [("A100", "RETAIL", "ACTIVE")],
    ["account_id", "customer_segment", "account_status"],
)

fx_rates = spark.createDataFrame(
    [("USD", "84.50"), ("USD", "84.50"), ("INR", "1.00")],
    ["currency", "fx_to_inr"],
).withColumn("fx_to_inr", F.col("fx_to_inr").cast("decimal(10,4)"))

clean_txns = reformat_transactions(raw_txns)
partitioned = partition_by_account_key(clean_txns, num_partitions=4)
enriched, unmatched = join_and_lookup_transactions(partitioned, accounts, fx_rates)
out_dedup, dup_audit = dedup_sorted_by_account(enriched, keep="last")
daily_summary = rollup_daily_account_summary(enriched)

clean_txns.show(truncate=False)
enriched.show(truncate=False)
unmatched.show(truncate=False)
out_dedup.show(truncate=False)
dup_audit.show(truncate=False)
daily_summary.show(truncate=False)

spark.stop()
```

---

## Common Migration Pitfalls

1. **Using `float`/`double` for currency:** Binary floating-point math causes penny/paisa drift during `Rollup` sums. Cast inputs early to `decimal(18,2)` and rates to `decimal(10,4)`.
2. **Replacing `Dedup-Sorted` with `dropDuplicates()`:** Loses deterministic survivor selection and silently discards the `dup` audit stream.
3. **Using bare `F.first()` / `F.last()` in `groupBy().agg()`:** Spark does not guarantee input ordering after shuffles—always use `F.min_by()` / `F.max_by()` keyed by timestamp (and tie-break when timestamps collide).
4. **Skipping lookup deduplication:** A duplicate key in an FX or branch lookup table multiplies transaction rows in Spark, unlike single-match Ab Initio `lookup()`.
5. **Disk-partitioning by `account_id`:** Confusing `repartition("account_id")` (memory shuffle) with `write.partitionBy("account_id")` (disk folders) creates severe small-file overhead.

---

## Roadmap

- [x] **Milestone 1:** Repository setup + 5 core pattern mappings (`Reformat`, `Rollup`, `Join/Lookup`, `Partition-by-Key`, `Dedup-Sorted`)
- [ ] **Milestone 2:** Synthetic BFSI CSV fixtures + `pytest` unit test suite covering edge cases
- [ ] **Milestone 3:** GitHub Actions CI workflow (automated Java + PySpark `pytest` runs + status badge)
- [ ] **Milestone 4:** Parity reconciliation module (row counts, `sum(amount)` control totals, record hash diffs)
- [ ] **Milestone 5:** Additional patterns (`Scan`, `Normalize`, `Fuse`, `Multi-Lookup`, `Sort / Replicate`)

---

## Data Safety & Contributing

- **Zero proprietary data:** All schemas, code snippets, and sample payloads in this repository must remain **100% synthetic**. Never commit client DMLs, `.mp` graphs, internal table names, or real account records.
- **Contributions:** Open an issue or pull request with the Ab Initio component behavior, PySpark equivalent, edge-case notes, and synthetic validation cases.


