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

## Quick Syntax Check

```