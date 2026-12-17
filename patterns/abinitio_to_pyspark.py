"""Core Ab Initio transform patterns mapped to idiomatic PySpark equivalents.

Designed for BFSI ledger/transaction pipelines where decimal precision,
deterministic tie-breaking, and explicit reject/duplicate ports matter.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def reformat_transactions(txns_df: DataFrame) -> DataFrame:
    """Ab Initio: Reformat (with select filter expression).

    Applies null handling (first_defined -> coalesce), string hygiene,
    explicit decimal(18,2) casting for currency amounts, and row derivation
    in a single select() projection to keep the Catalyst plan lean.

    Expected input columns: txn_id, account_id, txn_date, amount, currency, txn_ts
    """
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


def rollup_daily_account_summary(txns_df: DataFrame) -> DataFrame:
    """Ab Initio: Rollup (key: {account_id; txn_date}).

    Replaces initialize/rollup/finalize accumulators with groupBy().agg().
    Uses min_by/max_by keyed on txn_ts so first/last selections stay
    deterministic after distributed shuffles.
    """
    return txns_df.groupBy("account_id", "txn_date").agg(
        F.sum("amount").cast("decimal(18,2)").alias("net_amount"),
        F.count("txn_id").alias("txn_count"),
        F.max("amount").cast("decimal(18,2)").alias("max_txn_amount"),
        F.min_by("txn_id", "txn_ts").alias("first_txn_id"),
        F.max_by("currency", "txn_ts").alias("latest_currency"),
    )


def join_and_lookup_transactions(
    txns_df: DataFrame,
    accounts_df: DataFrame,
    fx_rates_df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """Ab Initio: Join (large-to-large) + Lookup (small reference file).

    - Join: left-joins transactions with accounts on account_id; captures
      orphaned transactions via left_anti (equivalent to Ab Initio unused port).
    - Lookup: broadcasts deduplicated FX rate table (mirrors in-memory lookup
      returning a single match without shuffling the transactions dataset).

    Returns:
        (enriched_df, unmatched_txns_df)
    """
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


def partition_by_account_key(df: DataFrame, num_partitions: int = 8) -> DataFrame:
    """Ab Initio: Partition-by-Key into an N-way Multifile System (MFS).

    Performs an in-memory hash shuffle so all records sharing an account_id
    co-locate on the same Spark partition ahead of stateful ops (Rollup,
    Dedup-Sorted, Window). Note: this is distinct from physical disk layout
    (df.write.partitionBy("txn_date")), which should use low-cardinality keys.
    """
    return df.repartition(num_partitions, F.col("account_id"))


def dedup_sorted_by_account(
    txns_df: DataFrame,
    keep: str = "last",
) -> tuple[DataFrame, DataFrame]:
    """Ab Initio: Dedup-Sorted (out and dup ports).

    Uses an explicit Window ordered by txn_ts and tie-breaker txn_id rather
    than dropDuplicates(), which cannot guarantee which record survives.
    For Ab Initio keep='unique-only', filter where count('*').over(key_window) == 1.

    Args:
        txns_df: Input transaction DataFrame.
        keep: Either 'first' or 'last' record per account_id.

    Returns:
        (out_df, dup_df) matching Ab Initio primary and duplicate audit ports.
    """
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
