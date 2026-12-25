"""Offline Synthetic Data Generator for the E-Commerce Clickstream Lakehouse.

This utility script acts as an offline data simulator representing upstream
enterprise systems (ERP and Digital Ad Platforms) that are not included in the
raw Hugging Face clickstream dataset. It scans the raw clickstream Parquet
files in read-only, memory-safe mode to derive referentially consistent product
IDs, realistic selling price benchmarks, and daily category revenue, then
generates synthetic raw source files ready for ingestion into Databricks Unity
Catalog Volumes.

Architecture Role:
    - Runs once offline prior to Databricks pipeline execution.
    - Does NOT modify or pre-transform the raw clickstream Parquet files
      (preserving Bronze as the immutable Single Source of Truth).
    - Produces isolated initial-load (Batch 1) and incremental-load (Batch 2)
      extracts to validate Auto Loader incremental ingestion, SCD Type 2
      history tracking, and MERGE idempotency.

Expected Input Directory:
    <BASE_DIR>/clickstream_events/0000.parquet ... 0009.parquet

Generated Outputs:
    - <BASE_DIR>/generated_output/batch_1_initial/product_erp_costs_v1.csv
    - <BASE_DIR>/generated_output/batch_1_initial/marketing_spend.json (NDJSON)
    - <BASE_DIR>/generated_output/batch_2_later/product_erp_costs_v2.csv

Usage:
    python generate_offline_sources.py
"""

import json
import logging
from pathlib import Path

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Configuration, Paths & Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("offline_data_generator")

# Fixed PRNG seed guarantees deterministic, reproducible synthetic outputs
SEED = 42

BASE_DIR = Path(__file__).resolve().parent
PARQUET_DIR = BASE_DIR / "clickstream_events"
OUTPUT_DIR = BASE_DIR / "generated_output"
BATCH_1_DIR = OUTPUT_DIR / "batch_1_initial"
BATCH_2_DIR = OUTPUT_DIR / "batch_2_later"

# Partition files into Batch 1 (initial backfill) and Batch 2 (incremental delta)
BATCH_1_FILES = {f"{i:04d}.parquet" for i in range(8)}  # 0000 -> 0007
BATCH_2_FILES = {"0008.parquet", "0009.parquet"}

# Static vendor catalog used to populate ERP supplier dimensions
SUPPLIERS = [
    ("SUP-001", "Apex Global Electronics"),
    ("SUP-002", "Nova Home Appliances"),
    ("SUP-003", "Meridian Apparel Group"),
    ("SUP-004", "Vanguard Tech Supply"),
    ("SUP-005", "Horizon Consumer Goods"),
    ("SUP-006", "Summit Retail Distribution"),
    ("SUP-007", "Orion Digital Wholesale"),
    ("SUP-008", "Atlas Lifestyle Imports"),
    ("SUP-009", "Zenith Precision Gear"),
    ("SUP-010", "Crescent Commercial Co"),
    ("SUP-011", "Pinnacle Direct Sourcing"),
    ("SUP-012", "Vertex Industrial Supply"),
    ("SUP-013", "Solstice Beauty & Care"),
    ("SUP-014", "Keystone Sports & Outdoor"),
    ("SUP-015", "Evergreen Kids & Toys"),
]

# Ad channel performance profiles:
#   channel_name: (budget_share, avg_cpm_usd, ctr_lower_bound, ctr_upper_bound)
# Budget shares sum to 1.00 across all 4 channels.
CHANNELS = {
    "Google_Ads":      (0.40, 12.0, 0.025, 0.055),
    "Meta_Ads":        (0.32,  9.5, 0.015, 0.035),
    "TikTok_Ads":      (0.18,  7.0, 0.010, 0.028),
    "Email_Marketing": (0.10,  2.5, 0.045, 0.095),
}


# ---------------------------------------------------------------------------
# Core Extraction & Generation Functions
# ---------------------------------------------------------------------------
def extract_aggregates_from_parquet(parquet_dir: Path):
    """Scan raw Parquet files sequentially to extract referential product and revenue benchmarks.

    Uses columnar projection (column pruning) and file-by-file pre-aggregation
    so ~36.6M rows can be scanned safely on a 16 GB RAM workstation without
    loading the full dataset into memory at once. All intermediate metrics are
    ephemeral and used solely to calibrate realistic synthetic ERP costs and
    ad budgets.

    Args:
        parquet_dir (Path): Directory containing the raw clickstream `.parquet`
            files (`0000.parquet` through `0009.parquet`).

    Returns:
        tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, str]: A 4-element tuple:
            - batch1_products (pd.DataFrame): Unique SKUs observed in Batch 1
              (`0000`–`0007`) with columns `["product_id", "avg_price"]`.
            - batch2_only_products (pd.DataFrame): Brand-new SKUs appearing
              exclusively in Batch 2 (`0008`–`0009`) with columns
              `["product_id", "avg_price"]`.
            - daily_cat_revenue (pd.DataFrame): Real daily purchase revenue per
              known top-level category with columns
              `["event_date", "main_category", "total_revenue"]`.
            - batch2_min_date (str): Earliest `YYYY-MM-DD` event date found in
              Batch 2 files, used as the `effective_date` for `erp_v2`.

    Raises:
        FileNotFoundError: If no `.parquet` files exist in `parquet_dir`.
    """
    parquet_files = sorted(parquet_dir.glob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No parquet files found in: {parquet_dir}")

    logger.info("Found %d parquet files. Starting memory-safe scan...", len(parquet_files))

    # Read only the 5 columns required for benchmarking to minimize memory footprint
    needed_cols = ["event_time", "event_type", "product_id", "category_code", "price"]

    b1_prod_parts = []
    b2_prod_parts = []
    rev_parts = []
    batch2_dates = []

    for pf in parquet_files:
        logger.info("Processing %s ...", pf.name)
        df = pd.read_parquet(pf, columns=needed_cols)

        # Slice YYYY-MM-DD directly when string-typed to avoid parsing 3.6M timestamps per file
        if pd.api.types.is_datetime64_any_dtype(df["event_time"]):
            event_dates = df["event_time"].dt.strftime("%Y-%m-%d")
        else:
            event_dates = df["event_time"].astype(str).str.slice(0, 10)

        if pf.name in BATCH_2_FILES:
            batch2_dates.append(event_dates.min())

        # Derive top-level category (segment before first '.') to match Silver layer logic
        main_cat = (
            df["category_code"]
            .fillna("unknown")
            .astype(str)
            .str.split(".")
            .str[0]
            .replace({"": "unknown", "None": "unknown", "nan": "unknown"})
        )

        # Compute partial sum/count per file so exact global averages can be combined later
        valid_price_mask = df["price"].notna() & (df["price"] > 0) & df["product_id"].notna()
        prod_agg = (
            df.loc[valid_price_mask, ["product_id", "price"]]
            .groupby("product_id", as_index=False)
            .agg(price_sum=("price", "sum"), price_cnt=("price", "count"))
        )

        if pf.name in BATCH_1_FILES:
            b1_prod_parts.append(prod_agg)
        else:
            b2_prod_parts.append(prod_agg)

        # Exclude 'unknown' category from ad spend simulation; preserves a real LEFT JOIN
        # test case in the Gold layer for uncategorized product sales
        df_rev = pd.DataFrame({
            "event_date": event_dates,
            "main_category": main_cat,
            "revenue": np.where(
                (df["event_type"] == "purchase") & valid_price_mask,
                df["price"],
                0.0,
            ),
        })
        df_rev = df_rev[df_rev["main_category"] != "unknown"]
        rev_agg = (
            df_rev.groupby(["event_date", "main_category"], as_index=False)
            .agg(total_revenue=("revenue", "sum"))
        )
        rev_parts.append(rev_agg)

        # Explicitly free per-file DataFrames before loading the next partition
        del df, df_rev, event_dates, main_cat, prod_agg, rev_agg

    # Consolidate Batch 1 product price averages across files 0000-0007
    b1_all = (
        pd.concat(b1_prod_parts, ignore_index=True)
        .groupby("product_id", as_index=False)
        .agg(price_sum=("price_sum", "sum"), price_cnt=("price_cnt", "sum"))
    )
    b1_all["avg_price"] = b1_all["price_sum"] / b1_all["price_cnt"]
    batch1_products = b1_all[["product_id", "avg_price"]].copy()

    # Consolidate Batch 2 products and isolate net-new SKUs absent from Batch 1
    if b2_prod_parts:
        b2_all = (
            pd.concat(b2_prod_parts, ignore_index=True)
            .groupby("product_id", as_index=False)
            .agg(price_sum=("price_sum", "sum"), price_cnt=("price_cnt", "sum"))
        )
        b2_all["avg_price"] = b2_all["price_sum"] / b2_all["price_cnt"]
        b1_ids = set(batch1_products["product_id"])
        batch2_only_products = b2_all[~b2_all["product_id"].isin(b1_ids)][
            ["product_id", "avg_price"]
        ].copy()
    else:
        batch2_only_products = pd.DataFrame(columns=["product_id", "avg_price"])

    # Consolidate daily category revenue across all 10 Parquet files
    daily_cat_revenue = (
        pd.concat(rev_parts, ignore_index=True)
        .groupby(["event_date", "main_category"], as_index=False)
        .agg(total_revenue=("total_revenue", "sum"))
        .sort_values(["event_date", "main_category"])
        .reset_index(drop=True)
    )

    batch2_min_date = min(batch2_dates) if batch2_dates else "2019-11-15"

    logger.info(
        "Scan complete | Batch 1 SKUs: %d | Batch 2 New SKUs: %d | Date-Category pairs: %d | Batch 2 min date: %s",
        len(batch1_products),
        len(batch2_only_products),
        len(daily_cat_revenue),
        batch2_min_date,
    )
    return batch1_products, batch2_only_products, daily_cat_revenue, batch2_min_date


def build_erp_dataframe(products_df: pd.DataFrame, effective_date: str, rng: np.random.Generator) -> pd.DataFrame:
    """Build a synthetic ERP product cost table calibrated to observed selling prices.

    Assigns each SKU a supplier and sets `unit_cost_usd` between 55% and 78% of
    its average selling price (floored at $0.50) so downstream Gold-layer gross
    profit margins remain commercially realistic.

    Args:
        products_df (pd.DataFrame): Input product benchmarks containing columns
            `["product_id", "avg_price"]`.
        effective_date (str): Cost validity start date in `YYYY-MM-DD` format.
        rng (np.random.Generator): Seeded NumPy random generator for
            reproducible supplier and cost sampling.

    Returns:
        pd.DataFrame: ERP cost records with columns:
            `["product_id", "supplier_id", "supplier_name", "unit_cost_usd",
            "currency", "effective_date"]`.
    """
    n = len(products_df)
    supplier_indices = rng.integers(0, len(SUPPLIERS), size=n)
    cost_ratios = rng.uniform(0.55, 0.78, size=n)

    # Apply realistic COGS ratio and enforce a $0.50 floor to prevent zero-cost anomalies
    unit_costs = np.round(products_df["avg_price"].to_numpy() * cost_ratios, 2)
    unit_costs = np.clip(unit_costs, 0.50, None)

    return pd.DataFrame({
        "product_id": products_df["product_id"].astype("int64").to_numpy(),
        "supplier_id": [SUPPLIERS[i][0] for i in supplier_indices],
        "supplier_name": [SUPPLIERS[i][1] for i in supplier_indices],
        "unit_cost_usd": unit_costs,
        "currency": "USD",
        "effective_date": effective_date,
    })


def generate_erp_files(
    batch1_products: pd.DataFrame,
    batch2_only_products: pd.DataFrame,
    batch2_effective_date: str,
    rng: np.random.Generator,
):
    """Generate Batch 1 (initial) and Batch 2 (incremental delta) ERP CSV extracts.

    Writes two CSV files designed to exercise all three Delta MERGE paths for
    SCD Type 2 on `gold.dim_products`:
      1. `product_erp_costs_v1.csv`: Full initial load for all Batch 1 SKUs.
      2. `product_erp_costs_v2.csv`: Incremental extract combining:
         - 15% of v1 SKUs with changed `unit_cost_usd` (expires old version &
           inserts new current version).
         - 5% of v1 SKUs with identical business attributes but a newer
           `effective_date` (validates SCD Type 2 idempotency / no-op behavior).
         - 100% of net-new Batch 2 SKUs (validates pure INSERT path).

    Args:
        batch1_products (pd.DataFrame): Batch 1 SKU benchmarks
            `["product_id", "avg_price"]`.
        batch2_only_products (pd.DataFrame): Net-new Batch 2 SKU benchmarks
            `["product_id", "avg_price"]`.
        batch2_effective_date (str): Effective date (`YYYY-MM-DD`) stamped on
            all `product_erp_costs_v2.csv` records.
        rng (np.random.Generator): Seeded NumPy random generator.

    Returns:
        None: Writes CSV outputs to `BATCH_1_DIR` and `BATCH_2_DIR`.
    """
    logger.info("Generating ERP cost files (v1 & v2)...")

    erp_v1 = build_erp_dataframe(batch1_products, effective_date="2019-10-01", rng=rng)

    # Sample 20% of v1 SKUs without replacement so changed (15%) and unchanged (5%) sets are disjoint
    n_v1 = len(erp_v1)
    n_changed = int(round(n_v1 * 0.15))
    n_unchanged = int(round(n_v1 * 0.05))

    sampled_idx = rng.choice(n_v1, size=n_changed + n_unchanged, replace=False)
    changed_idx = sampled_idx[:n_changed]
    unchanged_idx = sampled_idx[n_changed:]

    # Cohort 1 (15%): Shift unit_cost_usd by +-5% to +-18% to trigger SCD Type 2 versioning
    changed_df = erp_v1.iloc[changed_idx].copy()
    directions = rng.choice([-1.0, 1.0], size=n_changed)
    pct_delta = rng.uniform(0.05, 0.18, size=n_changed)
    new_costs = np.round(changed_df["unit_cost_usd"].to_numpy() * (1.0 + directions * pct_delta), 2)
    new_costs = np.clip(new_costs, 0.50, None)

    # Guarantee strict inequality after 2-decimal rounding for low-priced items
    same_mask = new_costs == changed_df["unit_cost_usd"].to_numpy()
    new_costs = np.where(same_mask, np.round(changed_df["unit_cost_usd"].to_numpy() + 0.50, 2), new_costs)

    changed_df["unit_cost_usd"] = new_costs
    changed_df["effective_date"] = batch2_effective_date

    # Cohort 2 (5%): Preserve business attributes with a newer extract date to test MERGE idempotency
    unchanged_df = erp_v1.iloc[unchanged_idx].copy()
    unchanged_df["effective_date"] = batch2_effective_date

    # Cohort 3: Net-new SKUs discovered in Batch 2 to test pure INSERT handling
    parts_v2 = [changed_df, unchanged_df]
    if not batch2_only_products.empty:
        new_skus_df = build_erp_dataframe(
            batch2_only_products, effective_date=batch2_effective_date, rng=rng
        )
        parts_v2.append(new_skus_df)
    else:
        new_skus_df = pd.DataFrame()

    # Shuffle v2 records to mirror an unsorted real-world ERP delta feed
    erp_v2 = (
        pd.concat(parts_v2, ignore_index=True)
        .sample(frac=1.0, random_state=SEED)
        .reset_index(drop=True)
    )

    v1_path = BATCH_1_DIR / "product_erp_costs_v1.csv"
    v2_path = BATCH_2_DIR / "product_erp_costs_v2.csv"

    erp_v1.to_csv(v1_path, index=False)
    erp_v2.to_csv(v2_path, index=False)

    logger.info("Saved %s (%d rows)", v1_path, len(erp_v1))
    logger.info(
        "Saved %s (%d rows = %d changed [15%%] + %d unchanged [5%%] + %d new SKUs)",
        v2_path,
        len(erp_v2),
        len(changed_df),
        len(unchanged_df),
        len(new_skus_df),
    )


def generate_marketing_spend_jsonl(daily_cat_revenue: pd.DataFrame, rng: np.random.Generator):
    """Generate daily channel-level ad spend in JSON Lines (NDJSON) format.

    Outputs one JSON object per line (splittable NDJSON) for optimal parallel
    ingestion with Databricks Auto Loader. Daily category budgets are scaled to
    14%–22% of observed category revenue so downstream blended ROAS lands in a
    realistic ~4.5x–7x range, and funnel metrics satisfy `1 <= clicks <= impressions`.

    Args:
        daily_cat_revenue (pd.DataFrame): Daily purchase revenue per known
            category with columns `["event_date", "main_category", "total_revenue"]`.
        rng (np.random.Generator): Seeded NumPy random generator.

    Returns:
        None: Writes `marketing_spend.json` (NDJSON) to `BATCH_1_DIR`.
    """
    logger.info("Generating marketing_spend.json (JSON Lines)...")

    records = []
    for row in daily_cat_revenue.itertuples(index=False):
        # Allocate 14%-22% of real category revenue as daily ad budget (~4.5x-7x blended ROAS)
        if row.total_revenue > 0:
            daily_budget = row.total_revenue * rng.uniform(0.14, 0.22)
        else:
            daily_budget = rng.uniform(50.0, 250.0)

        for channel, (share, base_cpm, ctr_lo, ctr_hi) in CHANNELS.items():
            # Introduce +-20% daily spend variance per channel with a $10 minimum spend
            spend = round(max(10.0, daily_budget * share * rng.uniform(0.80, 1.20)), 2)
            cpm = base_cpm * rng.uniform(0.85, 1.15)
            impressions = max(100, int(round((spend / cpm) * 1000)))
            ctr = rng.uniform(ctr_lo, ctr_hi)
            # Clamp clicks so CTR never exceeds 100%
            clicks = max(1, min(impressions, int(round(impressions * ctr))))

            records.append({
                "spend_date": row.event_date,
                "main_category": row.main_category,
                "channel": channel,
                "spend_usd": spend,
                "impressions": impressions,
                "clicks": clicks,
            })

    out_path = BATCH_1_DIR / "marketing_spend.json"
    with out_path.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")

    logger.info("Saved %s (%d JSON Lines records)", out_path, len(records))


def main():
    """Orchestrate output directory creation, Parquet scanning, and synthetic file generation.

    Initializes the deterministic random generator, scans all raw clickstream
    Parquet partitions, and writes the ERP cost CSVs (v1 & v2) and marketing
    spend NDJSON file to their respective batch output folders.

    Returns:
        None
    """
    BATCH_1_DIR.mkdir(parents=True, exist_ok=True)
    BATCH_2_DIR.mkdir(parents=True, exist_ok=True)

    rng = np.random.default_rng(SEED)

    b1_products, b2_only_products, daily_cat_rev, b2_min_date = (
        extract_aggregates_from_parquet(PARQUET_DIR)
    )
    generate_erp_files(b1_products, b2_only_products, b2_min_date, rng)
    generate_marketing_spend_jsonl(daily_cat_rev, rng)

    logger.info("All offline sources generated successfully!")


if __name__ == "__main__":
    main()
