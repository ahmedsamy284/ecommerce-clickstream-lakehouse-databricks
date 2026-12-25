import json
import logging
from pathlib import Path

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Configuration & Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("offline_data_generator")

SEED = 42
BASE_DIR = Path(__file__).resolve().parent
PARQUET_DIR = BASE_DIR / "clickstream_events"
OUTPUT_DIR = BASE_DIR / "generated_output"
BATCH_1_DIR = OUTPUT_DIR / "batch_1_initial"
BATCH_2_DIR = OUTPUT_DIR / "batch_2_later"

BATCH_1_FILES = {f"{i:04d}.parquet" for i in range(8)}  # 0000 -> 0007
BATCH_2_FILES = {"0008.parquet", "0009.parquet"}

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

# Channel profiles: (budget_share, avg_cpm_usd, ctr_low, ctr_high)
CHANNELS = {
    "Google_Ads":      (0.40, 12.0, 0.025, 0.055),
    "Meta_Ads":        (0.32,  9.5, 0.015, 0.035),
    "TikTok_Ads":      (0.18,  7.0, 0.010, 0.028),
    "Email_Marketing": (0.10,  2.5, 0.045, 0.095),
}


def extract_aggregates_from_parquet(parquet_dir: Path):
    """
    Scan all 10 Parquet files sequentially using column pruning to keep RAM usage low.
    Returns:
      - batch1_products: DataFrame [product_id, avg_price] seen in 0000-0007
      - batch2_only_products: DataFrame [product_id, avg_price] seen ONLY in 0008-0009
      - daily_cat_revenue: DataFrame [event_date, main_category, total_revenue]
      - batch2_min_date: str (YYYY-MM-DD) for realistic v2 effective_date
    """
    parquet_files = sorted(parquet_dir.glob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No parquet files found in: {parquet_dir}")

    logger.info("Found %d parquet files. Starting memory-safe scan...", len(parquet_files))

    needed_cols = ["event_time", "event_type", "product_id", "category_code", "price"]

    b1_prod_parts = []
    b2_prod_parts = []
    rev_parts = []
    batch2_dates = []

    for pf in parquet_files:
        logger.info("Processing %s ...", pf.name)
        df = pd.read_parquet(pf, columns=needed_cols)

        # 1. Fast date extraction (avoid parsing 3.6M timestamps per file if string)
        if pd.api.types.is_datetime64_any_dtype(df["event_time"]):
            event_dates = df["event_time"].dt.strftime("%Y-%m-%d")
        else:
            event_dates = df["event_time"].astype(str).str.slice(0, 10)

        if pf.name in BATCH_2_FILES:
            batch2_dates.append(event_dates.min())

        # 2. Extract main_category (first segment before '.')
        main_cat = (
            df["category_code"]
            .fillna("unknown")
            .astype(str)
            .str.split(".")
            .str[0]
            .replace({"": "unknown", "None": "unknown", "nan": "unknown"})
        )

        # 3. Pre-aggregate product prices (valid positive prices only)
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

        # 4. Pre-aggregate daily revenue per main_category (exclude 'unknown' for ad spend)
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

        # Explicitly release memory before next file
        del df, df_rev, event_dates, main_cat, prod_agg, rev_agg

    # Combine Batch 1 products
    b1_all = (
        pd.concat(b1_prod_parts, ignore_index=True)
        .groupby("product_id", as_index=False)
        .agg(price_sum=("price_sum", "sum"), price_cnt=("price_cnt", "sum"))
    )
    b1_all["avg_price"] = b1_all["price_sum"] / b1_all["price_cnt"]
    batch1_products = b1_all[["product_id", "avg_price"]].copy()

    # Combine Batch 2 products and isolate brand-new SKUs not present in Batch 1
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

    # Combine daily category revenue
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
    """Assign deterministic suppliers and realistic unit costs (55%-78% of avg selling price)."""
    n = len(products_df)
    supplier_indices = rng.integers(0, len(SUPPLIERS), size=n)
    cost_ratios = rng.uniform(0.55, 0.78, size=n)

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
    """
    Generate:
      - product_erp_costs_v1.csv (Batch 1 initial load)
      - product_erp_costs_v2.csv (Batch 2 incremental: 15% changed + 5% unchanged + new SKUs)
    """
    logger.info("Generating ERP cost files (v1 & v2)...")

    erp_v1 = build_erp_dataframe(batch1_products, effective_date="2019-10-01", rng=rng)

    # Sample 20% of v1 products without replacement: 15% changed + 5% unchanged
    n_v1 = len(erp_v1)
    n_changed = int(round(n_v1 * 0.15))
    n_unchanged = int(round(n_v1 * 0.05))

    sampled_idx = rng.choice(n_v1, size=n_changed + n_unchanged, replace=False)
    changed_idx = sampled_idx[:n_changed]
    unchanged_idx = sampled_idx[n_changed:]

    # 1. Changed records (15%): adjust unit_cost_usd by +-5% to +-18%
    changed_df = erp_v1.iloc[changed_idx].copy()
    directions = rng.choice([-1.0, 1.0], size=n_changed)
    pct_delta = rng.uniform(0.05, 0.18, size=n_changed)
    new_costs = np.round(changed_df["unit_cost_usd"].to_numpy() * (1.0 + directions * pct_delta), 2)
    new_costs = np.clip(new_costs, 0.50, None)

    # Guarantee the new cost strictly differs from old cost after rounding
    same_mask = new_costs == changed_df["unit_cost_usd"].to_numpy()
    new_costs = np.where(same_mask, np.round(changed_df["unit_cost_usd"].to_numpy() + 0.50, 2), new_costs)

    changed_df["unit_cost_usd"] = new_costs
    changed_df["effective_date"] = batch2_effective_date

    # 2. Unchanged records (5%): identical business attributes, new extract date (tests SCD2 Idempotency)
    unchanged_df = erp_v1.iloc[unchanged_idx].copy()
    unchanged_df["effective_date"] = batch2_effective_date

    # 3. Brand-new SKUs from Batch 2 (tests pure INSERT path in MERGE)
    parts_v2 = [changed_df, unchanged_df]
    if not batch2_only_products.empty:
        new_skus_df = build_erp_dataframe(
            batch2_only_products, effective_date=batch2_effective_date, rng=rng
        )
        parts_v2.append(new_skus_df)
    else:
        new_skus_df = pd.DataFrame()

    erp_v2 = (
        pd.concat(parts_v2, ignore_index=True)
        .sample(frac=1.0, random_state=SEED)  # Shuffle rows like a real ERP delta extract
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
    """
    Generate marketing_spend.json in JSON Lines (NDJSON) format.
    Spend is scaled proportionally to real daily category revenue so ROAS values are realistic.
    """
    logger.info("Generating marketing_spend.json (JSON Lines)...")

    records = []
    for row in daily_cat_revenue.itertuples(index=False):
        # Target total ad spend ~14%-22% of daily category revenue (implies ~4.5x-7x blended ROAS)
        if row.total_revenue > 0:
            daily_budget = row.total_revenue * rng.uniform(0.14, 0.22)
        else:
            daily_budget = rng.uniform(50.0, 250.0)

        for channel, (share, base_cpm, ctr_lo, ctr_hi) in CHANNELS.items():
            # Add channel-level daily variance (+-20%)
            spend = round(max(10.0, daily_budget * share * rng.uniform(0.80, 1.20)), 2)
            cpm = base_cpm * rng.uniform(0.85, 1.15)
            impressions = max(100, int(round((spend / cpm) * 1000)))
            ctr = rng.uniform(ctr_lo, ctr_hi)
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