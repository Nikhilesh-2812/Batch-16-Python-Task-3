#######################################################################
# Script Name   : wrangle_pharma_sales.py
# Objective     : Wrangle three pharma data sources (ERP orders, field sales
#                 adjustments, drug pricing master) into clean, analysis-ready
#                 PostgreSQL tables. Standardises text, removes duplicates,
#                 quarantines invalid orders, enriches orders with pricing and
#                 field overrides, applies business rules (rebate cap, cold-chain
#                 fee, revenue tier), builds a territory summary and loads all
#                 three result tables in one transaction.
# Created By    : Nikhilesh
# Created Date  : 16-12-26
# Modified Date : NIL
# Modified By   : NIL
#
# Comments (inputs we need to pass):
#   1. config/settings.ini  - [database]       host, port, dbname, user, password
#                             [paths]          incoming_dir, sql_init_file, log_file
#                             [business_rules] max_allowed_rebate_pct,
#                                              cold_chain_surcharge_per_vial,
#                                              platinum_order_threshold,
#                                              gold_order_threshold
#   2. sql/create_wrangled_tables.sql - creates the 3 target tables
#   3. data/incoming/erp_pharmacy_orders.csv      - raw ERP orders
#      data/incoming/field_sales_adjustments.csv  - field overrides
#      data/incoming/drug_pricing_master.csv      - drug price catalogue
#   No command-line arguments are needed. Run with:
#   python src/wrangle_pharma_sales.py
#######################################################################

# Pseudocode:
#
#   Step 1 : Read settings.ini and start logging.
#   Step 2 : Connect to PostgreSQL and create the three target tables.
#   Step 3 : Read the three CSV files (ERP orders, adjustments, pricing).
#   Step 4 : Standardise the text and remove duplicate orders (keep the last).
#   Step 5 : Move invalid orders to quarantine (missing HCP, bad quantity,
#            unknown drug).
#   Step 6 : Join pricing and adjustments, drop cancelled orders, fix the
#            dates and calculate the rebate and revenue.
#   Step 7 : Summarise the billable orders by territory.
#   Step 8 : Reload the three tables in one transaction.
#   Step 9 : Exit with code 0 on success (1 on failure).


# =====================================================================
# IMPORTS
# =====================================================================
import configparser  # reads the settings.ini file
import logging  # writes log messages instead of print()
import sys  # gives access to stdout and to sys.exit()
from datetime import datetime  # used for the date in the log file name
from pathlib import Path  # builds file paths that work on any operating system

import numpy as np  # np.nan for missing values, np.where / np.select for rules
import pandas as pd  # DataFrames for all the wrangling
from sqlalchemy import Engine, create_engine, text  # database connection and SQL


# =====================================================================
# PROJECT PATHS AND CONSTANTS
# =====================================================================
# The project folder: this file is in src/, so one level up is the project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Location of the settings file, built from the project root
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"

# Columns of wrangled_specialty_sales, in table order (processed_at is filled by the database)
SALES_COLUMNS = [
    "order_id", "hcp_id", "hcp_name", "territory", "drug_code", "brand_name",
    "therapeutic_area", "requires_cold_chain", "vials_qty", "wac_unit_price",
    "applied_rebate_pct", "gross_amount", "rebate_amount", "cold_chain_fee",
    "final_net_revenue", "order_date", "order_status", "revenue_tier",
]

# Columns of quarantine_rejected_orders (quarantine_id and quarantined_at are filled by the database)
QUARANTINE_COLUMNS = [
    "raw_order_id", "raw_hcp_id", "raw_drug_code", "raw_vials_qty", "rejection_reason",
]

# Columns of territory_performance_summary (updated_at is filled by the database)
SUMMARY_COLUMNS = [
    "territory", "total_valid_orders", "delivered_orders", "total_vials_sold",
    "cold_chain_vials", "total_net_revenue", "avg_order_revenue",
]


# =====================================================================
# PART A : Reads the database, path and business-rule settings
#          from config/settings.ini
# =====================================================================
def load_config() -> configparser.ConfigParser:
    """Read settings.ini and fail clearly if it is missing."""
    config = configparser.ConfigParser()  # empty settings holder
    # read() returns the list of files it managed to read; empty list = file missing
    if not config.read(CONFIG_FILE, encoding="utf-8"):
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")
    return config


# =====================================================================
# PART A : Converts the [business_rules] section into a dictionary of
#          numbers (the config file stores everything as text)
# =====================================================================
def load_business_rules(config: configparser.ConfigParser) -> dict[str, float]:
    """Return the business thresholds as floats."""
    section = config["business_rules"]  # the [business_rules] section
    return {
        "max_allowed_rebate_pct": section.getfloat("max_allowed_rebate_pct"),
        "cold_chain_surcharge_per_vial": section.getfloat("cold_chain_surcharge_per_vial"),
        "platinum_order_threshold": section.getfloat("platinum_order_threshold"),
        "gold_order_threshold": section.getfloat("gold_order_threshold"),
    }


# =====================================================================
# PART A : Sends every log message to both the terminal and the log file
# =====================================================================
def setup_logging(log_file: Path) -> None:
    """Configure logging to stdout and to the log file."""
    log_file.parent.mkdir(parents=True, exist_ok=True)  # create logs/ if it is missing
    logging.basicConfig(
        level=logging.INFO,  # show INFO, WARNING and ERROR messages
        format="%(asctime)s | %(levelname)s | %(message)s",  # required log layout
        handlers=[
            logging.StreamHandler(sys.stdout),  # destination 1: the terminal
            logging.FileHandler(log_file, encoding="utf-8"),  # destination 2: the log file
        ],
    )


# =====================================================================
# PART A : Builds the connection URL, creates the SQLAlchemy engine
#          and tests that the database can be reached
# =====================================================================
def create_db_engine(config: configparser.ConfigParser) -> Engine:
    """Build the engine and check that the database is reachable."""
    db = config["database"]  # the [database] section
    # Connection address: postgresql+driver://user:password@host:port/database
    url = (
        f"postgresql+psycopg2://{db['user']}:{db['password']}"
        f"@{db['host']}:{db['port']}/{db['dbname']}"
    )
    try:
        engine = create_engine(url)  # prepares the connection manager (no login yet)
        with engine.connect():  # real login: a wrong password or stopped server fails here
            logging.info("Connected to database: %s", db["dbname"])
    except Exception:
        logging.exception("Could not connect to the database")  # logs the full error
        raise  # stop: nothing can run without a database
    return engine


# =====================================================================
# PART A : Runs create_wrangled_tables.sql in one transaction so the three
#          target tables exist before any transformation starts
# =====================================================================
def init_schema(engine: Engine, sql_file_path: Path) -> None:
    """Create the three target tables if they do not exist."""
    if not sql_file_path.exists():  # fail clearly if the SQL file is missing
        raise FileNotFoundError(f"SQL file not found: {sql_file_path}")
    sql_script = sql_file_path.read_text(encoding="utf-8")  # file -> one text string
    with engine.begin() as conn:  # transaction: all statements saved, or none
        conn.exec_driver_sql(sql_script)  # send the raw SQL to PostgreSQL
    logging.info("Successfully executed SQL script: %s", sql_file_path.name)


# =====================================================================
# PART B : Reads the three incoming CSV files into DataFrames.
#          dtype=str keeps every value as text so nothing is changed
#          silently (numbers are converted later, on purpose)
# =====================================================================
def read_input_files(incoming_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Return (erp_orders, field_adjustments, drug_pricing)."""
    paths = {
        "erp": incoming_dir / "erp_pharmacy_orders.csv",
        "adjustments": incoming_dir / "field_sales_adjustments.csv",
        "pricing": incoming_dir / "drug_pricing_master.csv",
    }
    for path in paths.values():  # check all three files exist before reading any
        if not path.exists():
            raise FileNotFoundError(f"Input file not found: {path}")

    erp = pd.read_csv(paths["erp"], dtype=str)  # raw ERP orders
    adjustments = pd.read_csv(paths["adjustments"], dtype=str)  # field overrides
    pricing = pd.read_csv(paths["pricing"], dtype=str)  # drug price catalogue

    logging.info(
        "Rows read - erp_pharmacy_orders: %d | field_sales_adjustments: %d | drug_pricing_master: %d",
        len(erp), len(adjustments), len(pricing),
    )
    return erp, adjustments, pricing


# =====================================================================
# PART B : Standardises the text in every column of a DataFrame:
#          trim spaces, UPPERCASE the chosen columns, blank -> NaN
# =====================================================================
def standardize_text_columns(df: pd.DataFrame, upper_columns: list[str]) -> pd.DataFrame:
    """Return a cleaned copy of df."""
    df = df.copy()  # never change the caller's DataFrame
    for column in df.columns:
        cleaned = df[column].astype("string").str.strip()  # remove leading/trailing spaces
        if column in upper_columns:  # identifiers and categories become UPPERCASE
            cleaned = cleaned.str.upper()
        df[column] = cleaned.replace("", np.nan)  # empty or whitespace-only text -> missing value
    return df


# =====================================================================
# PART B : Removes duplicate rows for a key column, keeping the LAST
#          occurrence (the latest entry wins), and logs how many were removed
# =====================================================================
def drop_duplicate_keys(df: pd.DataFrame, key: str, label: str) -> pd.DataFrame:
    """Keep only the last row for each value of key."""
    before = len(df)  # row count before
    df = df.drop_duplicates(subset=[key], keep="last")  # later rows replace earlier ones
    logging.info("%s: %d duplicate row(s) removed on %s (kept last)", label, before - len(df), key)
    return df


# =====================================================================
# PART B : Standardises the pricing master and gives its columns proper
#          types (price -> number, cold-chain flag -> True/False)
# =====================================================================
def prepare_pricing_master(pricing_raw: pd.DataFrame) -> pd.DataFrame:
    """Return a clean pricing catalogue with one row per drug_code."""
    pricing = standardize_text_columns(pricing_raw, upper_columns=["drug_code"])
    pricing["wac_unit_price"] = pd.to_numeric(pricing["wac_unit_price"]).astype(float)  # text -> number
    # "True"/"False" text -> real boolean (anything that is not TRUE becomes False)
    pricing["requires_cold_chain"] = (
        pricing["requires_cold_chain"].str.upper().eq("TRUE").fillna(False).astype(bool)
    )
    # one price row per drug, so joining later can never multiply order rows
    return drop_duplicate_keys(pricing, "drug_code", "drug_pricing_master")


# =====================================================================
# PART B : Quarantine gate. Applies the 3 rules IN ORDER to every order
#          (the first rule that fails gives the rejection reason).
#          Returns (valid_orders, quarantined_orders).
# =====================================================================
def quarantine_invalid_orders(
    erp: pd.DataFrame, pricing: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split the ERP orders into valid orders and quarantined orders."""
    # vials_qty text -> number; text that is not a number becomes NaN (and is rejected by rule 2)
    quantity = pd.to_numeric(erp["vials_qty"], errors="coerce")
    known_drugs = set(pricing["drug_code"])  # every drug code in the master catalogue

    # One yes/no test per rule, in the order the rules must be checked
    conditions = [
        erp["hcp_id"].isna().to_numpy(),  # Rule 1: missing HCP ID
        (quantity.isna() | (quantity <= 0)).to_numpy(),  # Rule 2: null or non-positive quantity
        (~erp["drug_code"].isin(known_drugs)).to_numpy(),  # Rule 3: drug code unknown or missing
    ]
    reasons = [
        "Missing mandatory HCP ID",
        "Invalid non-positive vial quantity",
        "Unknown or missing drug code",
    ]
    # np.select picks the FIRST rule that is true for each row; "" means the row is valid
    rejection_reason = np.select(conditions, reasons, default="")
    is_rejected = rejection_reason != ""  # True for quarantined rows

    # Quarantined rows, mapped to the quarantine table's columns
    rejected = erp.loc[is_rejected]
    quarantine = pd.DataFrame(
        {
            "raw_order_id": rejected["order_id"],
            "raw_hcp_id": rejected["hcp_id"],
            "raw_drug_code": rejected["drug_code"],
            "raw_vials_qty": rejected["vials_qty"],
            "rejection_reason": rejection_reason[is_rejected],
        }
    ).reset_index(drop=True)

    # Valid rows continue through the pipeline
    valid = erp.loc[~is_rejected].reset_index(drop=True)

    # Log every quarantined order so the reason is traceable
    for row in quarantine.itertuples():
        logging.warning("Quarantined %s: %s", row.raw_order_id, row.rejection_reason)
    logging.info("Quarantine gate: %d valid order(s), %d quarantined", len(valid), len(quarantine))
    return valid, quarantine[QUARANTINE_COLUMNS]


# =====================================================================
# PART C : Converts dates written in mixed formats (2026-12-01 and
#          03/12/2026) into proper calendar dates.
#          NOTE: dayfirst=True on ISO dates would flip month and day
#          (2026-12-01 -> 12 January), so ISO dates are parsed separately.
# =====================================================================
def parse_mixed_dates(raw_dates: pd.Series) -> pd.Series:
    """Return a Series of datetime.date values."""
    text_dates = raw_dates.astype("string").str.strip()  # make sure we are working with clean text
    is_iso = text_dates.str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)  # True for YYYY-MM-DD values
    iso_dates = pd.to_datetime(text_dates[is_iso], format="ISO8601")  # year-first, no flipping
    # remaining formats (DD/MM/YYYY): format='mixed' with dayfirst=True as the handout asks
    other_dates = pd.to_datetime(text_dates[~is_iso], format="mixed", dayfirst=True)
    # join both parts, restore the original row order and keep only the calendar date
    return pd.concat([iso_dates, other_dates]).sort_index().dt.date


# =====================================================================
# PART C : Relational merge. LEFT JOINs attach pricing details and field
#          adjustments to each valid ERP order. A LEFT JOIN starts from the
#          ERP orders, so orphan adjustments (orders that do not exist) are
#          dropped cleanly without creating empty ERP rows.
# =====================================================================
def merge_sources(
    valid: pd.DataFrame, pricing: pd.DataFrame, adjustments: pd.DataFrame
) -> pd.DataFrame:
    """Return the valid orders enriched with pricing and adjustment columns."""
    # Join 1: pricing details by drug_code (many orders -> one price row)
    orders = valid.merge(
        pricing[["drug_code", "brand_name", "therapeutic_area", "wac_unit_price", "requires_cold_chain"]],
        on="drug_code",
        how="left",
        validate="many_to_one",  # raises an error if the join would duplicate orders
    )
    # Join 2: field adjustments by order_id (one order -> at most one adjustment row)
    orders = orders.merge(
        adjustments[["order_id", "override_rebate_pct", "override_status", "sales_rep_notes"]],
        on="order_id",
        how="left",
        validate="one_to_one",
    )
    # Report adjustments that match no valid order (they are dropped by the LEFT JOIN)
    orphans = sorted(set(adjustments["order_id"]) - set(valid["order_id"]))
    logging.info("Orphan field adjustment(s) dropped: %d %s", len(orphans), orphans)
    return orders


# =====================================================================
# PART C : Works out the effective order status (field override wins over
#          the ERP status) and removes CANCELLED orders from billing
# =====================================================================
def resolve_status_and_filter(orders: pd.DataFrame) -> pd.DataFrame:
    """Add order_status and drop cancelled orders."""
    # use override_status when present, otherwise the ERP status
    orders["order_status"] = orders["override_status"].fillna(orders["erp_status"])
    is_cancelled = orders["order_status"] == "CANCELLED"  # True for orders to exclude
    logging.info("Cancelled order(s) excluded from billing: %d", int(is_cancelled.sum()))
    return orders.loc[~is_cancelled].copy()


# =====================================================================
# PART C : Works out the rebate to apply: the field override if present,
#          otherwise the ERP rebate, otherwise 0.0 - then caps it at the
#          maximum allowed by the contract (max_allowed_rebate_pct)
# =====================================================================
def resolve_rebate(orders: pd.DataFrame, max_allowed_rebate_pct: float) -> pd.DataFrame:
    """Add applied_rebate_pct."""
    override = pd.to_numeric(orders["override_rebate_pct"])  # field override (text -> number)
    erp_rebate = pd.to_numeric(orders["erp_rebate_pct"])  # ERP rebate (text -> number)
    base_rebate = override.fillna(erp_rebate).fillna(0.0)  # override, else ERP, else 0.0
    clamped = int((base_rebate > max_allowed_rebate_pct).sum())  # how many exceed the ceiling
    # applied = min(base_rebate, ceiling)
    orders["applied_rebate_pct"] = base_rebate.clip(upper=max_allowed_rebate_pct).astype(float)
    logging.info("Rebate(s) capped at %.1f%%: %d", max_allowed_rebate_pct, clamped)
    return orders


# =====================================================================
# PART C : Vectorised revenue calculations (whole columns at once, no loops)
#          gross -> rebate -> cold-chain fee -> final net revenue -> tier
# =====================================================================
def compute_revenue(orders: pd.DataFrame, rules: dict[str, float]) -> pd.DataFrame:
    """Add gross_amount, rebate_amount, cold_chain_fee, final_net_revenue, revenue_tier."""
    # Gross revenue = vials x list price
    orders["gross_amount"] = (orders["vials_qty"] * orders["wac_unit_price"]).round(2)
    # Rebate deduction = gross x rebate% / 100
    orders["rebate_amount"] = (
        orders["gross_amount"] * orders["applied_rebate_pct"] / 100.0
    ).round(2)
    # Cold-chain fee = surcharge per vial, only for drugs that need cold chain
    orders["cold_chain_fee"] = np.where(
        orders["requires_cold_chain"],
        (orders["vials_qty"] * rules["cold_chain_surcharge_per_vial"]).round(2),
        0.00,
    )
    # Net revenue = gross - rebate + cold-chain fee
    orders["final_net_revenue"] = (
        orders["gross_amount"] - orders["rebate_amount"] + orders["cold_chain_fee"]
    ).round(2)
    # Revenue tier: PLATINUM >= platinum threshold, GOLD >= gold threshold, else STANDARD
    orders["revenue_tier"] = np.select(
        [
            orders["final_net_revenue"] >= rules["platinum_order_threshold"],
            orders["final_net_revenue"] >= rules["gold_order_threshold"],
        ],
        ["PLATINUM", "GOLD"],
        default="STANDARD",
    )
    return orders


# =====================================================================
# PART C : Runs all the enrichment and business-rule steps in order and
#          returns the final billable orders
# =====================================================================
def transform_orders(
    valid: pd.DataFrame,
    pricing: pd.DataFrame,
    adjustments: pd.DataFrame,
    rules: dict[str, float],
) -> pd.DataFrame:
    """Return the billable orders in the layout of wrangled_specialty_sales."""
    orders = merge_sources(valid, pricing, adjustments)  # 1. LEFT JOINs
    orders = resolve_status_and_filter(orders)  # 2. effective status, drop CANCELLED
    orders["order_date"] = parse_mixed_dates(orders["order_date"])  # 3. harmonise dates
    orders["vials_qty"] = pd.to_numeric(orders["vials_qty"]).astype(int)  # quantity text -> whole number
    orders = resolve_rebate(orders, rules["max_allowed_rebate_pct"])  # 4. rebate + cap
    orders = compute_revenue(orders, rules)  # 5. revenue columns and tier
    orders["requires_cold_chain"] = orders["requires_cold_chain"].astype(bool)  # plain True/False
    sales = orders[SALES_COLUMNS].reset_index(drop=True)  # keep only the table's columns, in order
    logging.info("Billable order(s) after transformation: %d", len(sales))
    return sales


# =====================================================================
# PART D : Territory rollup. Groups the billable orders by territory and
#          calculates the performance metrics for each territory
# =====================================================================
def build_territory_summary(sales: pd.DataFrame) -> pd.DataFrame:
    """Return one summary row per territory."""
    # helper columns so that every metric becomes a simple sum or count
    work = sales.assign(
        is_delivered=(sales["order_status"] == "DELIVERED").astype(int),  # 1 if delivered
        cold_vials=np.where(sales["requires_cold_chain"], sales["vials_qty"], 0),  # vials needing cold chain
    )
    summary = work.groupby("territory", as_index=False).agg(
        total_valid_orders=("order_id", "count"),  # number of orders
        delivered_orders=("is_delivered", "sum"),  # orders with status DELIVERED
        total_vials_sold=("vials_qty", "sum"),  # all vials
        cold_chain_vials=("cold_vials", "sum"),  # vials requiring cold chain
        total_net_revenue=("final_net_revenue", "sum"),  # revenue
    )
    summary["total_net_revenue"] = summary["total_net_revenue"].round(2)  # 2 decimal places
    # average revenue per order = total revenue / number of orders
    summary["avg_order_revenue"] = (
        summary["total_net_revenue"] / summary["total_valid_orders"]
    ).round(2)
    logging.info("Territory summary rows: %d", len(summary))
    return summary[SUMMARY_COLUMNS]


# =====================================================================
# PART E : Idempotent persistence. In ONE transaction it empties the three
#          target tables and reloads them, so a re-run always gives the same
#          result. If anything fails, nothing is changed.
# =====================================================================
def persist_results(
    engine: Engine,
    sales: pd.DataFrame,
    quarantine: pd.DataFrame,
    summary: pd.DataFrame,
) -> None:
    """Truncate and reload the three target tables."""
    with engine.begin() as conn:  # transaction: commit on success, rollback on error
        # Step 1: remove all existing rows (RESTART IDENTITY restarts quarantine_id at 1)
        conn.execute(
            text(
                "TRUNCATE TABLE wrangled_specialty_sales, quarantine_rejected_orders, "
                "territory_performance_summary RESTART IDENTITY"
            )
        )
        # Step 2: append the new DataFrames into their tables
        sales.to_sql(name="wrangled_specialty_sales", con=conn, if_exists="append", index=False)
        quarantine.to_sql(name="quarantine_rejected_orders", con=conn, if_exists="append", index=False)
        summary.to_sql(name="territory_performance_summary", con=conn, if_exists="append", index=False)
    # Log how many records went into each table
    logging.info("Loaded %d record(s) into wrangled_specialty_sales", len(sales))
    logging.info("Loaded %d record(s) into quarantine_rejected_orders", len(quarantine))
    logging.info("Loaded %d record(s) into territory_performance_summary", len(summary))


# =====================================================================
# PIPELINE : Runs Part A (schema) to Part E in order, using an engine
#            that is already connected
# =====================================================================
def run_pipeline(engine: Engine, config: configparser.ConfigParser) -> None:
    """Run the full wrangling pipeline."""
    rules = load_business_rules(config)  # business thresholds as numbers

    # PART A : make sure the three target tables exist
    logging.info("step_2: Creating target tables started")
    init_schema(engine, PROJECT_ROOT / config["paths"]["sql_init_file"])
    logging.info("step_2: Target tables ready - completed successfully.")

    # PART B : read, standardise, deduplicate and quarantine
    logging.info("step_3: Reading input files started")
    erp_raw, adjustments_raw, pricing_raw = read_input_files(PROJECT_ROOT / config["paths"]["incoming_dir"])
    logging.info("step_3: Reading input files completed successfully.")

    logging.info("step_4: Standardisation and deduplication started")
    erp = standardize_text_columns(
        erp_raw, ["order_id", "hcp_id", "hcp_name", "drug_code", "territory", "erp_status"]
    )
    adjustments = standardize_text_columns(adjustments_raw, ["order_id", "override_status"])
    pricing = prepare_pricing_master(pricing_raw)
    erp = drop_duplicate_keys(erp, "order_id", "erp_pharmacy_orders")  # 9 raw lines -> 8 orders
    adjustments = adjustments.dropna(subset=["order_id"])  # an adjustment without an order_id cannot be matched
    adjustments = drop_duplicate_keys(adjustments, "order_id", "field_sales_adjustments")
    logging.info("step_4: Standardisation and deduplication completed successfully.")

    logging.info("step_5: Quarantine gate started")
    valid, quarantine = quarantine_invalid_orders(erp, pricing)
    logging.info("step_5: Quarantine gate completed successfully.")

    # PART C : enrichment and business rules
    logging.info("step_6: Enrichment and business rules started")
    sales = transform_orders(valid, pricing, adjustments, rules)
    logging.info("step_6: Enrichment and business rules completed successfully.")

    # PART D : territory rollup
    logging.info("step_7: Territory rollup started")
    summary = build_territory_summary(sales)
    logging.info("step_7: Territory rollup completed successfully.")

    # PART E : idempotent load into PostgreSQL
    logging.info("step_8: Loading results into PostgreSQL started")
    persist_results(engine, sales, quarantine, summary)
    logging.info("step_8: Loading results completed successfully.")


# =====================================================================
# MAIN : Sets up configuration, logging and the database connection, runs
#        the pipeline and returns the exit code (0 = success, 1 = failure)
# =====================================================================
def main() -> int:
    # PART A : configuration and logging
    config = load_config()
    # Log file name = script name + today's date, e.g. wrangle_pharma_sales_20261216.log
    log_dir = (PROJECT_ROOT / config["paths"]["log_file"]).parent
    log_file = log_dir / f"{Path(__file__).stem}_{datetime.now().strftime('%Y%m%d')}.log"
    setup_logging(log_file)
    logging.info(
        "wrangle_pharma_sales.py started at %s", datetime.now().strftime("%d/%m/%Y %H:%M:%S")
    )
    logging.info("step_1: Configuration loaded and logging initialised - completed successfully.")

    try:
        # PART A : database connection, then the whole pipeline
        engine = create_db_engine(config)
        run_pipeline(engine, config)
    except Exception:
        logging.exception("Pipeline failed - no changes were saved by the load step")
        return 1  # non-zero exit code tells the caller that the run failed
    logging.info("Pipeline finished successfully.")
    return 0  # exit code 0 = success


# =====================================================================
# SCRIPT START : Runs main() only when this file is run directly and
#                passes its return value to the operating system as the
#                exit status
# =====================================================================
if __name__ == "__main__":
    sys.exit(main())
