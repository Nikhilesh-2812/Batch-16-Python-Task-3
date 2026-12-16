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

import pandas as pd  # DataFrames for all the wrangling
from sqlalchemy import Engine, create_engine  # database connection


# =====================================================================
# PROJECT PATHS AND CONSTANTS
# =====================================================================
# The project folder: this file is in src/, so one level up is the project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Location of the settings file, built from the project root
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"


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
# PIPELINE : Runs the schema and input-reading steps using an engine
#            that is already connected
# =====================================================================
def run_pipeline(engine: Engine, config: configparser.ConfigParser) -> None:
    """Run the first part of the pipeline: configuration, schema and input files."""
    rules = load_business_rules(config)  # business thresholds as numbers
    logging.info("Business rules loaded: %s", rules)

    # PART A : make sure the three target tables exist
    logging.info("step_2: Creating target tables started")
    init_schema(engine, PROJECT_ROOT / config["paths"]["sql_init_file"])
    logging.info("step_2: Target tables ready - completed successfully.")

    # PART B : read the three input files
    logging.info("step_3: Reading input files started")
    read_input_files(PROJECT_ROOT / config["paths"]["incoming_dir"])
    logging.info("step_3: Reading input files completed successfully.")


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
