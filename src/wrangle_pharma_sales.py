##############################################################################
# Script Name   : wrangle_pharma_sales.py
# Objective     : Clean and merge pharmacy orders, field sales adjustments and
#                 drug pricing, quarantine bad records, calculate net revenue
#                 and load the results into the database.
# Created By    : Priyanka U
# Created Date  : 17/12/2026
# Modified Date :
# Modified By   :
##############################################################################

# Pseudocode
# Step 1 : Read the configuration and set up logging.
# Step 2 : Connect to PostgreSQL (use SQLite if it is unreachable).
# Step 3 : Create the three target tables if they do not exist.
# Step 4 : Read and standardize the three CSV files.
# Step 5 : Remove duplicate orders and quarantine invalid records.
# Step 6 : Merge pricing and overrides, drop cancelled orders, and calculate
#          rebate, cold-chain fee, net revenue and revenue tier.
# Step 7 : Summarize sales by territory.
# Step 8 : Replace the table data in a single transaction.
# Step 9 : Validate the row counts in the tables.


# Standard library: settings file, logging, exit codes, timing and file paths.
import configparser
import logging
import sys
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

# Third-party: numpy and pandas for data work, sqlalchemy for the database.
import numpy as np
import pandas as pd
from sqlalchemy import URL, create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError

##############################################################################
# PART A : Configuration, Logging and Schema Setup
##############################################################################
# ---------- Paths and constants ----------
# Paths are built from this file's location, so the script runs from any folder.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = PROJECT_ROOT / "config" / "settings.ini"
# The log folder is fixed so that reading the configuration can be logged too.
LOG_DIR = PROJECT_ROOT / "logs"
SCRIPT_NAME = Path(__file__).stem
TIME_FORMAT = "%d/%m/%Y %H:%M:%S"
# The three output tables that are emptied and reloaded on every run.
TARGET_TABLES = (
    "wrangled_specialty_sales",
    "quarantine_rejected_orders",
    "territory_performance_summary",
)

# A named logger, used instead of print() as the PDF requires.
logger = logging.getLogger("wrangle_pharma_sales")


# ---------- Logging ----------
class StepTracker(logging.Filter):
    """Count warnings and errors, and prefix them with the current step."""

    def __init__(self) -> None:
        super().__init__()
        self.current = None
        self.warnings = 0
        self.errors = 0

    # Python calls this for every message; returning True keeps the message.
    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno >= logging.WARNING:
            if record.levelno >= logging.ERROR:
                self.errors += 1
            else:
                self.warnings += 1
            if self.current:
                record.msg = f"step_{self.current}: {record.msg}"
        return True


tracker = StepTracker()
logger.addFilter(tracker)


def setup_logging() -> Path:
    """Log to the screen and to logs/scriptname_timestamp.log."""
    # Create the logs folder if needed; the timestamp gives each run a new file.
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_file = LOG_DIR / f"{SCRIPT_NAME}_{datetime.now():%Y%m%d_%H%M%S}.log"
    # Send every message to both the screen and the log file.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt=TIME_FORMAT,
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(log_file, encoding="utf-8"),
        ],
        force=True,  # replaces any logging setup made earlier
    )
    return log_file


@contextmanager
def step(number: int, description: str):
    """Log the start and the result of one pipeline step."""
    logger.info("step_%d: %s started.", number, description)
    # Remember the step, so warnings raised inside it carry its number.
    tracker.current = number
    warnings_before = tracker.warnings
    # "yield" runs the code written inside the "with step(...)" block.
    try:
        yield
    except Exception as exc:
        logger.error("%s failed: %s", description, exc)
        tracker.current = None
        raise
    tracker.current = None
    outcome = "with warnings" if tracker.warnings > warnings_before else "successfully"
    logger.info("step_%d completed %s.", number, outcome)


# ---------- Configuration ----------
def load_config() -> configparser.ConfigParser:
    """Read database details, paths and business rules from settings.ini."""
    # interpolation=None lets a password contain the % character.
    config = configparser.ConfigParser(interpolation=None)
    if not config.read(CONFIG_PATH, encoding="utf-8"):
        raise FileNotFoundError(f"Missing config file: {CONFIG_PATH}")
    return config


# ---------- Database connection and table creation ----------
def get_engine(config: configparser.ConfigParser) -> Engine:
    """Connect to PostgreSQL, falling back to SQLite if it is unreachable."""
    # Build the connection address from the [database] section.
    db = config["database"]
    url = URL.create(
        "postgresql+psycopg2",
        username=db["user"],
        password=db["password"],
        host=db["host"],
        port=db.getint("port"),
        database=db["dbname"],
    )
    # Creating the engine does not connect yet, so test the connection below.
    engine = create_engine(url)
    try:
        with engine.connect():
            logger.info("Connected to PostgreSQL database %s", db["dbname"])
        return engine
    except OperationalError as exc:
        sqlite_path = PROJECT_ROOT / "data" / "pharma_ops.db"
        logger.warning("PostgreSQL unavailable: %s", str(exc.orig).strip())
        logger.warning("Falling back to SQLite at %s", sqlite_path)
        return create_engine(f"sqlite:///{sqlite_path.as_posix()}")


# Runs the .sql file so the tables exist before any data is loaded.
def init_schema(engine: Engine, sql_file: Path) -> None:
    script = sql_file.read_text(encoding="utf-8")
    if engine.dialect.name == "sqlite":
        # SQLite has no SERIAL type; INTEGER PRIMARY KEY auto-numbers instead.
        script = script.replace("SERIAL PRIMARY KEY", "INTEGER PRIMARY KEY")
    # Execute the statements one at a time, split at each semicolon.
    with engine.begin() as conn:
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(text(statement))


##############################################################################
# PART B : Standardization, Deduplication and Quarantine
##############################################################################
# ---------- Ingestion and cleaning ----------
def standardize(df: pd.DataFrame, upper_cols: tuple[str, ...]) -> pd.DataFrame:
    """Trim all values, turn blanks into NaN, upper-case the given columns."""
    # Work on a copy so the original data is not changed.
    df = df.copy()
    df.columns = df.columns.str.strip()
    for col in df.columns:
        df[col] = df[col].str.strip().replace("", np.nan)
        if col in upper_cols:
            df[col] = df[col].str.upper()
    return df


def read_sources(incoming: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    # dtype=str reads everything as text, so bad values can be checked later.
    def read(name: str) -> pd.DataFrame:
        df = pd.read_csv(incoming / name, dtype=str)
        logger.info("Read %d rows from %s", len(df), name)
        return df

    # Clean each of the three files; the listed columns become upper case.
    orders = standardize(
        read("erp_pharmacy_orders.csv"),
        ("order_id", "hcp_id", "hcp_name", "drug_code", "territory", "erp_status"),
    )
    adjustments = standardize(
        read("field_sales_adjustments.csv"), ("order_id", "override_status")
    )
    pricing = standardize(read("drug_pricing_master.csv"), ("drug_code",))

    # Convert price text to numbers for the calculations.
    pricing["wac_unit_price"] = pd.to_numeric(pricing["wac_unit_price"])
    # bool("False") is True, so map the text explicitly.
    pricing["requires_cold_chain"] = (
        pricing["requires_cold_chain"].str.lower().map({"true": True, "false": False})
    )
    if pricing["requires_cold_chain"].isna().any():
        raise ValueError("requires_cold_chain must be True or False")
    pricing["requires_cold_chain"] = pricing["requires_cold_chain"].astype(bool)
    adjustments["override_rebate_pct"] = pd.to_numeric(
        adjustments["override_rebate_pct"]
    )
    return orders, adjustments, pricing


# ---------- Quarantine rules ----------
def quarantine_split(
    orders: pd.DataFrame, pricing: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    # Quantities that are not numbers become NaN and are rejected below.
    qty = pd.to_numeric(orders["vials_qty"], errors="coerce")
    # np.select keeps the first matching rule, so the order below matters.
    reason = np.select(
        [
            orders["hcp_id"].isna(),
            qty.isna() | (qty <= 0),
            ~orders["drug_code"].isin(pricing["drug_code"]),
        ],
        [
            "Missing mandatory HCP ID",
            "Invalid non-positive vial quantity",
            "Unknown or missing drug code",
        ],
        default="",
    )
    # True for rows that failed any rule.
    rejected_mask = reason != ""

    # Rejected rows, renamed with "raw_" to match the quarantine table.
    rejected = (
        orders.loc[rejected_mask, ["order_id", "hcp_id", "drug_code", "vials_qty"]]
        .add_prefix("raw_")
        .assign(rejection_reason=reason[rejected_mask])
        .sort_values("raw_order_id")
    )
    for order_id, why in zip(rejected["raw_order_id"], rejected["rejection_reason"]):
        logger.warning("%s quarantined: %s.", order_id, why)

    # "~" means NOT: keep the rows that passed every rule.
    valid = orders.loc[~rejected_mask].copy()
    valid["vials_qty"] = qty[~rejected_mask].astype(int)
    return valid, rejected


##############################################################################
# PART C : Enrichment and Business Rule Transformations
##############################################################################
# ---------- Date handling ----------
def parse_dates(raw: pd.Series) -> pd.Series:
    """Parse YYYY-MM-DD and DD/MM/YYYY explicitly.

    format='mixed' with dayfirst=True can read 2026-12-01 as 12 January,
    so each format is parsed on its own.
    """
    # A value that does not match a format becomes empty, then the other fills it.
    iso = pd.to_datetime(raw, format="%Y-%m-%d", errors="coerce")
    dmy = pd.to_datetime(raw, format="%d/%m/%Y", errors="coerce")
    parsed = iso.fillna(dmy)
    if parsed.isna().any():
        raise ValueError(f"Unparseable order_date: {raw[parsed.isna()].tolist()}")
    return parsed.dt.date


# ---------- Enrichment and business rules ----------
def transform(
    valid: pd.DataFrame,
    adjustments: pd.DataFrame,
    pricing: pd.DataFrame,
    rules: configparser.SectionProxy,
) -> pd.DataFrame:
    # Keep one adjustment per order, then attach drug prices and field overrides.
    # Left joins keep every valid order and drop orphan adjustments.
    adjustments = adjustments.drop_duplicates("order_id", keep="last")
    orphans = adjustments.loc[~adjustments["order_id"].isin(valid["order_id"]), "order_id"]
    if not orphans.empty:
        logger.warning("Adjustment(s) ignored, no valid order: %s.", ", ".join(orphans.astype(str)))
    df = valid.merge(pricing, on="drug_code", how="left", validate="many_to_one")
    df = df.merge(adjustments, on="order_id", how="left", validate="one_to_one")

    # The field override status wins over the ERP status.
    df["order_status"] = df["override_status"].combine_first(df["erp_status"])
    cancelled = df["order_status"] == "CANCELLED"
    if cancelled.any():
        logger.warning("%d cancelled order(s) excluded.", cancelled.sum())
    # Cancelled orders are valid data but must not be billed.
    df = df.loc[~cancelled].copy()

    df["order_date"] = parse_dates(df["order_date"])

    # Rebate: override first, then ERP, then 0; capped at the configured maximum.
    base_rebate = (
        df["override_rebate_pct"]
        .combine_first(pd.to_numeric(df["erp_rebate_pct"]))
        .fillna(0.0)
    )
    over_cap = (base_rebate > rules.getfloat("max_allowed_rebate_pct")).sum()
    if over_cap:
        logger.warning("%d rebate value(s) capped at the maximum.", over_cap)
    df["applied_rebate_pct"] = np.minimum(
        base_rebate, rules.getfloat("max_allowed_rebate_pct")
    )
    # Revenue: gross, minus rebate, plus the cold-chain fee per vial.
    df["gross_amount"] = (df["vials_qty"] * df["wac_unit_price"]).round(2)
    df["rebate_amount"] = (df["gross_amount"] * df["applied_rebate_pct"] / 100).round(2)
    df["cold_chain_fee"] = np.where(
        df["requires_cold_chain"],
        df["vials_qty"] * rules.getfloat("cold_chain_surcharge_per_vial"),
        0.0,
    ).round(2)
    df["final_net_revenue"] = (
        df["gross_amount"] - df["rebate_amount"] + df["cold_chain_fee"]
    ).round(2)
    # Tier based on net revenue.
    df["revenue_tier"] = np.select(
        [
            df["final_net_revenue"] >= rules.getfloat("platinum_order_threshold"),
            df["final_net_revenue"] >= rules.getfloat("gold_order_threshold"),
        ],
        ["PLATINUM", "GOLD"],
        default="STANDARD",
    )

    # Keep only the columns of the target table.
    columns = [
        "order_id", "hcp_id", "hcp_name", "territory", "drug_code", "brand_name",
        "therapeutic_area", "requires_cold_chain", "vials_qty", "wac_unit_price",
        "applied_rebate_pct", "gross_amount", "rebate_amount", "cold_chain_fee",
        "final_net_revenue", "order_date", "order_status", "revenue_tier",
    ]
    return df[columns].sort_values("order_id")


##############################################################################
# PART D : Territory Rollup Aggregation
##############################################################################
# ---------- Territory rollup ----------
def summarize(sales: pd.DataFrame) -> pd.DataFrame:
    # Helper columns so delivered orders and cold-chain vials can be summed.
    enriched = sales.assign(
        is_delivered=sales["order_status"].eq("DELIVERED"),
        cold_vials=np.where(sales["requires_cold_chain"], sales["vials_qty"], 0),
    )
    # One output row per territory, with counts and totals.
    summary = enriched.groupby("territory", as_index=False).agg(
        total_valid_orders=("order_id", "count"),
        delivered_orders=("is_delivered", "sum"),
        total_vials_sold=("vials_qty", "sum"),
        cold_chain_vials=("cold_vials", "sum"),
        total_net_revenue=("final_net_revenue", "sum"),
    )
    summary["total_net_revenue"] = summary["total_net_revenue"].round(2)
    summary["avg_order_revenue"] = (
        summary["total_net_revenue"] / summary["total_valid_orders"]
    ).round(2)
    return summary


##############################################################################
# PART E : Idempotent Persistence and Validation
##############################################################################
# ---------- Loading into the database ----------
def persist(engine: Engine, frames: dict[str, pd.DataFrame]) -> None:
    """Replace the contents of all target tables in a single transaction."""
    # Clearing and loading share one transaction, so a failure rolls both back.
    with engine.begin() as conn:
        # Empty the tables first, so running twice never duplicates rows.
        if engine.dialect.name == "postgresql":
            conn.execute(text(f"TRUNCATE TABLE {', '.join(TARGET_TABLES)} RESTART IDENTITY"))
        else:
            for table in TARGET_TABLES:
                conn.execute(text(f"DELETE FROM {table}"))
        # Append the new rows to the empty tables.
        for table, frame in frames.items():
            frame.to_sql(name=table, con=conn, if_exists="append", index=False)
    for table, frame in frames.items():
        logger.info("Loaded %d rows into %s", len(frame), table)


# ---------- Validation ----------
def validate_load(engine: Engine, frames: dict[str, pd.DataFrame]) -> None:
    """Check that each table holds as many rows as were prepared for it."""
    with engine.connect() as conn:
        for table, frame in frames.items():
            count = conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one()
            if count != len(frame):
                raise ValueError(f"{table}: expected {len(frame)} rows, found {count}")
            logger.info("%s: %d rows", table, count)


##############################################################################
# MAIN PIPELINE : Runs Parts A to E in order
##############################################################################
# ---------- Pipeline ----------
def run(log_file: Path) -> None:
    """Run every step in order."""
    # ----- Part A -----
    with step(1, "Reading the configuration and setting up logging"):
        logger.info("Logging set up. Log folder: %s", log_file.parent)
        config = load_config()
        paths = config["paths"]

    with step(2, "Connecting to the database"):
        engine = get_engine(config)

    with step(3, "Creating tables"):
        init_schema(engine, PROJECT_ROOT / paths["sql_init_file"])

    # ----- Part B -----
    with step(4, "Reading the CSV files"):
        orders, adjustments, pricing = read_sources(PROJECT_ROOT / paths["incoming_dir"])

    with step(5, "Deduplication and quarantine"):
        # The last copy of a repeated order_id is the one kept.
        deduped = orders.drop_duplicates("order_id", keep="last")
        valid, rejected = quarantine_split(deduped, pricing)
        if len(orders) > len(deduped):
            logger.warning("%d duplicate row(s) removed.", len(orders) - len(deduped))
        logger.info(
            "%d unique orders: %d valid, %d quarantined",
            len(deduped), len(valid), len(rejected),
        )

    # ----- Part C -----
    with step(6, "Applying business rules"):
        sales = transform(valid, adjustments, pricing, config["business_rules"])

    # ----- Part D -----
    with step(7, "Building territory summary"):
        summary = summarize(sales)

    # ----- Part E -----
    # Pair each table name with the data that goes into it.
    frames = {
        "wrangled_specialty_sales": sales,
        "quarantine_rejected_orders": rejected,
        "territory_performance_summary": summary,
    }
    with step(8, "Loading data into the tables"):
        persist(engine, frames)

    with step(9, "Validating the tables"):
        validate_load(engine, frames)


# ---------- Entry point ----------
def main() -> int:
    """Return 0 on success and 1 on failure."""
    # Logging is set up first, so every later message is recorded.
    log_file = setup_logging()
    script = Path(__file__).name
    logger.info("Log file: %s", log_file.name)
    logger.info("%s started at %s", script, datetime.now().strftime(TIME_FORMAT))
    exit_code, outcome = 0, "completed"
    try:
        run(log_file)
    except Exception:
        logger.info("Error details:", exc_info=True)
        exit_code, outcome = 1, "failed"
    logger.info("Total warnings: %d, total errors: %d", tracker.warnings, tracker.errors)
    logger.info("%s %s at %s", script, outcome, datetime.now().strftime(TIME_FORMAT))
    return exit_code


# Run only when this file is executed directly, not when it is imported.
if __name__ == "__main__":
    sys.exit(main())