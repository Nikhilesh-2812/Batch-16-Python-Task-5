#######################################################################
# Script Name   : scrape_pharma_catalog.py
# Objective     : Read the multi-page wholesale drug catalog (HTML files from
#                 disk, or fetched over HTTP), extract every drug card with
#                 BeautifulSoup, normalize prices and text, handle missing
#                 tags safely, save a CSV backup and reload the PostgreSQL
#                 table stg_scraped_drug_catalog in one transaction.
# Created By    : Nikhilesh
# Created Date  : 21-12-26
# Modified Date : NIL
# Modified By   : NIL
#
# Comments (inputs we need to pass):
#   1. config/settings.ini  - [database] host, port, dbname, user, password
#                             [scraping] base_url, use_local_files, local_html_dir,
#                                        page_files, request_timeout_sec
#                             [paths]    sql_init_file, output_csv, log_file
#   2. sql/create_scraped_catalog_table.sql - creates the catalog table
#   3. data/incoming/html_catalog/page_1.html, page_2.html - the catalog pages
#      (or set use_local_files = false and run "python -m http.server 8000"
#       from the project folder so the pages can be fetched over HTTP)
#   No command-line arguments are needed. Run with:
#   python src/scrape_pharma_catalog.py
#######################################################################

# Pseudocode:
#
#   Step 1 : Read settings.ini and start logging.
#   Step 2 : Connect to PostgreSQL and create the catalog table.
#   Step 3 : Get the HTML of every page (from disk or over HTTP).
#   Step 4 : Parse each page and extract and clean every drug card.
#   Step 5 : Remove duplicate SKUs and save the CSV backup.
#   Step 6 : Empty and reload stg_scraped_drug_catalog in one transaction.
#   Step 7 : Log the page, record and cold-chain counts. Exit 0 on success, 1 on failure.


# =====================================================================
# IMPORTS
# =====================================================================
import configparser  # reads the settings.ini file
import logging  # writes log messages instead of print()
import re  # regular expressions, used to clean the price text
import sys  # gives access to stdout and to sys.exit()
from datetime import datetime  # builds the log file name and the start message
from pathlib import Path  # builds file paths that work on any operating system

import pandas as pd  # DataFrame: de-duplication, CSV export, database load
import requests  # fetches pages over HTTP
from bs4 import BeautifulSoup  # parses the HTML into a searchable tree
from bs4.element import Tag  # type of one HTML element (used in type hints)
from sqlalchemy import Engine, create_engine, text  # database connection and SQL


# =====================================================================
# PROJECT PATHS AND CONSTANTS
# =====================================================================
# The project folder: this file is in src/, so one level up is the project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Location of the settings file, built from the project root
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"
# Name of the target table
TABLE_NAME = "stg_scraped_drug_catalog"
# SQL that empties the table before the new load
TRUNCATE_SQL = text(f"TRUNCATE TABLE {TABLE_NAME}")
# Value used when a card has no manufacturer tag
DEFAULT_MANUFACTURER = "UNKNOWN"
# Column order of the DataFrame, the CSV file and the database insert
COLUMNS = [
    "sku_code", "drug_name", "therapeutic_area", "dosage_form", "unit_price_usd",
    "requires_cold_chain", "stock_status", "manufacturer", "source_page",
]


# =====================================================================
# PART A - STEP 1 : Configuration & Logging - reads every setting from
#                   config/settings.ini
# =====================================================================
def load_config() -> configparser.ConfigParser:
    """Read settings.ini and fail clearly if it is missing."""
    config = configparser.ConfigParser()  # empty settings holder
    # read() returns the list of files it managed to read; empty list = file missing
    if not config.read(CONFIG_FILE, encoding="utf-8"):
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")
    return config


# =====================================================================
# PART A - STEP 1 : Configuration & Logging - builds the log file path:
#                   the folder from settings.ini + script name + today's date
# =====================================================================
def build_log_path(config: configparser.ConfigParser) -> Path:
    """Return e.g. logs/scrape_pharma_catalog_20261221.log."""
    log_dir = (PROJECT_ROOT / config["paths"]["log_file"]).parent  # the logs/ folder
    return log_dir / f"{Path(__file__).stem}_{datetime.now().strftime('%Y%m%d')}.log"


# =====================================================================
# PART A - STEP 1 : Configuration & Logging - sends every log message to
#                   both the console and the log file
# =====================================================================
def setup_logging(log_file: Path) -> None:
    """Configure logging to stdout and to the log file."""
    log_file.parent.mkdir(parents=True, exist_ok=True)  # create logs/ if it is missing
    logging.basicConfig(
        level=logging.INFO,  # show INFO, WARNING and ERROR messages
        format="%(asctime)s | %(levelname)s | %(message)s",  # required log layout (pipes)
        handlers=[
            logging.StreamHandler(sys.stdout),  # destination 1: the console
            logging.FileHandler(log_file, encoding="utf-8"),  # destination 2: the log file
        ],
    )


# =====================================================================
# PART A - STEP 2 : Schema Verification - builds the connection URL,
#                   creates the SQLAlchemy engine and tests the connection
# =====================================================================
def create_db_engine(config: configparser.ConfigParser) -> Engine:
    """Build the engine and check that the database is reachable."""
    db = config["database"]  # the [database] section
    # Connection address: postgresql+driver://user:password@host:port/database
    url = (
        f"postgresql+psycopg2://{db['user']}:{db['password']}"
        f"@{db['host']}:{db['port']}/{db['dbname']}"
    )
    engine = create_engine(url)  # prepares the connection manager (no login yet)
    with engine.connect():  # real login: a wrong password or stopped server fails here
        logging.info("Connected to database: %s", db["dbname"])
    return engine


# =====================================================================
# PART A - STEP 2 : Schema Verification - runs create_scraped_catalog_table.sql
#                   so the table exists before any data is processed
# =====================================================================
def init_schema(engine: Engine, sql_file_path: Path) -> None:
    """Create the catalog table if it does not exist."""
    if not sql_file_path.exists():  # fail clearly if the SQL file is missing
        raise FileNotFoundError(f"SQL file not found: {sql_file_path}")
    sql_script = sql_file_path.read_text(encoding="utf-8")  # file -> one text string
    with engine.begin() as conn:  # transaction: all statements saved, or none
        conn.exec_driver_sql(sql_script)  # send the raw SQL to PostgreSQL
    logging.info("Successfully executed SQL script: %s", sql_file_path.name)


# =====================================================================
# PART B - STEP 3 : Multi-Page HTML Fetching - turns the comma-separated
#                   page_files setting into a clean list of file names
# =====================================================================
def parse_page_list(page_files: str) -> list[str]:
    """'page_1.html, page_2.html' -> ['page_1.html', 'page_2.html']."""
    return [name.strip() for name in page_files.split(",") if name.strip()]


# =====================================================================
# PART B - STEP 3 : Multi-Page HTML Fetching - offline mode: reads one
#                   page from disk (use_local_files = true)
# =====================================================================
def fetch_page_local(local_dir: Path, filename: str) -> str | None:
    """Return the HTML text of a local page, or None if it cannot be read."""
    page_path = local_dir / filename  # folder + file name
    try:
        return page_path.read_text(encoding="utf-8")  # whole file as text
    except OSError as exc:  # missing file, no permission, and so on
        logging.error("Cannot read local page %s: %s", page_path, exc)
        return None


# =====================================================================
# PART B - STEP 3 : Multi-Page HTML Fetching - online mode: downloads one
#                   page with requests (use_local_files = false)
# =====================================================================
def fetch_page_http(base_url: str, filename: str, timeout_sec: float) -> str | None:
    """Return the HTML text of a page fetched over HTTP, or None on any failure."""
    url = f"{base_url.rstrip('/')}/{filename}"  # base address + page name
    try:
        response = requests.get(url, timeout=timeout_sec)  # never wait forever
        response.raise_for_status()  # turns 404, 500 and similar into an exception
        response.encoding = response.encoding or "utf-8"  # make sure the text decodes correctly
        return response.text
    except requests.RequestException as exc:  # timeout, refused connection, bad status
        logging.error("Cannot fetch %s: %s", url, exc)
        return None


# =====================================================================
# PART B - STEP 3 : Multi-Page HTML Fetching - gets every page using the
#                   mode chosen in settings.ini. A page that cannot be
#                   fetched is logged and skipped, the others still run.
# =====================================================================
def fetch_pages(config: configparser.ConfigParser) -> list[tuple[str, str]]:
    """Return a list of (page_name, html_text) for every page that was fetched."""
    scraping = config["scraping"]  # the [scraping] section
    page_names = parse_page_list(scraping["page_files"])  # e.g. page_1.html, page_2.html
    use_local = scraping.getboolean("use_local_files")  # true / false as a real boolean
    timeout_sec = scraping.getfloat("request_timeout_sec")  # request timeout in seconds
    logging.info("Fetch mode: %s; pages to fetch: %d", "local files" if use_local else "HTTP", len(page_names))

    pages: list[tuple[str, str]] = []  # successfully fetched pages
    for name in page_names:  # one page at a time
        if use_local:
            html = fetch_page_local(PROJECT_ROOT / scraping["local_html_dir"], name)  # read from disk
        else:
            html = fetch_page_http(scraping["base_url"], name, timeout_sec)  # download
        if html is None:  # the error was already logged
            continue
        pages.append((name, html))
        logging.info("Fetched page: %s", name)
    return pages


# =====================================================================
# PART C - STEP 4 : DOM Parsing - safe text lookup: finds the first tag that
#                   matches a CSS selector and returns its trimmed text.
#                   Returns None (instead of an AttributeError) if the tag
#                   is missing.
# =====================================================================
def select_text(parent: Tag, selector: str) -> str | None:
    """Return the cleaned text of parent.select_one(selector), or None if absent."""
    element = parent.select_one(selector)  # first matching tag, or None
    if element is None:  # the tag is not on this card
        return None
    # get_text(strip=True) removes the outer spaces; split/join squeezes inner double spaces
    return " ".join(element.get_text(strip=True).split())


# =====================================================================
# PART C - STEP 4 : Normalization - turns a price such as "$1,200.00" into
#                   the number 1200.0
# =====================================================================
def clean_price(raw_price: str | None) -> float | None:
    """Keep only digits and the decimal point, then convert to a 2-decimal float."""
    if raw_price is None:  # the price tag was missing
        return None
    digits = re.sub(r"[^0-9.]", "", raw_price)  # removes $, commas, spaces, letters
    try:
        return round(float(digits), 2)  # text -> number with two decimals
    except ValueError:  # nothing left, or something like "1.2.3"
        return None


# =====================================================================
# PART C - STEP 4 : Normalization - decides if the storage tag means cold chain
# =====================================================================
def is_cold_chain(storage_tag: str | None) -> bool:
    """True if the storage tag contains 'cold-chain' (any capitalisation)."""
    return storage_tag is not None and "cold-chain" in storage_tag.lower()


# =====================================================================
# PART C - STEP 4 : DOM Parsing - converts one <div class="drug-card"> into
#                   one flat record. Returns None if a required field is
#                   missing, because the table columns are NOT NULL.
# =====================================================================
def parse_card(card: Tag, source_page: str) -> dict | None:
    """Extract and normalize all fields of one drug card."""
    sku_raw = card.get("data-sku")  # attribute of the card tag itself
    sku_code = sku_raw.strip().upper() if sku_raw else None  # trimmed uppercase
    stock_raw = select_text(card, "span.stock-status")  # e.g. "In Stock"

    record = {
        "sku_code": sku_code,
        "drug_name": select_text(card, "h2.drug-name"),
        "therapeutic_area": select_text(card, "span.therapeutic-area"),
        "dosage_form": select_text(card, "span.dosage-form"),
        "unit_price_usd": clean_price(select_text(card, "span.unit-price")),
        "requires_cold_chain": is_cold_chain(select_text(card, "span.storage-tag")),
        "stock_status": stock_raw.upper() if stock_raw else None,  # IN STOCK, BACKORDERED ...
        # Missing manufacturer tag is allowed: fall back to the default text
        "manufacturer": select_text(card, "span.manufacturer") or DEFAULT_MANUFACTURER,
        "source_page": source_page,
    }

    # These columns are NOT NULL, so a card missing any of them cannot be loaded
    required = ["sku_code", "drug_name", "therapeutic_area", "dosage_form", "unit_price_usd", "stock_status"]
    missing = [field for field in required if record[field] in (None, "")]
    if missing:
        logging.warning("Skipped a card on %s (sku=%s): missing %s", source_page, sku_code, ", ".join(missing))
        return None
    return record


# =====================================================================
# PART C - STEP 4 : DOM Parsing - parses one whole page: finds every
#                   div.drug-card and extracts each one
# =====================================================================
def parse_page(html: str, source_page: str) -> list[dict]:
    """Return the list of records found on one HTML page."""
    soup = BeautifulSoup(html, "html.parser")  # HTML text -> searchable tree
    cards = soup.select("div.drug-card")  # every product container
    records = []  # valid records of this page
    for card in cards:  # one card = one drug
        record = parse_card(card, source_page)
        if record is not None:  # skip unusable cards
            records.append(record)
    logging.info("Parsed %s: %d card(s) found, %d record(s) extracted", source_page, len(cards), len(records))
    return records


# =====================================================================
# PART D - STEP 5 : Backup & De-duplication - builds the DataFrame and keeps
#                   only the first row of every sku_code
# =====================================================================
def build_dataframe(records: list[dict]) -> pd.DataFrame:
    """Return a DataFrame with one row per unique SKU."""
    df = pd.DataFrame(records, columns=COLUMNS)  # list of dictionaries -> table
    before = len(df)  # row count before de-duplication
    df = df.drop_duplicates(subset=["sku_code"], keep="first")  # first occurrence wins
    if len(df) < before:
        logging.warning("Removed %d duplicate SKU row(s)", before - len(df))
    return df.reset_index(drop=True)  # tidy 0..n-1 row numbers


# =====================================================================
# PART D - STEP 5 : Backup & De-duplication - saves the normalized data
#                   to a CSV snapshot
# =====================================================================
def export_csv(df: pd.DataFrame, csv_path: Path) -> None:
    """Write the DataFrame to the CSV file without the row-number column."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)  # create output/ if it is missing
    df.to_csv(csv_path, index=False, encoding="utf-8")  # index=False: no extra number column
    logging.info("CSV backup written: %s (%d row(s))", csv_path.name, len(df))


# =====================================================================
# PART D - STEP 6 : Idempotent Load - empties stg_scraped_drug_catalog and
#                   inserts every row in ONE transaction, so a re-run gives
#                   the same result and a failure leaves the old data unchanged
# =====================================================================
def load_catalog(engine: Engine, df: pd.DataFrame) -> int:
    """Truncate the table, append the rows and return how many were written."""
    with engine.begin() as conn:  # transaction: commit on success, rollback on error
        conn.execute(TRUNCATE_SQL)  # step 1: remove the previous load
        # step 2: write all rows; "append" keeps the table that the SQL file created
        df.to_sql(TABLE_NAME, con=conn, if_exists="append", index=False)
    return len(df)


# =====================================================================
# PIPELINE : Runs the steps in order. Returns True on success, False if
#            the run had to stop (for example no page could be fetched).
# =====================================================================
def run_pipeline(engine: Engine, config: configparser.ConfigParser) -> bool:
    """Run the full catalog scrape and load."""
    # PART A - STEP 2 : Schema Verification
    logging.info("step_2: Verifying the catalog table started")
    init_schema(engine, PROJECT_ROOT / config["paths"]["sql_init_file"])
    logging.info("step_2: Catalog table ready - completed successfully.")

    # PART B - STEP 3 : Multi-Page HTML Fetching
    logging.info("step_3: Fetching HTML pages started")
    pages = fetch_pages(config)
    if not pages:  # nothing could be fetched: leave the table untouched
        logging.error("No pages could be fetched - nothing was loaded and the table was left unchanged")
        return False
    logging.info("step_3: Fetching HTML pages completed successfully - %d page(s) fetched.", len(pages))

    # PART C - STEP 4 : DOM Parsing, Cleansing & Normalization
    logging.info("step_4: Parsing and normalizing started")
    records: list[dict] = []  # records from all pages
    for page_name, html in pages:  # parse each page in turn
        records.extend(parse_page(html, page_name))
    if not records:  # nothing usable: leave the table untouched
        logging.error("No valid drug records found - nothing was loaded and the table was left unchanged")
        return False
    logging.info("step_4: Parsing and normalizing completed successfully.")

    # PART D - STEP 5 : Backup & De-duplication
    logging.info("step_5: De-duplication and CSV export started")
    df = build_dataframe(records)
    export_csv(df, PROJECT_ROOT / config["paths"]["output_csv"])
    logging.info("step_5: De-duplication and CSV export completed successfully.")

    # PART D - STEP 6 : Idempotent Load
    logging.info("step_6: Loading %s started", TABLE_NAME)
    rows_loaded = load_catalog(engine, df)
    logging.info("step_6: Loading %s completed successfully.", TABLE_NAME)

    # PART D - STEP 7 : Operational summary
    cold_chain_count = int(df["requires_cold_chain"].sum())  # True counts as 1
    logging.info(
        "Summary: %d HTML file(s) parsed, %d drug catalog record(s) loaded, %d cold-chain item(s)",
        len(pages), rows_loaded, cold_chain_count,
    )
    return True


# =====================================================================
# MAIN : Sets up configuration, logging and the database connection, runs
#        the pipeline and returns the exit code (0 = success, 1 = failure)
# =====================================================================
def main() -> int:
    # PART A - STEP 1 : Configuration & Logging
    config = load_config()
    setup_logging(build_log_path(config))
    logging.info("scrape_pharma_catalog.py started at %s", datetime.now().strftime("%d/%m/%Y %H:%M:%S"))
    logging.info("step_1: Configuration loaded and logging initialised - completed successfully.")

    try:
        engine = create_db_engine(config)  # connect to PostgreSQL
        succeeded = run_pipeline(engine, config)  # run every step
    except Exception:
        logging.exception("Pipeline failed - see the error above")  # logs the full error
        return 1  # non-zero exit code tells the caller that the run failed
    if not succeeded:
        logging.error("Pipeline stopped before loading - see the messages above")
        return 1
    logging.info("Pipeline finished successfully.")
    return 0  # exit code 0 = success


# =====================================================================
# SCRIPT START : Runs main() only when this file is run directly and
#                passes its return value to the operating system as the
#                exit status
# =====================================================================
if __name__ == "__main__":
    sys.exit(main())
