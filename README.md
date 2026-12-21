# Pharma Web Scraper

Scrapes a two-page wholesale drug catalog (HTML) into PostgreSQL.

- Reads `page_1.html` and `page_2.html` from disk (`use_local_files = true`) or over HTTP (`false`).
- Extracts each `div.drug-card` with BeautifulSoup and normalizes the values:
  price text to a number, storage tag to a cold-chain True/False, stock status to upper case.
  A missing manufacturer tag becomes `UNKNOWN`.
- Removes duplicate SKUs, writes `output/scraped_drug_catalog.csv`, and reloads
  `stg_scraped_drug_catalog` in one transaction, so the script is safe to run again.
- Exit code 0 on success, 1 on failure.

## Setup
1. Create the database and user (see `config/settings.example.ini`).
2. Copy `config/settings.example.ini` to `config/settings.ini` and fill in the real values.
3. `pip install -r requirements.txt`
4. `python src/scrape_pharma_catalog.py`

## HTTP mode
Set `use_local_files = false`, start a server from the project folder in a second terminal:
`python -m http.server 8000`, then run the script.

Logs go to `logs/` (one file per day).
