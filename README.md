# Batch 16 Task 3: Pharma Sales Wrangling

Merges ERP orders, field sales adjustments and drug pricing, quarantines bad rows,
calculates net revenue and loads three tables (PostgreSQL, or SQLite if unreachable).

## Setup (Windows / VS Code terminal)

    python -m venv .venv
    .venv\Scripts\activate
    pip install -r requirements.txt

macOS/Linux: `source .venv/bin/activate`

## Database (PostgreSQL)

Run in pgAdmin's Query Tool as the postgres user, one statement at a time:

    CREATE USER pharma_admin WITH PASSWORD 'pharma_secret_pass';
    CREATE DATABASE pharma_ops_db OWNER pharma_admin;

If `config/settings.ini` is missing, copy `settings.example.ini` to it and set the password.

## Run

    python src/wrangle_pharma_sales.py

## Git

    git init -b main
    git add .gitignore README.md requirements.txt
    git commit -m "chore: initial project setup"
    git remote add origin <your-repo-url>
    git push -u origin main
    git checkout -b feature/pharma-data-wrangling
    git add config/settings.example.ini sql data/incoming
    git commit -m "feat: add input schemas and configuration parser"
    git add src
    git commit -m "feat: add wrangling, quarantine, revenue and rollup pipeline"
    git push -u origin feature/pharma-data-wrangling

Then open a pull request into `main` and request review from the mentor.

## Pull request summary

- Input: 9 ERP rows, 8 unique orders after deduplication
- Quarantined (3): ORD-3004 unknown drug, ORD-3006 negative quantity, ORD-3008 missing HCP ID
- Excluded (1): ORD-3007 cancelled
- Loaded: 4 sales rows, 3 quarantine rows, 3 territory rows, matching Section 3
- Note: dates are parsed with two explicit formats, because `format='mixed', dayfirst=True`
  reads 2026-12-01 as 12 January

## Logs

Each run writes `logs/wrangle_pharma_sales_<timestamp>.log`, recording every step,
warnings for quarantined or excluded records, and the warning and error totals.