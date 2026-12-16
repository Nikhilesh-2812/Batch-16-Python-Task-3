# Pharma Sales Wrangling

Combines three sources (ERP orders, field sales adjustments, drug pricing master) into
clean PostgreSQL tables.

Pipeline: standardise text -> deduplicate -> quarantine invalid orders -> join pricing and
field adjustments -> apply business rules (rebate cap, cold-chain fee, revenue tier) ->
territory rollup -> reload all three tables in one transaction.

## Result tables
- `wrangled_specialty_sales` - billable orders with revenue calculations
- `quarantine_rejected_orders` - orders rejected by the quality rules, with the reason
- `territory_performance_summary` - one row per territory

## Setup
1. Install PostgreSQL and create the database and user (see `config/settings.example.ini`).
2. Copy `config/settings.example.ini` to `config/settings.ini` and fill in the real values.
3. Install the packages: `pip install -r requirements.txt`
4. Run: `python src/wrangle_pharma_sales.py`

The script is safe to run again: it empties and reloads the three tables each time.
It exits with status code 0 on success and 1 on failure.
