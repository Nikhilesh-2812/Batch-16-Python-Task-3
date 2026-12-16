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

## Verification
After a run, check the loaded data against the expected values in `sql/verify_results.sql`.
In psql: `\i 'path/to/sql/verify_results.sql'` - every check should return `PASS`.

### Records processed
| Stage | Records |
| :--- | :---: |
| Raw ERP order lines | 9 |
| After removing the duplicate `ORD-3001` (keep last) | 8 |
| Quarantined | 3 |
| Valid orders | 5 |
| Cancelled (`ORD-3007`) excluded | 1 |
| Billable orders loaded | 4 |

### Expected `wrangled_specialty_sales` (4 rows)
| order_id | territory | drug_code | vials_qty | applied_rebate_pct | gross_amount | rebate_amount | cold_chain_fee | final_net_revenue | order_date | order_status | revenue_tier |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- | :--- | :--- |
| ORD-3001 | SOUTH | DRG-01 | 12 | 10.00 | 14400.00 | 1440.00 | 180.00 | 13140.00 | 2026-12-01 | DELIVERED | PLATINUM |
| ORD-3002 | NORTH | DRG-03 | 20 | 8.00 | 3000.00 | 240.00 | 0.00 | 2760.00 | 2026-12-03 | DELIVERED | STANDARD |
| ORD-3003 | WEST | DRG-04 | 8 | 5.00 | 4800.00 | 240.00 | 120.00 | 4680.00 | 2026-12-05 | DELIVERED | GOLD |
| ORD-3005 | WEST | DRG-02 | 10 | 25.00 | 8500.00 | 2125.00 | 150.00 | 6525.00 | 2026-12-10 | DELIVERED | GOLD |

### Expected `quarantine_rejected_orders` (3 rows)
| raw_order_id | raw_hcp_id | raw_drug_code | raw_vials_qty | rejection_reason |
| :--- | :--- | :--- | :--- | :--- |
| ORD-3004 | HCP-104 | DRG-99 | 15 | Unknown or missing drug code |
| ORD-3006 | HCP-106 | DRG-01 | -5 | Invalid non-positive vial quantity |
| ORD-3008 | NULL | DRG-03 | 10 | Missing mandatory HCP ID |

### Expected `territory_performance_summary` (3 rows)
| territory | total_valid_orders | delivered_orders | total_vials_sold | cold_chain_vials | total_net_revenue | avg_order_revenue |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| NORTH | 1 | 1 | 20 | 0 | 2760.00 | 2760.00 |
| SOUTH | 1 | 1 | 12 | 12 | 13140.00 | 13140.00 |
| WEST | 2 | 2 | 18 | 18 | 11205.00 | 5602.50 |
