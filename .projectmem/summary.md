# projectmem - Systems-Graduation-Thesis

_Last updated: 2026-12-03_

## Project purpose
This directory hosts the design, documentation, build plans, and source code for all **6 systems** comprising the **Financial Analytics & Fraud Detection Enterprise Platform** (Mini Company Architecture), based on `Plan/master_plan(update_2026_08_07).html`.

## Recent issues
- [DONE] #legacy_a972 Legacy issue: fix(lint): remove unused global declarations in SYS-04 and Admin_Portal to resolve F824 (fixed)

## Decisions
- No decisions logged yet.

## Notes
- Updated GitIgnore for System 04
- Migrated latest version for ClickHouse and Integrate SQL env in to ClickHouse
- New feature: feat(setup): updated function setup Clean all database [setup_new_machine.ps1]

## Key files
- `SYS-04/server.py`
- `Admin_Portal/backend/app/routers/schedule_routes.py`
- `SYS-04/.gitignore`
- `SYS-05/docker-compose.yml`
- `SYS-05/sql/05_remove_source_from_dim_trading_pairs.sql`
- `SYS-05/sql/04_add_source_column_and_sync_data.sql`
- `SYS-05/sql/07_hybrid_medallion_unicity.sql`
- `SYS-05/config/minio_theme/custom_minio_theme.css`
- `SYS-05/sql/audit_database_health.py`
- `SYS-05/config/clickhouse/disable_system_logs.xml`
- `SYS-05/sql/06_create_code_version_audit_logs.sql`
- `SYS-05/config/minio_theme/js/theme_inject.js`
- `SYS-05/config/minio_theme/nginx.conf`
- `SYS-05/sql/08_standardize_remaining_tables.sql`
- `SYS-05/sql/sync_clickhouse_to_postgres.py`
- `SYS-05/sql/03_init_postgres_medallion_layers.sql`
- `.codegraph/.gitignore`
- `setup_new_machine.ps1`

## Open questions
- None logged yet.
