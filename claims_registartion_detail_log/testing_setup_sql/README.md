# Sample data for claims_registartion_detail_log

Recreates what the notebook needs on a Databricks workspace, with the generated rows the side-by-side test
used (Talend and this notebook produced identical outputs on them). Jobs covered: claims_registartion_detail_log, claims_registartion_detail_maximus_log, claims_registartion_detail_phoenix_log.

Run in order, in a SQL editor or a `%sql` cell:

1. `01_catalogs_schemas.sql` - catalogs and schemas (Unity Catalog names for env `dev`)
2. `02_tables.sql` - 7 Delta tables: inputs, and the tables the job writes (control / log / target)
3. `03_sample_data.sql` - 9 sample rows (a previous successful run is seeded in the control table,
   so the job does an incremental load from 2020-01-01)
4. run the notebook with the widget `env` = `dev`
5. `04_cleanup.sql` - drops the tables again

Notes
- For Databricks Free Edition (Unity Catalog). Catalog names follow config/uc_mapping.json.
- Values are synthetic (`COLUMN_1`, 1, 2, ...) and timestamps are near the generation date.
- Column types were inferred from the SQL and settled by running the job's queries in Postgres; they are
  what the test used, not necessarily the production DDL.
