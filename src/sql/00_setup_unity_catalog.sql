-- Kestrel finance lakehouse: catalog, schemas, landing volume, access model.
-- Run once in a SQL editor before the first pipeline run. Works on Databricks Free Edition.
--
-- Access model, by account group (create the groups in Settings > Identity and access):
--   finance_analysts   read all of gold           (group FP&A)
--   fpa_ai_readers     read all of gold           (fpa-ai-toolkit, Genie)
--   controllers_dach   read gold, DE01 DE02 AT01 rows only
--   controllers_west   read gold, FR01 ES01 UK01 NL01 rows only
-- Nobody but the pipeline owner reads bronze or silver.

CREATE CATALOG IF NOT EXISTS kestrel COMMENT 'Kestrel Group finance platform (synthetic data)';

CREATE SCHEMA IF NOT EXISTS kestrel.landing    COMMENT 'Raw files as delivered';
CREATE SCHEMA IF NOT EXISTS kestrel.bronze     COMMENT 'Auto Loader tables, all STRING';
CREATE SCHEMA IF NOT EXISTS kestrel.silver     COMMENT 'Normalised, deduplicated, mapped, EUR';
CREATE SCHEMA IF NOT EXISTS kestrel.gold       COMMENT 'Reporting and AI consumption';
CREATE SCHEMA IF NOT EXISTS kestrel.governance COMMENT 'Access mappings, row filters, AI mapping suggestions';

CREATE VOLUME IF NOT EXISTS kestrel.landing.files COMMENT 'One folder per source: datev, debit_credit, signed, budget, fx, reference';

ALTER SCHEMA kestrel.gold SET TAGS ('domain' = 'finance', 'data_classification' = 'confidential');
ALTER SCHEMA kestrel.silver SET TAGS ('domain' = 'finance', 'data_classification' = 'confidential');

------------------------------------------------------------------ row-level security
CREATE TABLE IF NOT EXISTS kestrel.governance.entity_access (group_name STRING, entity STRING)
COMMENT 'Which account group may see which entity in gold';

INSERT OVERWRITE kestrel.governance.entity_access VALUES
  ('controllers_dach', 'DE01'), ('controllers_dach', 'DE02'), ('controllers_dach', 'AT01'),
  ('controllers_west', 'FR01'), ('controllers_west', 'ES01'),
  ('controllers_west', 'UK01'), ('controllers_west', 'NL01');

CREATE OR REPLACE FUNCTION kestrel.governance.entity_filter(entity STRING)
RETURNS BOOLEAN
COMMENT 'Row filter for gold fact tables: group roles see all entities, controllers see theirs'
RETURN
  is_account_group_member('finance_analysts')
  OR is_account_group_member('fpa_ai_readers')
  OR is_member('admins')
  OR EXISTS (
    SELECT 1 FROM kestrel.governance.entity_access a
    WHERE a.entity = entity AND is_account_group_member(a.group_name)
  );

------------------------------------------------------------------ grants
GRANT USE CATALOG ON CATALOG kestrel TO `finance_analysts`;
GRANT USE CATALOG ON CATALOG kestrel TO `fpa_ai_readers`;
GRANT USE CATALOG ON CATALOG kestrel TO `controllers_dach`;
GRANT USE CATALOG ON CATALOG kestrel TO `controllers_west`;

GRANT USE SCHEMA, SELECT ON SCHEMA kestrel.gold TO `finance_analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA kestrel.gold TO `fpa_ai_readers`;
GRANT USE SCHEMA, SELECT ON SCHEMA kestrel.gold TO `controllers_dach`;
GRANT USE SCHEMA, SELECT ON SCHEMA kestrel.gold TO `controllers_west`;

-- the filter function reads the mapping table as the querying user
GRANT USE SCHEMA ON SCHEMA kestrel.governance TO `controllers_dach`;
GRANT USE SCHEMA ON SCHEMA kestrel.governance TO `controllers_west`;
GRANT EXECUTE ON FUNCTION kestrel.governance.entity_filter TO `controllers_dach`;
GRANT EXECUTE ON FUNCTION kestrel.governance.entity_filter TO `controllers_west`;
GRANT SELECT ON TABLE kestrel.governance.entity_access TO `controllers_dach`;
GRANT SELECT ON TABLE kestrel.governance.entity_access TO `controllers_west`;
