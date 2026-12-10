-- Sample setup for claims_processing_detail (jobs: claims_processing_detail, claims_processing_detail_maximus, claims_processing_detail_phoenix), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

CREATE CATALOG IF NOT EXISTS `nivabupa_dev_audit_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_claims_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_maximus_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_phoenix_catalog`;

CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_claims_catalog`.`nivabupa_claims_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_maximus_catalog`.`nivabupa_maximus_raw`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_phoenix_catalog`.`nivabupa_phoenix_raw`;
