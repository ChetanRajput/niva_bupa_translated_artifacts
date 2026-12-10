-- Sample setup for financialreceiptdetails_ohi (jobs: financialreceiptdetails_ohi), env = dev.
-- Generated 2026-12-10 from the side-by-side test data (Talend and the notebook gave identical outputs on it).

CREATE CATALOG IF NOT EXISTS `nivabupa_dev_audit_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_finance_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_libra_catalog`;
CREATE CATALOG IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`;

CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_audit_catalog`.`nivabupa_audit_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_finance_catalog`.`nivabupa_finance_curated`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_libra_catalog`.`nivabupa_libra_raw`;
CREATE SCHEMA IF NOT EXISTS `nivabupa_dev_ohi_policy_catalog`.`nivabupa_ohi_policy_raw`;
