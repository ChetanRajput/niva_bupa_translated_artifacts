# Databricks notebook source
# Translated from Talend job renewed_info 1.2 (renewed_info/process/renewed_info_1.2.item)
# by niva_bupa_translator_engine. DO NOT EDIT: fixes go to translator rules or answers.json.
# Stubs: lines marked @@STUB@@ raise until answered (see todo.json).

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath('../common_artifacts'))
from common_functions import *  # noqa: F401,F403
from pyspark.sql import functions as F
set_job_timezone()  # IST like Talend (docs/DECISIONS.md D8)

jobName = 'renewed_info'
CONTEXT_TYPES = {'TMINUS1': 'String',
 'enddateload': 'String',
 'load_from_date': 'String',
 'target_table_name': 'String',
 'targetdbserver': 'String',
 'targetdbmainschema': 'String',
 'source_table_name': 'String',
 'starttime': 'Date',
 'sourcedbdatabase': 'String',
 'table_name': 'String',
 'last_load_date': 'String',
 'incrementalload': 'Boolean',
 'fromemail': 'String',
 'fullload': 'Boolean',
 'dayscount': 'Integer',
 'targetdblogschema': 'String',
 'context_file_path': 'String',
 'source_system': 'String',
 'sourcedbmainschema': 'String',
 'startdateload': 'String',
 'targetdbdatabase': 'String',
 'toemail': 'String',
 'source_system2': 'String',
 'sourcedbmainschema2': 'String',
 'endtime': 'Date',
 'last_load_date_main': 'String',
 'config_file_path': 'String',
 'error_logs_table': 'String',
 'ods_data_load_status_table': 'String',
 'control_table': 'String',
 'incremental_end_datetime': 'String',
 'hist_table_name': 'String'}
CONTEXT_DEFAULTS = {'TMINUS1': '2025-01-02 23:59:59',
 'enddateload': None,
 'load_from_date': '2020-03-31 00:00:00',
 'target_table_name': 'renewed_info',
 'targetdbserver': '172.23.119.186',
 'targetdbmainschema': 'cur_sales',
 'source_table_name': None,
 'starttime': None,
 'sourcedbdatabase': 'postgres',
 'table_name': None,
 'last_load_date': None,
 'incrementalload': None,
 'fromemail': None,
 'fullload': None,
 'dayscount': None,
 'targetdblogschema': 'log_db',
 'context_file_path': None,
 'source_system': 'MAXIMUS',
 'sourcedbmainschema': 'cur_sales',
 'startdateload': None,
 'targetdbdatabase': 'postgres',
 'toemail': None,
 'source_system2': None,
 'sourcedbmainschema2': None,
 'endtime': None,
 'last_load_date_main': None,
 'config_file_path': '"/home/nivanewbi/context_renewed_info.txt"',
 'error_logs_table': 'error_logs',
 'ods_data_load_status_table': 'ods_data_load_status_prod',
 'control_table': 'control_prod',
 'incremental_end_datetime': None,
 'hist_table_name': 'renewed_info_hist'}  # non-secret values from the Talend context file
context = load_context(CONTEXT_DEFAULTS, globals().get("dbutils"), types=CONTEXT_TYPES)
env = context.get("env") or job_param(globals().get("dbutils"), "env", "dev")
pid, rootPid, fatherPid = run_ids(globals().get("dbutils"))
# Secret context variables come from the secret scope, never from parameters:
# context.sourcedbpassword = get_secret(dbutils, 'sourcedbpassword', env)  # enable if a non-Delta source needs it
# context.targetdbpassword = get_secret(dbutils, 'targetdbpassword', env)  # enable if a non-Delta source needs it

# COMMAND ----------

def sj_tPrejob_1():
    """Talend subjob starting at tPrejob_1."""
    globalMap["__current_component"] = 'tPrejob_1'
    # --- tPrejob tPrejob_1
    # tPrejob tPrejob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tJava_1()  # COMPONENT_OK tPrejob_1 -> tJava_1

def sj_tJava_1():
    """Talend subjob starting at tJava_1."""
    globalMap["__current_component"] = 'tJava_1'
    # --- tJava tJava_1
    print(jstr(jconcat('Starting Job : ', jobName)))
    context.starttime = TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', TalendDate.getDate('yyyy-MM-dd HH:mm:ss'))
    context.incrementalload = True
    globalMap['tDBOutput_1_NB_LINE_INSERTED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_UPDATED'] = int('0')
    globalMap['tDBOutput_8_NB_LINE_INSERTED'] = int('0')
    context.incremental_end_datetime = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', TalendDate.getCurrentDate())
    sj_tDBConnection_2()  # COMPONENT_OK tJava_1 -> tDBConnection_2
    sj_tJava_3()  # SUBJOB_OK tJava_1 -> tJava_3

def sj_tDBConnection_2():
    """Talend subjob starting at tDBConnection_2."""
    globalMap["__current_component"] = 'tDBConnection_2'
    try:
        # --- tPostgresqlConnection tDBConnection_2 (postgre_ods)
        # tPostgresqlConnection tDBConnection_2: nothing to do on Databricks (Delta, no connections)
        pass
    except Exception as _exc:
        globalMap["__last_error"] = _exc
        sj_tJava_4()  # COMPONENT_ERROR tDBConnection_2 -> tJava_4
        raise
    sj_tDBConnection_3()  # SUBJOB_OK tDBConnection_2 -> tDBConnection_3

def sj_tJava_3():
    """Talend subjob starting at tJava_3."""
    globalMap["__current_component"] = 'tJava_3'
    # --- tJava tJava_3
    pass  # Talend placeholder code
    sj_tDBInput_1()  # COMPONENT_OK tJava_3 -> tDBInput_1
    sj_tJava_5()  # SUBJOB_OK tJava_3 -> tJava_5

def sj_tDBInput_1():
    """Talend subjob starting at tDBInput_1."""
    globalMap["__current_component"] = 'tDBInput_1'
    # --- tPostgresqlInput tDBInput_1 (control_input)
    # schema log_db resolved at translation time from context.targetdblogschema
    # schema log_db resolved at translation time from context.targetdblogschema
    df_row2 = by_position(read_sql(f"""
SELECT
  MIN(ab.last_load_date) AS last_load_date
FROM (
  SELECT
    MAX(created_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
  UNION ALL
  SELECT
    MAX(last_load_date) AS last_load_date
  FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.`{context.control_table}`
  WHERE
    `job_name` = '{jobName}' AND `status` = 'success'
) AS ab /* select '2025-08-18 00:00:00' as last_load_date */
"""), ['last_load_date'])
    df_row2 = talend_schema(df_row2, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_1
    _rows_out = []
    for _r in df_row2.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row2 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date = None
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))
    sj_tJava_7()  # COMPONENT_OK tJavaRow_1 -> tJava_7

def sj_tJava_4():
    """Talend subjob starting at tJava_4."""
    globalMap["__current_component"] = 'tJava_4'
    # --- tJava tJava_4
    globalMap['message_src'] = jconcat('Target DB connectivity failed for : ', context.targetdbserver)
    sj_tSendMail_2()  # COMPONENT_OK tJava_4 -> tSendMail_2

def sj_tJava_5():
    """Talend subjob starting at tJava_5."""
    globalMap["__current_component"] = 'tJava_5'
    # --- tJava tJava_5
    pass  # Talend placeholder code
    if (not context.incrementalload):  # RunIf tJava_5 -> tJava_6
        sj_tJava_6()
    if context.incrementalload:  # RunIf tJava_5 -> tJava_8
        sj_tJava_8()
    sj_tJava_9()  # SUBJOB_OK tJava_5 -> tJava_9

def sj_tJava_6():
    """Talend subjob starting at tJava_6."""
    globalMap["__current_component"] = 'tJava_6'
    # --- tJava tJava_6
    pass  # Talend placeholder code
    sj_tDBInput_2()  # COMPONENT_OK tJava_6 -> tDBInput_2
    sj_tSetGlobalVar_1()  # SUBJOB_OK tJava_6 -> tSetGlobalVar_1

def sj_tDBInput_2():
    """Talend subjob starting at tDBInput_2."""
    globalMap["__current_component"] = 'tDBInput_2'
    # --- tPostgresqlInput tDBInput_2 (dfr_info)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row4 = by_position(read_sql(f"""
SELECT
  dfr.due_policy_number,
  dfr.due_application_id,
  app.application_id AS renewed_application_id,
  app.policy_nol AS application_policy_nol,
  app.gross_premium AS application_gwp,
  pol.policy_number AS renewed_policy_number,
  pol.policy_status AS renewed_policy_status,
  app.application_logged_date AS renewed_application_logged_date,
  pol.policy_end_date AS renewed_policy_end_date,
  pol.policy_start_date AS renewed_policy_start_date,
  pol.policy_cancellation_effective_date AS renewed_policy_term_date,
  pol.gross_premium AS renewed_gross_premium,
  pol.net_premium AS renewed_net_premium,
  pol.policy_tenure AS renewed_policy_tenure,
  pol.policy_nol - due_policy_nol AS number_lives_difference,
  CASE WHEN pol.policy_tenure <> dfr.due_policy_tenure THEN 'Y' ELSE 'N' END AS policy_tenure_change_flag,
  CASE
    WHEN (
      CAST(prod.plan_limit AS DECIMAL) + CAST(prod.floater_limit AS DECIMAL)
    ) - (
      CAST(dfr2.offered_upsell_individual_si AS DECIMAL) + CAST(dfr2.offered_upsell_floater_si AS DECIMAL)
    ) > 0
    THEN 'Y'
    ELSE 'N'
  END AS amount_suminsured_difference,
  prod.product_name,
  prod.card_type_variant,
  CASE WHEN dfr.due_variant <> prod.plan_variant THEN 'Y' ELSE 'N' END AS varient_change_flag,
  CASE
    WHEN pol.policy_tenure = '12'
    THEN CAST(pol.net_premium AS DECIMAL) - CAST(dfr2.offered_gross_premium_one_year AS DECIMAL)
    WHEN pol.policy_tenure = '24'
    THEN CAST(pol.net_premium AS DECIMAL) - CAST(dfr2.offered_gross_premium_two_year AS DECIMAL)
    WHEN pol.policy_tenure = '36'
    THEN CAST(pol.net_premium AS DECIMAL) - CAST(dfr2.offered_gross_premium_three_year AS DECIMAL)
  END AS amount_premium_difference, /* CASE WHEN pol.policy_tenure = '12' */ /* THEN pol.gross_premium::numeric - dfr2.offered_gross_premium_one_year::numeric */ /* WHEN pol.policy_tenure = '24' */ /* THEN pol.gross_premium::numeric - dfr2.offered_gross_premium_two_year::numeric */ /* WHEN pol.policy_tenure = '36' */ /* THEN pol.gross_premium::numeric - dfr2.offered_gross_premium_three_year::numeric */ /* END as amount_premium_difference, */
  COALESCE(pol.policy_si, CAST(0.0 AS DECIMAL)),
  dfr.create_datetime_src,
  dfr.upd_datetime_src
/* FROM \"{context.targetdbmainschema}\".dfr_info dfr */
FROM `nivabupa_{env}_audit_catalog`.nivabupa_audit_curated.dfr_info AS dfr
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pol
  ON dfr.due_policy_number = pol.previous_policy_no
  AND pol.business_model = 'B2C'
  AND pol.renew_year_no <> '00'
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master AS app
  ON app.application_id = pol.application_id
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.dfr_offering AS dfr2
  ON dfr.due_policy_number = dfr2.due_policy_number
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS prod
  ON dfr.due_policy_number = prod.policy_number
"""), ['due_policy_number', 'due_application_id', 'renewed_application_id', 'application_policy_nol', 'application_gwp', 'renewed_policy_number', 'renewed_policy_status', 'renewed_application_logged_date', 'renewed_policy_end_date', 'renewed_policy_start_date', 'renewed_policy_term_date', 'renewed_gross_premium', 'renewed_net_premium', 'renewed_policy_tenure', 'number_lives_difference', 'policy_tenure_change_flag', 'amount_suminsured_difference', 'product_name', 'card_type_variant', 'varient_change_flag', 'amount_premium_difference', 'policy_si', 'create_datetime_src', 'upd_datetime_src'])
    df_row4 = talend_schema(df_row4, [('due_policy_number', 'String'), ('due_application_id', 'String'), ('renewed_application_id', 'String'), ('application_policy_nol', 'Integer'), ('application_gwp', 'Double'), ('renewed_policy_number', 'String'), ('renewed_policy_status', 'String'), ('renewed_application_logged_date', 'Date'), ('renewed_policy_end_date', 'Date'), ('renewed_policy_start_date', 'Date'), ('renewed_policy_term_date', 'Date'), ('renewed_gross_premium', 'Double'), ('renewed_net_premium', 'Double'), ('renewed_policy_tenure', 'Double'), ('number_lives_difference', 'Double'), ('policy_tenure_change_flag', 'String'), ('amount_suminsured_difference', 'String'), ('product_name', 'String'), ('card_type_variant', 'String'), ('varient_change_flag', 'String'), ('amount_premium_difference', 'Double'), ('policy_si', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date')])
    df_row4 = java_trim(df_row4, ['due_policy_number', 'due_application_id', 'renewed_application_id', 'renewed_policy_number', 'renewed_policy_status', 'policy_tenure_change_flag', 'amount_suminsured_difference', 'product_name', 'card_type_variant', 'varient_change_flag', 'policy_si'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_7 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_pol = by_position(read_sql(f"""
SELECT
  product_name,
  card_type_variant,
  previous_policy_no
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pol
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS prod
  ON pol.policy_number = prod.policy_number
WHERE
  pol.business_model = 'B2C'
"""), ['product_name', 'card_type_variant', 'previous_policy_no'])
    df_pol = talend_schema(df_pol, [('product_name', 'String'), ('card_type_variant', 'String'), ('previous_policy_no', 'String')])
    df_pol = java_trim(df_pol, ['product_name', 'card_type_variant', 'previous_policy_no'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_8 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_pol2 = by_position(read_sql(f"""
SELECT
  policy_number,
  COALESCE(net_premium, CAST(0.0 AS DECIMAL)),
  COALESCE(policy_si, CAST(0.0 AS DECIMAL))
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pol
WHERE
  pol.business_model = 'B2C'
"""), ['policy_number', 'net_premium', 'policy_si'])
    df_pol2 = talend_schema(df_pol2, [('policy_number', 'String'), ('net_premium', 'Double'), ('policy_si', 'String')])
    df_pol2 = java_trim(df_pol2, ['policy_number', 'policy_si'])  # Talend trims these on read
    # --- tMap tMap_1
    _m = df_row4.alias('row4')
    _lk = df_pol.alias('pol')
    _lk = dedupe_lookup(_lk, ['previous_policy_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.due_policy_number")).eqNullSafe(F.col("pol.previous_policy_no")), 'left')
    _lk = df_pol2.alias('pol2')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("row4.due_policy_number")).eqNullSafe(F.col("pol2.policy_number")), 'left')
    df_out1 = _m.select(
    F.col("row4.due_policy_number").alias('due_policy_number'),
    F.col("row4.due_application_id").alias('due_application_id'),
    F.col("row4.renewed_application_id").alias('renewed_application_id'),
    F.col("row4.application_policy_nol").alias('application_policy_nol'),
    F.col("row4.application_gwp").alias('application_gwp'),
    F.col("row4.renewed_policy_number").alias('renewed_policy_number'),
    F.col("row4.renewed_policy_status").alias('renewed_policy_status'),
    F.col("row4.renewed_application_logged_date").alias('renewed_application_logged_date'),
    F.col("row4.renewed_policy_end_date").alias('renewed_policy_end_date'),
    F.col("row4.renewed_policy_start_date").alias('renewed_policy_start_date'),
    F.col("row4.renewed_policy_term_date").alias('renewed_policy_term_date'),
    F.col("row4.renewed_gross_premium").alias('renewed_gross_premium'),
    F.col("row4.renewed_net_premium").alias('renewed_net_premium'),
    F.col("row4.renewed_policy_tenure").alias('renewed_policy_tenure'),
    F.col("row4.number_lives_difference").alias('number_lives_difference'),
    F.col("row4.policy_tenure_change_flag").alias('policy_tenure_change_flag'),
    F.col("row4.amount_suminsured_difference").alias('amount_suminsured_difference'),
    F.when(((((~ISNULL(F.col("row4.product_name"))) & (~ISNULL(F.col("row4.card_type_variant")))) & (~ISNULL(F.col("pol.product_name")))) & (~ISNULL(F.col("pol.card_type_variant")))), F.when((F.coalesce(F.col("row4.product_name") == F.col("pol.product_name"), F.lit(False)) & F.coalesce(F.col("row4.card_type_variant") == F.col("pol.card_type_variant"), F.lit(False))), F.lit('N')).otherwise(F.lit('Y'))).otherwise(F.lit('Y')).alias('product_change_flag'),
    F.when(((~ISNULL(F.col("row4.renewed_net_premium"))) & (~ISNULL(F.col("pol2.net_premium")))), F.abs((F.col("row4.renewed_net_premium") - F.col("pol2.net_premium"))).cast("int")).otherwise(F.lit(0)).alias('premium_change_flag'),
    F.col("row4.amount_premium_difference").alias('amount_premium_difference'),
    F.when(((~ISNULL(F.col("row4.policy_si"))) & (~ISNULL(F.col("pol2.policy_si")))), F.when(F.coalesce(F.col("row4.policy_si") == F.col("pol2.policy_si"), F.lit(False)), F.lit('N')).otherwise(F.lit('Y'))).otherwise(F.lit('Y')).alias('suminsured_change_flag'),
    F.lit(None).alias('rider_addition_flag'),
    F.col("row4.varient_change_flag").alias('varient_change_flag'),
    F.lit(None).alias('rider_migration_flag'),
    F.lit(None).alias('upsell_flag'),
    getCurrentDate().alias('creation_date_and_time'),
    F.lit('no').alias('deletion_status'),
    F.lit('Maximus').alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("row4.create_datetime_src").alias('create_datetime_src'),
    F.col("row4.upd_datetime_src").alias('upd_datetime_src')
)
    # --- tMap tMap_4
    _m = df_out1.alias('out1')
    _m = _m.withColumn("__var_product_change_flag", F.when(ISNULL(F.col("out1.product_change_flag")), F.lit('N')).otherwise(F.col("out1.product_change_flag")))
    _m = _m.withColumn("__var_rider_addition_flag", F.when(ISNULL(F.col("out1.rider_addition_flag")), F.lit('N')).otherwise(F.col("out1.rider_addition_flag")))
    _m = _m.withColumn("__var_varient_change_flag", F.when(ISNULL(F.col("out1.varient_change_flag")), F.lit('N')).otherwise(F.col("out1.varient_change_flag")))
    _m = _m.withColumn("__var_rider_migration_flag", F.when(ISNULL(F.col("out1.rider_migration_flag")), F.lit('N')).otherwise(F.col("out1.rider_migration_flag")))
    df_out2 = _m.select(
    F.col("out1.due_policy_number").alias('due_policy_number'),
    F.col("out1.due_application_id").alias('due_application_id'),
    F.col("out1.renewed_application_id").alias('renewed_application_id'),
    F.col("out1.application_policy_nol").alias('application_policy_nol'),
    F.col("out1.application_gwp").alias('application_gwp'),
    F.col("out1.renewed_policy_number").alias('renewed_policy_number'),
    F.col("out1.renewed_policy_status").alias('renewed_policy_status'),
    F.col("out1.renewed_application_logged_date").alias('renewed_application_logged_date'),
    F.col("out1.renewed_policy_end_date").alias('renewed_policy_end_date'),
    F.col("out1.renewed_policy_start_date").alias('renewed_policy_start_date'),
    F.col("out1.renewed_policy_term_date").alias('renewed_policy_term_date'),
    F.col("out1.renewed_gross_premium").alias('renewed_gross_premium'),
    F.col("out1.renewed_net_premium").alias('renewed_net_premium'),
    F.col("out1.renewed_policy_tenure").alias('renewed_policy_tenure'),
    F.col("out1.number_lives_difference").alias('number_lives_difference'),
    F.col("out1.policy_tenure_change_flag").alias('policy_tenure_change_flag'),
    F.col("out1.amount_suminsured_difference").alias('amount_suminsured_difference'),
    F.col("out1.product_change_flag").alias('product_change_flag'),
    F.col("out1.premium_change_flag").alias('premium_change_flag'),
    F.col("out1.amount_premium_difference").alias('amount_premium_difference'),
    F.col("out1.suminsured_change_flag").alias('suminsured_change_flag'),
    F.col("out1.rider_addition_flag").alias('rider_addition_flag'),
    F.col("out1.varient_change_flag").alias('varient_change_flag'),
    F.col("out1.rider_migration_flag").alias('rider_migration_flag'),
    F.when(((F.col("out1.premium_change_flag") == F.lit(100)) & (((F.coalesce(F.col("__var_product_change_flag") == F.lit('Y'), F.lit(False)) | F.coalesce(F.col("__var_rider_addition_flag") == F.lit('Y'), F.lit(False))) | F.coalesce(F.col("__var_varient_change_flag") == F.lit('Y'), F.lit(False))) | F.coalesce(F.col("__var_rider_migration_flag") == F.lit('Y'), F.lit(False)))), F.lit('Y')).otherwise(F.lit('N')).alias('upsell_flag'),
    F.col("out1.creation_date_and_time").alias('creation_date_and_time'),
    F.col("out1.deletion_status").alias('deletion_status'),
    F.col("out1.source_application").alias('source_application'),
    F.col("out1.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("out1.create_datetime_src").alias('create_datetime_src'),
    F.col("out1.upd_datetime_src").alias('upd_datetime_src')
)
    # --- tUniqRow tUniqRow_1
    _uniq, _dups = tUniqRow(df_out2, ['due_policy_number'], case_sensitive=False)
    df_row7 = _uniq
    # --- tPostgresqlOutput tDBOutput_1 (renewed_info)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_row7.select(F.col("due_policy_number").alias("due_policy_number"), F.col("due_application_id").alias("due_application_id"), F.col("renewed_application_id").alias("renewed_application_id"), F.col("application_policy_nol").alias("application_policy_nol"), F.col("application_gwp").alias("application_gwp"), F.col("renewed_policy_number").alias("renewed_policy_number"), F.col("renewed_policy_status").alias("renewed_policy_status"), F.col("renewed_application_logged_date").alias("renewed_application_logged_date"), F.col("renewed_policy_end_date").alias("renewed_policy_end_date"), F.col("renewed_policy_start_date").alias("renewed_policy_start_date"), F.col("renewed_policy_term_date").alias("renewed_policy_term_date"), F.col("renewed_gross_premium").alias("renewed_gross_premium"), F.col("renewed_net_premium").alias("renewed_net_premium"), F.col("renewed_policy_tenure").alias("renewed_policy_tenure"), F.col("number_lives_difference").alias("number_lives_difference"), F.col("policy_tenure_change_flag").alias("policy_tenure_change_flag"), F.col("amount_suminsured_difference").alias("amount_suminsured_difference"), F.col("product_change_flag").alias("product_change_flag"), F.col("premium_change_flag").alias("premium_change_flag"), F.col("amount_premium_difference").alias("amount_premium_difference"), F.col("suminsured_change_flag").alias("suminsured_change_flag"), F.col("rider_addition_flag").alias("rider_addition_flag"), F.col("varient_change_flag").alias("varient_change_flag"), F.col("rider_migration_flag").alias("rider_migration_flag"), F.col("upsell_flag").alias("upsell_flag"), F.col("creation_date_and_time").alias("creation_date_and_time"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_1_" + _k] = _v

def sj_tSendMail_2():
    """Talend subjob starting at tSendMail_2."""
    globalMap["__current_component"] = 'tSendMail_2'
    # --- tSendMail tSendMail_2
    tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat('Talend Job Failed - ', jobName), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', jobName), '</p>\r\n<p>Execution ID : '), pid), '</p>\r\n<p>Time:  '), context.starttime), '</p>\r\n<p>Error Message: '), globalMap.get('message_src')), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc='carbon@example.com', bcc='blindcarbon@example.com', text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tJava_7():
    """Talend subjob starting at tJava_7."""
    globalMap["__current_component"] = 'tJava_7'
    # --- tJava tJava_7
    if (context.last_load_date is None):
        context.last_load_date = context.load_from_date
        context.incrementalload = False
    print(jstr(jconcat(jconcat(jconcat('last_load_date for table ', context.source_table_name), ' :'), context.last_load_date)))
    sj_tFixedFlowInput_1()  # COMPONENT_OK tJava_7 -> tFixedFlowInput_1

def sj_tDBConnection_3():
    """Talend subjob starting at tDBConnection_3."""
    globalMap["__current_component"] = 'tDBConnection_3'
    # --- tPostgresqlConnection tDBConnection_3 (log_db)
    # tPostgresqlConnection tDBConnection_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tFixedFlowInput_1():
    """Talend subjob starting at tFixedFlowInput_1."""
    globalMap["__current_component"] = 'tFixedFlowInput_1'
    # --- tFixedFlowInput tFixedFlowInput_1
    df_row10 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('startdate', 'timestamp'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'running', None, None, context.starttime, None,)] * int(1))
    # --- tPostgresqlOutput tDBOutput_2 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row10.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("startdate").alias("startdate"), F.col("enddate").alias("enddate")), _t, 'INSERT', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_2_" + _k] = _v

def sj_tSetGlobalVar_1():
    """Talend subjob starting at tSetGlobalVar_1."""
    globalMap["__current_component"] = 'tSetGlobalVar_1'
    # --- tSetGlobalVar tSetGlobalVar_1
    globalMap['recordCount'] = globalMap.get('tDBOutput_1_NB_LINE_INSERTED')

def sj_tJava_8():
    """Talend subjob starting at tJava_8."""
    globalMap["__current_component"] = 'tJava_8'
    # --- tJava tJava_8
    pass  # Talend placeholder code
    sj_tDBInput_3()  # COMPONENT_OK tJava_8 -> tDBInput_3
    sj_tSetGlobalVar_2()  # SUBJOB_OK tJava_8 -> tSetGlobalVar_2

def sj_tSetGlobalVar_2():
    """Talend subjob starting at tSetGlobalVar_2."""
    globalMap["__current_component"] = 'tSetGlobalVar_2'
    # --- tSetGlobalVar tSetGlobalVar_2
    globalMap['recordCount'] = (globalMap.get('tDBOutput_8_NB_LINE_INSERTED') + globalMap.get('tDBOutput_8_NB_LINE_UPDATED'))

def sj_tJava_9():
    """Talend subjob starting at tJava_9."""
    globalMap["__current_component"] = 'tJava_9'
    # --- tJava tJava_9
    pass  # Talend placeholder code
    sj_tFixedFlowInput_2()  # COMPONENT_OK tJava_9 -> tFixedFlowInput_2
    sj_tJava_10()  # SUBJOB_OK tJava_9 -> tJava_10

def sj_tFixedFlowInput_2():
    """Talend subjob starting at tFixedFlowInput_2."""
    globalMap["__current_component"] = 'tFixedFlowInput_2'
    # --- tFixedFlowInput tFixedFlowInput_2
    df_row3 = fixed_flow([('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('job_name', 'string'), ('sourcesystem', 'string'), ('tablename', 'string'), ('status', 'string'), ('record_count', 'int'), ('record_count_updated', 'int'), ('enddate', 'timestamp')], [(pid, rootPid, fatherPid, jobName, context.source_system, context.source_table_name, 'success', globalMap.get('recordCount'), globalMap.get('tDBOutput_8_NB_LINE_UPDATED'), TalendDate.getCurrentDate(),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_3 (ods_data_load_status)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_row3.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("job_name").alias("job_name"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("record_count").alias("record_count"), F.col("record_count_updated").alias("record_count_updated"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_3_" + _k] = _v

def sj_tJava_11():
    """Talend subjob starting at tJava_11."""
    globalMap["__current_component"] = 'tJava_11'
    # --- tJava tJava_11
    pass  # Talend placeholder code
    sj_tFixedFlowInput_3()  # COMPONENT_OK tJava_11 -> tFixedFlowInput_3
    sj_tJava_12()  # SUBJOB_OK tJava_11 -> tJava_12

def sj_tFixedFlowInput_3():
    """Talend subjob starting at tFixedFlowInput_3."""
    globalMap["__current_component"] = 'tFixedFlowInput_3'
    # --- tFixedFlowInput tFixedFlowInput_3
    df_row5 = fixed_flow([('job_name', 'string'), ('pid', 'string'), ('root_pid', 'string'), ('father_pid', 'string'), ('table_name', 'string'), ('status', 'string'), ('created_date', 'timestamp'), ('modified_date', 'timestamp'), ('last_load_date', 'timestamp')], [(jobName, pid, rootPid, fatherPid, context.source_table_name, 'success', context.starttime, TalendDate.getCurrentDate(), TalendDate.parseDate('yyyy-MM-dd HH:mm:ss', context.last_load_date_main),)] * int(1))
    # --- tPostgresqlOutput tDBOutput_4 (control)
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_row5.select(F.col("job_name").alias("job_name"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("last_load_date").alias("last_load_date")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_4_" + _k] = _v
    sj_tDBRow_1()  # SUBJOB_OK tFixedFlowInput_3 -> tDBRow_1

def sj_tJava_12():
    """Talend subjob starting at tJava_12."""
    globalMap["__current_component"] = 'tJava_12'
    # --- tJava tJava_12
    print(jstr(jconcat('Finished Job : ', jobName)))

def sj_tLogCatcher_1(_exc):
    """tLogCatcher: runs when the job fails; Talend-shaped log row."""
    df_row1 = log_catcher_row(_exc, jobName, pid, rootPid, fatherPid, globalMap.get("__current_component"))
    # --- tMap tMap_2
    _m = df_row1.alias('row1')
    df_out10 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.pid").alias('pid'),
    F.col("row1.root_pid").alias('root_pid'),
    F.col("row1.father_pid").alias('father_pid'),
    F.col("row1.project").alias('project'),
    F.col("row1.job").alias('job'),
    F.col("row1.context").alias('context'),
    F.col("row1.priority").alias('priority'),
    F.col("row1.type").alias('type'),
    F.col("row1.origin").alias('origin'),
    F.col("row1.message").alias('message'),
    F.col("row1.code").alias('code')
)
    df_out5 = _m.select(
    F.col("row1.moment").alias('moment'),
    F.col("row1.job").alias('job_name'),
    F.col("row1.message").alias('message'),
    F.col("row1.root_pid").alias('root_pid')
)
    df_out = _m.select(
    F.lit(jobName).alias('job_name'),
    F.lit(context.source_table_name).alias('table_name'),
    F.lit('failed').alias('status'),
    F.lit(context.starttime).alias('created_date'),
    getCurrentDate().alias('modified_date'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(pid).alias('pid'),
    F.lit(fatherPid).alias('father_pid')
)
    df_out_load_status = _m.select(
    F.lit(pid).alias('pid'),
    F.lit(rootPid).alias('root_pid'),
    F.lit(fatherPid).alias('father_pid'),
    F.lit(context.source_system).alias('sourcesystem'),
    F.lit(context.source_table_name).alias('tablename'),
    F.lit('failed').alias('status'),
    getCurrentDate().alias('enddate')
)
    # --- tPostgresqlOutput tDBOutput_5
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.error_logs_table}"
    _res = write_delta(df_out10.select(F.col("moment").alias("moment"), F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("project").alias("project"), F.col("job").alias("job"), F.col("context").alias("context"), F.col("priority").alias("priority"), F.col("type").alias("type"), F.col("origin").alias("origin"), F.col("message").alias("message"), F.col("code").alias("code")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_5_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_6
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.control_table}"
    _res = write_delta(df_out.select(F.col("job_name").alias("job_name"), F.col("table_name").alias("table_name"), F.col("status").alias("status"), F.col("created_date").alias("created_date"), F.col("modified_date").alias("modified_date"), F.col("root_pid").alias("root_pid"), F.col("pid").alias("pid"), F.col("father_pid").alias("father_pid")), _t, 'INSERT')
    for _k, _v in _res.items():
        globalMap["tDBOutput_6_" + _k] = _v
    # --- tPostgresqlOutput tDBOutput_7
    _t = f"nivabupa_{env}_audit_catalog.nivabupa_audit_curated.{context.ods_data_load_status_table}"
    _res = write_delta(df_out_load_status.select(F.col("pid").alias("pid"), F.col("root_pid").alias("root_pid"), F.col("father_pid").alias("father_pid"), F.col("sourcesystem").alias("sourcesystem"), F.col("tablename").alias("tablename"), F.col("status").alias("status"), F.col("enddate").alias("enddate")), _t, 'UPDATE', keys=['pid', 'root_pid', 'father_pid'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_7_" + _k] = _v
    # --- tJavaRow tJavaRow_4
    row1 = single_row(df_row1)  # upstream flow read by the Java code
    _rows_out = []
    for _r in df_out5.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = out5 = _r.asDict()
        output_row = {}
        column1value = row1['message']
        job_name = row1['job']
        error_time = row1['moment']
        root_pid = row1['root_pid']
        _rows_out.append(tuple(output_row.get(c) for c in []))
    df_row6 = fixed_flow([], _rows_out)
    # --- tSendMail tSendMail_3
    for _r in df_row6.collect():  # Talend sends one mail per incoming row
        row6 = _r.asDict()
        tSendMail(to=context.toemail, from_=context.fromemail, subject=jconcat(jconcat('Talend Job Failed -', job_name), ' '), message=jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat(jconcat('<html>\r\n<body>\r\n<p> The talend job has been failed. Please find the job details below:</p>\r\n<p>Job Name: ', job_name), '</p>\r\n<p>Execution ID : '), root_pid), '</p>\r\n<p>Time:  '), error_time), '</p>\r\n<p>Error Message: '), column1value), '</p>\r\n</body>\r\n</html>'), smtp_host='mail.nivabupa.com', smtp_port=25, cc='carbon@example.com', bcc='blindcarbon@example.com', text_subtype='html', auth=False, dbutils=dbutils, env=env, die_on_error=True)

def sj_tPostjob_1():
    """Talend subjob starting at tPostjob_1."""
    globalMap["__current_component"] = 'tPostjob_1'
    # --- tPostjob tPostjob_1
    # tPostjob tPostjob_1: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_2()  # COMPONENT_OK tPostjob_1 -> tDBClose_2

def sj_tDBClose_2():
    """Talend subjob starting at tDBClose_2."""
    globalMap["__current_component"] = 'tDBClose_2'
    # --- tPostgresqlClose tDBClose_2 (DBClose_postgres_ods)
    # tPostgresqlClose tDBClose_2: nothing to do on Databricks (Delta, no connections)
    pass
    sj_tDBClose_3()  # SUBJOB_OK tDBClose_2 -> tDBClose_3

def sj_tDBClose_3():
    """Talend subjob starting at tDBClose_3."""
    globalMap["__current_component"] = 'tDBClose_3'
    # --- tPostgresqlClose tDBClose_3 (DBClose_postgres_log_db)
    # tPostgresqlClose tDBClose_3: nothing to do on Databricks (Delta, no connections)
    pass

def sj_tDBInput_3():
    """Talend subjob starting at tDBInput_3."""
    globalMap["__current_component"] = 'tDBInput_3'
    # --- tPostgresqlInput tDBInput_3 (dfr_info)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_dfr = by_position(read_sql(f"""
SELECT
  dfr.due_policy_number,
  dfr.due_application_id,
  app.application_id AS renewed_application_id,
  app.policy_nol AS application_policy_nol,
  app.gross_premium AS application_gwp,
  pol.policy_number AS renewed_policy_number,
  pol.policy_status AS renewed_policy_status,
  app.application_logged_date AS renewed_application_logged_date,
  pol.policy_end_date AS renewed_policy_end_date,
  pol.policy_start_date AS renewed_policy_start_date,
  pol.policy_cancellation_effective_date AS renewed_policy_term_date,
  pol.gross_premium AS renewed_gross_premium,
  pol.net_premium AS renewed_net_premium,
  pol.policy_tenure AS renewed_policy_tenure,
  pol.policy_nol - due_policy_nol AS number_lives_difference,
  CASE WHEN pol.policy_tenure <> dfr.due_policy_tenure THEN 'Y' ELSE 'N' END AS policy_tenure_change_flag,
  CASE
    WHEN (
      CAST(prod.plan_limit AS DECIMAL) + CAST(prod.floater_limit AS DECIMAL)
    ) - (
      CAST(dfr2.offered_upsell_individual_si AS DECIMAL) + CAST(dfr2.offered_upsell_floater_si AS DECIMAL)
    ) > 0
    THEN 'Y'
    ELSE 'N'
  END AS amount_suminsured_difference,
  prod.product_name,
  prod.card_type_variant,
  CASE WHEN dfr.due_variant <> prod.plan_variant THEN 'Y' ELSE 'N' END AS varient_change_flag,
  CASE
    WHEN pol.policy_tenure = '12'
    THEN CAST(pol.net_premium AS DECIMAL) - CAST(dfr2.offered_gross_premium_one_year AS DECIMAL)
    WHEN pol.policy_tenure = '24'
    THEN CAST(pol.net_premium AS DECIMAL) - CAST(dfr2.offered_gross_premium_two_year AS DECIMAL)
    WHEN pol.policy_tenure = '36'
    THEN CAST(pol.net_premium AS DECIMAL) - CAST(dfr2.offered_gross_premium_three_year AS DECIMAL)
  END AS amount_premium_difference,
  COALESCE(pol.policy_si, CAST(0.0 AS DECIMAL)),
  dfr.create_datetime_src,
  dfr.upd_datetime_src,
  CASE
    WHEN dfr.source_application = 'maximus'
    THEN 'Maximus'
    WHEN dfr.source_application = 'OHI'
    THEN 'OHI'
    ELSE NULL
  END AS source_application
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.dfr_info AS dfr
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pol
  ON dfr.due_policy_number = pol.previous_policy_no
  AND pol.business_model = 'B2C'
  AND pol.business_model = 'B2C'
  AND pol.renew_year_no <> '00'
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.application_master AS app
  ON app.application_id = pol.application_id
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.dfr_offering AS dfr2
  ON dfr.due_policy_number = dfr2.due_policy_number
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS prod
  ON dfr.due_policy_number = prod.policy_number
WHERE
  (
    dfr.upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR dfr.replication_date BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR dfr.last_updated_date_and_time BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR pol.last_updated_date_and_time BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR pol.upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR pol.replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR app.upd_datetime_src BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
    OR app.replicationdatetime BETWEEN '{context.last_load_date}' AND '{context.incremental_end_datetime}'
  )
"""), ['due_policy_number', 'due_application_id', 'renewed_application_id', 'application_policy_nol', 'application_gwp', 'renewed_policy_number', 'renewed_policy_status', 'renewed_application_logged_date', 'renewed_policy_end_date', 'renewed_policy_start_date', 'renewed_policy_term_date', 'renewed_gross_premium', 'renewed_net_premium', 'renewed_policy_tenure', 'number_lives_difference', 'policy_tenure_change_flag', 'amount_suminsured_difference', 'product_name', 'card_type_variant', 'varient_change_flag', 'amount_premium_difference', 'policy_si', 'create_datetime_src', 'upd_datetime_src', 'source_application'])
    df_dfr = talend_schema(df_dfr, [('due_policy_number', 'String'), ('due_application_id', 'String'), ('renewed_application_id', 'String'), ('application_policy_nol', 'Integer'), ('application_gwp', 'Double'), ('renewed_policy_number', 'String'), ('renewed_policy_status', 'String'), ('renewed_application_logged_date', 'Date'), ('renewed_policy_end_date', 'Date'), ('renewed_policy_start_date', 'Date'), ('renewed_policy_term_date', 'Date'), ('renewed_gross_premium', 'Double'), ('renewed_net_premium', 'Double'), ('renewed_policy_tenure', 'Double'), ('number_lives_difference', 'Double'), ('policy_tenure_change_flag', 'String'), ('amount_suminsured_difference', 'String'), ('product_name', 'String'), ('card_type_variant', 'String'), ('varient_change_flag', 'String'), ('amount_premium_difference', 'Double'), ('policy_si', 'String'), ('create_datetime_src', 'Date'), ('upd_datetime_src', 'Date'), ('source_application', 'String')])
    df_dfr = java_trim(df_dfr, ['due_policy_number', 'due_application_id', 'renewed_application_id', 'renewed_policy_number', 'renewed_policy_status', 'policy_tenure_change_flag', 'amount_suminsured_difference', 'product_name', 'card_type_variant', 'varient_change_flag', 'policy_si', 'source_application'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_4 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_pm = by_position(read_sql(f"""
SELECT
  product_name,
  card_type_variant,
  previous_policy_no
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pol
LEFT JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_product AS prod
  ON pol.policy_number = prod.policy_number
WHERE
  pol.business_model = 'B2C'
"""), ['product_name', 'card_type_variant', 'previous_policy_no'])
    df_pm = talend_schema(df_pm, [('product_name', 'String'), ('card_type_variant', 'String'), ('previous_policy_no', 'String')])
    df_pm = java_trim(df_pm, ['product_name', 'card_type_variant', 'previous_policy_no'])  # Talend trims these on read
    # --- tPostgresqlInput tDBInput_6 (policy_master)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_pm2 = by_position(read_sql(f"""
SELECT
  policy_number,
  COALESCE(net_premium, CAST(0.0 AS DECIMAL)),
  COALESCE(policy_si, CAST(0.0 AS DECIMAL))
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.policy_master AS pol
WHERE
  pol.business_model = 'B2C'
"""), ['policy_number', 'net_premium', 'policy_si'])
    df_pm2 = talend_schema(df_pm2, [('policy_number', 'String'), ('net_premium', 'Double'), ('policy_si', 'String')])
    df_pm2 = java_trim(df_pm2, ['policy_number', 'policy_si'])  # Talend trims these on read
    # --- tMap tMap_3
    _m = df_dfr.alias('dfr')
    _lk = df_pm.alias('pm')
    _lk = dedupe_lookup(_lk, ['previous_policy_no'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("dfr.due_policy_number")).eqNullSafe(F.col("pm.previous_policy_no")), 'left')
    _lk = df_pm2.alias('pm2')
    _lk = dedupe_lookup(_lk, ['policy_number'], keep='last')  # tMap UNIQUE_MATCH
    _m = _m.join(_lk, (F.col("dfr.due_policy_number")).eqNullSafe(F.col("pm2.policy_number")), 'left')
    df_out3 = _m.select(
    F.col("dfr.due_policy_number").alias('due_policy_number'),
    F.col("dfr.due_application_id").alias('due_application_id'),
    F.col("dfr.renewed_application_id").alias('renewed_application_id'),
    F.col("dfr.application_policy_nol").alias('application_policy_nol'),
    F.col("dfr.application_gwp").alias('application_gwp'),
    F.col("dfr.renewed_policy_number").alias('renewed_policy_number'),
    F.col("dfr.renewed_policy_status").alias('renewed_policy_status'),
    F.col("dfr.renewed_application_logged_date").alias('renewed_application_logged_date'),
    F.col("dfr.renewed_policy_end_date").alias('renewed_policy_end_date'),
    F.col("dfr.renewed_policy_start_date").alias('renewed_policy_start_date'),
    F.col("dfr.renewed_policy_term_date").alias('renewed_policy_term_date'),
    F.col("dfr.renewed_gross_premium").alias('renewed_gross_premium'),
    F.col("dfr.renewed_net_premium").alias('renewed_net_premium'),
    F.col("dfr.renewed_policy_tenure").alias('renewed_policy_tenure'),
    F.col("dfr.number_lives_difference").alias('number_lives_difference'),
    F.col("dfr.policy_tenure_change_flag").alias('policy_tenure_change_flag'),
    F.col("dfr.amount_suminsured_difference").alias('amount_suminsured_difference'),
    F.when(((((~ISNULL(F.col("dfr.product_name"))) & (~ISNULL(F.col("dfr.card_type_variant")))) & (~ISNULL(F.col("pm.product_name")))) & (~ISNULL(F.col("pm.card_type_variant")))), F.when((F.coalesce(F.col("dfr.product_name") == F.col("pm.product_name"), F.lit(False)) & F.coalesce(F.col("dfr.card_type_variant") == F.col("pm.card_type_variant"), F.lit(False))), F.lit('N')).otherwise(F.lit('Y'))).otherwise(F.lit('Y')).alias('product_change_flag'),
    F.when(((~ISNULL(F.col("dfr.renewed_net_premium"))) & (~ISNULL(F.col("pm2.net_premium")))), F.abs((F.col("dfr.renewed_net_premium") - F.col("pm2.net_premium"))).cast("int")).otherwise(F.lit(0)).alias('premium_change_flag'),
    F.col("dfr.amount_premium_difference").alias('amount_premium_difference'),
    F.when(((~ISNULL(F.col("dfr.policy_si"))) & (~ISNULL(F.col("pm2.policy_si")))), F.when(F.coalesce(F.col("dfr.policy_si") == F.col("pm2.policy_si"), F.lit(False)), F.lit('N')).otherwise(F.lit('Y'))).otherwise(F.lit('Y')).alias('suminsured_change_flag'),
    F.lit(None).alias('rider_addition_flag'),
    F.col("dfr.varient_change_flag").alias('varient_change_flag'),
    F.lit(None).alias('rider_migration_flag'),
    F.lit(None).alias('upsell_flag'),
    getCurrentDate().alias('creation_date_and_time'),
    F.lit('no').alias('deletion_status'),
    F.col("dfr.source_application").alias('source_application'),
    getCurrentDate().alias('last_updated_date_and_time'),
    F.col("dfr.create_datetime_src").alias('create_datetime_src'),
    F.col("dfr.upd_datetime_src").alias('upd_datetime_src')
)
    # --- tMap tMap_5
    _m = df_out3.alias('out3')
    _m = _m.withColumn("__var_product_change_flag", F.when(ISNULL(F.col("out3.product_change_flag")), F.lit('N')).otherwise(F.col("out3.product_change_flag")))
    _m = _m.withColumn("__var_rider_addition_flag", F.when(ISNULL(F.col("out3.rider_addition_flag")), F.lit('N')).otherwise(F.col("out3.rider_addition_flag")))
    _m = _m.withColumn("__var_varient_change_flag", F.when(ISNULL(F.col("out3.varient_change_flag")), F.lit('N')).otherwise(F.col("out3.varient_change_flag")))
    _m = _m.withColumn("__var_rider_migration_flag", F.when(ISNULL(F.col("out3.rider_migration_flag")), F.lit('N')).otherwise(F.col("out3.rider_migration_flag")))
    df_out4 = _m.select(
    F.col("out3.due_policy_number").alias('due_policy_number'),
    F.col("out3.due_application_id").alias('due_application_id'),
    F.col("out3.renewed_application_id").alias('renewed_application_id'),
    F.col("out3.application_policy_nol").alias('application_policy_nol'),
    F.col("out3.application_gwp").alias('application_gwp'),
    F.col("out3.renewed_policy_number").alias('renewed_policy_number'),
    F.col("out3.renewed_policy_status").alias('renewed_policy_status'),
    F.col("out3.renewed_application_logged_date").alias('renewed_application_logged_date'),
    F.col("out3.renewed_policy_end_date").alias('renewed_policy_end_date'),
    F.col("out3.renewed_policy_start_date").alias('renewed_policy_start_date'),
    F.col("out3.renewed_policy_term_date").alias('renewed_policy_term_date'),
    F.col("out3.renewed_gross_premium").alias('renewed_gross_premium'),
    F.col("out3.renewed_net_premium").alias('renewed_net_premium'),
    F.col("out3.renewed_policy_tenure").alias('renewed_policy_tenure'),
    F.col("out3.number_lives_difference").alias('number_lives_difference'),
    F.col("out3.policy_tenure_change_flag").alias('policy_tenure_change_flag'),
    F.col("out3.amount_suminsured_difference").alias('amount_suminsured_difference'),
    F.col("out3.product_change_flag").alias('product_change_flag'),
    F.col("out3.premium_change_flag").alias('premium_change_flag'),
    F.col("out3.amount_premium_difference").alias('amount_premium_difference'),
    F.col("out3.suminsured_change_flag").alias('suminsured_change_flag'),
    F.col("out3.rider_addition_flag").alias('rider_addition_flag'),
    F.col("out3.varient_change_flag").alias('varient_change_flag'),
    F.col("out3.rider_migration_flag").alias('rider_migration_flag'),
    F.when(((F.col("out3.premium_change_flag") == F.lit(100)) & (((F.coalesce(F.col("__var_product_change_flag") == F.lit('Y'), F.lit(False)) | F.coalesce(F.col("__var_rider_addition_flag") == F.lit('Y'), F.lit(False))) | F.coalesce(F.col("__var_varient_change_flag") == F.lit('Y'), F.lit(False))) | F.coalesce(F.col("__var_rider_migration_flag") == F.lit('Y'), F.lit(False)))), F.lit('Y')).otherwise(F.lit('N')).alias('upsell_flag'),
    F.col("out3.deletion_status").alias('deletion_status'),
    F.col("out3.source_application").alias('source_application'),
    F.col("out3.last_updated_date_and_time").alias('last_updated_date_and_time'),
    F.col("out3.create_datetime_src").alias('create_datetime_src'),
    F.col("out3.upd_datetime_src").alias('upd_datetime_src')
)
    # --- tUniqRow tUniqRow_2
    _uniq, _dups = tUniqRow(df_out4, ['due_policy_number'], case_sensitive=False)
    df_row11 = _uniq
    # --- tPostgresqlOutput tDBOutput_8 (renewed_info)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_row11.select(F.col("due_policy_number").alias("due_policy_number"), F.col("due_application_id").alias("due_application_id"), F.col("renewed_application_id").alias("renewed_application_id"), F.col("application_policy_nol").alias("application_policy_nol"), F.col("application_gwp").alias("application_gwp"), F.col("renewed_policy_number").alias("renewed_policy_number"), F.col("renewed_policy_status").alias("renewed_policy_status"), F.col("renewed_application_logged_date").alias("renewed_application_logged_date"), F.col("renewed_policy_end_date").alias("renewed_policy_end_date"), F.col("renewed_policy_start_date").alias("renewed_policy_start_date"), F.col("renewed_policy_term_date").alias("renewed_policy_term_date"), F.col("renewed_gross_premium").alias("renewed_gross_premium"), F.col("renewed_net_premium").alias("renewed_net_premium"), F.col("renewed_policy_tenure").alias("renewed_policy_tenure"), F.col("number_lives_difference").alias("number_lives_difference"), F.col("policy_tenure_change_flag").alias("policy_tenure_change_flag"), F.col("amount_suminsured_difference").alias("amount_suminsured_difference"), F.col("product_change_flag").alias("product_change_flag"), F.col("premium_change_flag").alias("premium_change_flag"), F.col("amount_premium_difference").alias("amount_premium_difference"), F.col("suminsured_change_flag").alias("suminsured_change_flag"), F.col("rider_addition_flag").alias("rider_addition_flag"), F.col("varient_change_flag").alias("varient_change_flag"), F.col("rider_migration_flag").alias("rider_migration_flag"), F.col("upsell_flag").alias("upsell_flag"), F.col("deletion_status").alias("deletion_status"), F.col("source_application").alias("source_application"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time"), F.col("create_datetime_src").alias("create_datetime_src"), F.col("upd_datetime_src").alias("upd_datetime_src")), _t, 'UPDATE_OR_INSERT', keys=['due_policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_8_" + _k] = _v
    sj_tDBInput_9()  # SUBJOB_OK tDBInput_3 -> tDBInput_9

def sj_tJava_10():
    """Talend subjob starting at tJava_10."""
    globalMap["__current_component"] = 'tJava_10'
    # --- tJava tJava_10
    pass  # Talend placeholder code
    sj_tDBInput_5()  # COMPONENT_OK tJava_10 -> tDBInput_5
    sj_tJava_11()  # SUBJOB_OK tJava_10 -> tJava_11

def sj_tDBInput_5():
    """Talend subjob starting at tDBInput_5."""
    globalMap["__current_component"] = 'tDBInput_5'
    # --- tPostgresqlInput tDBInput_5 (renewed_info)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row9 = by_position(read_sql(f"""
SELECT
  MAX(upd_datetime_src) AS last_load_date
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
"""), ['last_load_date'])
    df_row9 = talend_schema(df_row9, [('last_load_date', 'Date')])
    # --- tJavaRow tJavaRow_3
    _rows_out = []
    for _r in df_row9.collect():  # driver loop; flows into tJavaRow are small (watermark, error rows)
        input_row = row9 = _r.asDict()
        output_row = {}
        if (input_row['last_load_date'] is not None):
            context.last_load_date_main = TalendDate.formatDate('yyyy-MM-dd HH:mm:ss.SSS', input_row['last_load_date'])
        else:
            context.last_load_date_main = '2020-03-31 00:00:00'
        _rows_out.append(tuple(output_row.get(c) for c in ['last_load_date']))

def sj_tDBInput_9():
    """Talend subjob starting at tDBInput_9."""
    globalMap["__current_component"] = 'tDBInput_9'
    # --- tPostgresqlInput tDBInput_9 (renewed_info)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    df_row8 = by_position(read_sql(f"""
SELECT
  a.due_policy_number
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}` AS a
INNER JOIN `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.dfr_info AS b
  ON a.due_policy_number = b.due_policy_number
WHERE
  a.deletion_status = 'no' AND b.deletion_status = TRUE
"""), ['due_policy_number'])
    df_row8 = talend_schema(df_row8, [('due_policy_number', 'String')])
    # --- tMap tMap_6
    _m = df_row8.alias('row8')
    df_copyOfout4 = _m.select(
    F.col("row8.due_policy_number").alias('due_policy_number'),
    F.lit('yes').alias('deletion_status'),
    getCurrentDate().alias('last_updated_date_and_time')
)
    # --- tPostgresqlOutput tDBOutput_9 (renewed_info)
    _t = f"nivabupa_{env}_sales_catalog.nivabupa_sales_curated.{context.target_table_name}"
    _res = write_delta(df_copyOfout4.select(F.col("due_policy_number").alias("due_policy_number"), F.col("deletion_status").alias("deletion_status"), F.col("last_updated_date_and_time").alias("last_updated_date_and_time")), _t, 'UPDATE', keys=['due_policy_number'])
    for _k, _v in _res.items():
        globalMap["tDBOutput_9_" + _k] = _v

def sj_tDBRow_1():
    """Talend subjob starting at tDBRow_1."""
    globalMap["__current_component"] = 'tDBRow_1'
    # --- tPostgresqlRow tDBRow_1 (renewed_info_hist)
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    # schema cur_sales resolved at translation time from context.targetdbmainschema
    run_sql(f"""
INSERT INTO `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.hist_table_name}` (
  due_policy_number,
  due_application_id,
  renewed_application_id,
  application_policy_nol,
  application_gwp,
  renewed_policy_number,
  renewed_policy_status,
  renewed_application_logged_date,
  renewed_policy_end_date,
  renewed_policy_start_date,
  renewed_policy_term_date,
  renewed_gross_premium,
  renewed_net_premium,
  renewed_policy_tenure,
  number_lives_difference,
  policy_tenure_change_flag,
  amount_suminsured_difference,
  product_change_flag,
  premium_change_flag,
  amount_premium_difference,
  suminsured_change_flag,
  rider_addition_flag,
  varient_change_flag,
  rider_migration_flag,
  upsell_flag,
  creation_date_and_time,
  deletion_status,
  source_application,
  last_updated_date_and_time,
  create_datetime_src,
  upd_datetime_src
)
SELECT
  due_policy_number,
  due_application_id,
  renewed_application_id,
  application_policy_nol,
  application_gwp,
  renewed_policy_number,
  renewed_policy_status,
  renewed_application_logged_date,
  renewed_policy_end_date,
  renewed_policy_start_date,
  renewed_policy_term_date,
  renewed_gross_premium,
  renewed_net_premium,
  renewed_policy_tenure,
  number_lives_difference,
  policy_tenure_change_flag,
  amount_suminsured_difference,
  product_change_flag,
  premium_change_flag,
  amount_premium_difference,
  suminsured_change_flag,
  rider_addition_flag,
  varient_change_flag,
  rider_migration_flag,
  upsell_flag,
  creation_date_and_time,
  deletion_status,
  source_application,
  last_updated_date_and_time,
  create_datetime_src,
  upd_datetime_src
FROM `nivabupa_{env}_sales_catalog`.nivabupa_sales_curated.`{context.target_table_name}`
WHERE
  last_updated_date_and_time > '{context.last_load_date}'
""")


# COMMAND ----------

def main():
    _failed = []
    for _sj in (sj_tPrejob_1, ):
        try:
            _sj()
        except Exception as _exc:
            sj_tLogCatcher_1(_exc)
            _failed.append(_exc)
    sj_tPostjob_1()
    if _failed:
        raise _failed[0]


run_job(main)
