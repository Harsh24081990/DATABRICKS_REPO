# On-Prem Oracle Read & SQL Query

## 1. Python: Read Data from On-Prem (Oracle)

```python
### Def-Read data from onprem (Oracle) !!!

def get_data_from_onprem (edw_driver, url, sql_query, max_cores, fetchsize=100000):

    src_df = (
        spark.read.format("jdbc")
        .option("driver", edw_driver)
        .option("url", url)
        .option("query", sql_query)
        .option("numPartitions", str(max_cores))
        .option("fetchsize", str(fetchsize))
        .option("oracle.net.keepAlive", "true")
        .option("oracle.net.TCP_KEEPIDLE", "30000")
        .option("oracle.net.TCP_KEEPINTERVAL", "30000")
        .option("batchSize", "100000")
        .option("autoCommit", "true")
        .option("isolationLevel", "NONE")
        .load()
    )
    return src_df
#--------------------------------------------------

### Read incremental data from onprem !!!
```

---

## 2. SQL: Join and Incremental Filter Query

```sql
    coalesce(pct.troop_elig_ind, bal.troop_elig_ind)          AS TROOP_ELIG_IND,
    coalesce(pct.formulary_ind, bal.formulary_ind)            AS FORMULARY_IND,
    coalesce(pct.generic_avail_cd, bal.generic_avail_cd)      AS GENERIC_AVAIL_CD,
    coalesce(pct.icd9_diag_cd, bal.icd9_diag_cd)              AS ICD9_DIAG_CD,
    coalesce(pct.phar_npi_id, bal.phar_npi_id)                AS PHAR_NPI_ID,
    coalesce(pct.specific_ther_class_cd, bal.specific_ther_class_cd) AS SPECIFIC_THER_CLASS_CD,
    coalesce(pct.stc_ther_class_cd, bal.stc_ther_class_cd)    AS STC_THER_CLASS_CD,
    coalesce(pct.drug_cov_status_cd, bal.drug_cov_status_cd)  AS DRUG_COV_STATUS_CD,
    coalesce(pct.medicaid_pymt_cd, bal.medicaid_pymt_cd)      AS MEDICAID_PYMT_CD,
    bal.orig_document_key                                     AS ORIG_DOCUMENT_KEY,
    coalesce(pct.pbp_segment_id, bal.pbp_segment_id)          AS PBP_SEGMENT_ID
FROM
    {full_bt_table_name} BAL
LEFT JOIN
    {full_pct_table_name} PCT
ON
    BAL.ADJ_DATE = PCT.ADJ_DATE AND
    BAL.SRC_ORIG_DOCUMENT_ID = PCT.SRC_ORIG_DOCUMENT_ID AND
    BAL.ARGUS_CUST_NBR = PCT.ARGUS_CUST_NBR
    --AND BAL.ARGUS_CLM_TYPE_CD = PCT.ARGUS_CLM_TYPE_CD
WHERE
    PCT.DOCUMENT_KEY IS NOT NULL AND
    PCT.ARGUS_CLM_TYPE_CD in ('A', 'D', 'P')
    AND BAL.ACTION_TIMESTAMP > (select max (action_timestamp) from {full_control_table_name} where table_name = '{bt_table_name}')
)
```