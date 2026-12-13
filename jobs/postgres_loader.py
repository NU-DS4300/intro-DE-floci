"""Load the RDS Postgres tables into the bronze layer, one full copy per run.

    spark-submit /home/iceberg/jobs/postgres_loader.py

Reads as `etluser`, which can only SELECT. The JDBC endpoint comes from the RDS
API rather than a hard-coded host, as it would against a real AWS account.
"""

import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

DB_INSTANCE = "formularynetwork-db"
DB_NAME = "formularynetwork"
USERNAME = "etluser"
PASSWORD = "etlpassword"

# Source table -> (bronze table, [(column, Iceberg type)]). Casting makes the
# Postgres -> Iceberg type mapping explicit (SERIAL arrives as INT, for example).
TABLES = {
    "geographic": ("bronze.geographic", [
        ("countyname", "string"), ("statename", "string"), ("county", "string"), ("ma_region_code", "string"),
        ("ma_region", "string"), ("pdp_region_code", "string"), ("pdp_region", "string")
    ]),
    "plan": ("bronze.plan", [
        ("id", "int"), ("contract_id", "string"), ("plan_id", "string"), ("segment_id", "string"),
        ("contract_name", "string"), ("plan_name", "string"), ("formulary_id", "string"),
        ("premium", "decimal(12,2)"), ("deductible", "decimal(12,2)"),
        ("ma_region_code", "string"), ("pdp_region_code", "string"),
        ("state", "string"), ("county_code", "string"),
        ("snp", "string"), ("plan_suppressed_yn", "string"),
    ]),
    "cost": ("bronze.cost", [
        ("id", "int"), ("contract_id", "string"), ("plan_id", "string"), ("segment_id", "string"),
        ("coverage_level", "int"), ("tier", "int"), ("days_supply", "int"),

        ("cost_type_pref", "int"), ("cost_amt_pref", "decimal(12,2)"),
        ("cost_min_amt_pref", "decimal(12,2)"), ("cost_max_amt_pref", "decimal(12,2)"),

        ("cost_type_nonpref", "int"), ("cost_amt_nonpref", "decimal(12,2)"),
        ("cost_min_amt_nonpref", "decimal(12,2)"), ("cost_max_amt_nonpref", "decimal(12,2)"),

        ("cost_type_mail_pref", "int"), ("cost_amt_mail_pref", "decimal(12,2)"),
        ("cost_min_amt_mail_pref", "decimal(12,2)"), ("cost_max_amt_mail_pref", "decimal(12,2)"),

        ("cost_type_mail_nonpref", "int"), ("cost_amt_mail_nonpref", "decimal(12,2)"),
        ("cost_min_amt_mail_nonpref", "decimal(12,2)"), ("cost_max_amt_mail_nonpref", "decimal(12,2)"),

        ("tier_specialty_yn", "string"), ("ded_applies_yn", "string"),
    ]),
    "formulary": ("bronze.formulary", [
        ("id", "int"), ("formulary_id", "string"), ("formulary_version", "string"),
        ("contract_year", "string"), ("rxcui", "string"), ("ndc", "string"),
        ("tier_level_value", "int"), ("quantity_limit_yn", "string"),
        ("quantity_limit_amount", "string"), ("quantity_limit_days", "string"),
        ("prior_authorization_yn", "string"), ("step_therapy_yn", "string"),
    ]),

}


def jdbc_url():
    endpoint = boto3.client("rds").describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]["Endpoint"]
    return f"jdbc:postgresql://{endpoint['Address']}:{endpoint['Port']}/{DB_NAME}"


def main():
    spark = SparkSession.builder.appName("postgres-to-bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    url = jdbc_url()
    print(f"Reading from {url} as {USERNAME}")

    for source, (target, columns) in TABLES.items():
        df = (
            spark.read.format("jdbc")
            .option("driver", "org.postgresql.Driver")
            .option("url", url)
            .option("dbtable", source)
            .option("user", USERNAME)
            .option("password", PASSWORD)
            .load()
            .select(*[col(name).cast(dtype) for name, dtype in columns])
        )
        # Full refresh: replace every row. The previous load stays reachable
        # as an older snapshot.
        df.writeTo(target).overwrite(lit(True))
        print(f"{source} -> {target}: {spark.table(target).count()} rows")

    spark.stop()


if __name__ == "__main__":
    main()
