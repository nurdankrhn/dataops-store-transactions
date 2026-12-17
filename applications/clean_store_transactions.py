from pyspark.sql import SparkSession, functions as F


# ==========================================================
# Configuration
# ==========================================================

# RustFS Configuration
S3_ENDPOINT = "http://rustfs:9000"
S3_REGION = "us-east-1"
S3_ACCESS_KEY = "dataops"
S3_SECRET_KEY = "Ankara06"

SOURCE_PATH = "s3a://dataops-bronze/raw/dirty_store_transactions.csv"

# PostgreSQL Configuration
POSTGRES_URL = "jdbc:postgresql://postgres-train:5432/traindb"
POSTGRES_USER = "train"
POSTGRES_PASSWORD = "Ankara06"

TARGET_TABLE = "public.clean_data_transactions"


# ==========================================================
# Spark Session
# ==========================================================

spark = (
    SparkSession.builder
    .appName("StoreTransactionsETL")
    .getOrCreate()
)


# ==========================================================
# Hadoop S3A Configuration
# ==========================================================

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set("fs.s3a.endpoint", S3_ENDPOINT)
hadoop_conf.set("fs.s3a.endpoint.region", S3_REGION)
hadoop_conf.set("fs.s3a.access.key", S3_ACCESS_KEY)
hadoop_conf.set("fs.s3a.secret.key", S3_SECRET_KEY)
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")

hadoop_conf.set(
    "fs.s3a.aws.credentials.provider",
    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
)


try:

    # ======================================================
    # 1. Extract: Read raw data from RustFS
    # ======================================================

    raw_df = (
        spark.read
        .option("header", True)
        .option("escape", '"')
python - <<'PY'
from pathlib import Path
import re

path = Path("clean_store_transactions.py")
text = path.read_text()
match = re.search(r"(?m)^([ \t]*)finally\s*:", text)
if not match:
    raise SystemExit("Could not find a finally block.")

indent = match.group(1) + "    "
block = """# Validate loaded row count
loaded_count = (
    spark.read
    .format("jdbc")
    .option("url", POSTGRES_URL)
    .option("dbtable", TARGET_TABLE)
    .option("user", POSTGRES_USER)
    .option("password", POSTGRES_PASSWORD)
    .option("driver", "org.postgresql.Driver")
    .load()
    .count()
)

if loaded_count != clean_count:
    raise ValueError("PostgreSQL row count mismatch.")

print(f"PostgreSQL verified row count: {loaded_count}")
"""
addition = "".join(indent + line if line.strip() else line for line in block.splitlines(keepends=True))
path.write_text(text[:match.start()] + addition + text[match.start():])
PY        .option("inferSchema", False)
        .csv(SOURCE_PATH)
    )

    # Standardize column names
    raw_df = raw_df.toDF(
        *[column.strip().lower() for column in raw_df.columns]
    ).cache()

    raw_count = raw_df.count()

    print(f"Raw row count: {raw_count}")

    raw_df.printSchema()
    raw_df.show(10, truncate=False)


    # ======================================================
    # 2. Transform: Clean and standardize data
    # ======================================================

    df = (
        raw_df

        # Standardize store IDs
        .withColumn(
            "store_id",
            F.upper(F.trim("store_id"))
        )

        # Remove unwanted characters around store locations
        .withColumn(
            "store_location",
            F.trim(
                F.regexp_replace(
                    "store_location",
                    r"^[^\p{L}]+|[^\p{L}]+$",
                    ""
                )
            )
        )

        # Standardize product categories
        .withColumn(
            "product_category",
            F.initcap(F.trim("product_category"))
        )

        # Extract valid eight-digit product IDs
        .withColumn(
            "product_id",
            F.regexp_extract(
                F.trim("product_id"),
                r"^([0-9]{8})[^0-9]*$",
                1
            )
        )

        # Rename and convert transaction date
        .withColumnRenamed("date", "transaction_date")

        .withColumn(
            "transaction_date",
            F.expr("try_cast(transaction_date as date)")
        )
    )


    # Remove currency symbols and convert monetary columns
    # to decimal values.

    monetary_columns = ["mrp", "cp", "discount", "sp"]

    for column in monetary_columns:

        df = df.withColumn(
            column,
            F.regexp_replace(
                F.trim(F.col(column)),
                r"[$,]",
                ""
            )
        )

        df = df.withColumn(
            column,
            F.expr(f"try_cast({column} as decimal(12,2))")
        )


    # ======================================================
    # 3. Data Quality: Remove invalid and missing values
    # ======================================================

    valid_df = (
        df.dropna()
        .filter(
            (F.col("store_id") != "")
            & (F.col("store_location") != "")
            & (F.col("product_category") != "")
            & (F.length("product_id") == 8)
            & (F.col("mrp") > 0)
            & (F.col("cp") >= 0)
            & (F.col("discount") >= 0)
            & (F.col("discount") <= F.col("mrp"))
            & (F.col("sp") >= 0)
        )
    ).cache()

    valid_count = valid_df.count()


    # ======================================================
    # 4. Remove duplicate records
    # ======================================================

    clean_df = valid_df.dropDuplicates().cache()

    clean_count = clean_df.count()

    invalid_count = raw_count - valid_count
    duplicate_count = valid_count - clean_count


    # ======================================================
    # 5. Data Quality Report
    # ======================================================

    print("=" * 60)
    print("DATA QUALITY REPORT")
    print("=" * 60)

    print(f"Raw rows              : {raw_count}")
    print(f"Invalid rows removed  : {invalid_count}")
    print(f"Duplicates removed    : {duplicate_count}")
    print(f"Clean rows            : {clean_count}")

    print("=" * 60)

    if clean_count == 0:
        raise ValueError(
            "No valid records available for loading."
        )

    clean_df.printSchema()
    clean_df.show(10, truncate=False)


    # ======================================================
    # 6. Load: Write clean data into PostgreSQL
    # ======================================================

    (
        clean_df.write
        .format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", TARGET_TABLE)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
    )

    print(
        f"Successfully loaded {clean_count} rows "
        f"into {TARGET_TABLE}"
    )

    # Validate loaded row count
    loaded_count = (
        spark.read
        .format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", TARGET_TABLE)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
        .count()
    )

    if loaded_count != clean_count:
        raise ValueError("PostgreSQL row count mismatch.")

    print(f"PostgreSQL verified row count: {loaded_count}")

    # ======================================================
    # 7. Validate PostgreSQL loaded row count
    # ======================================================

    loaded_count = (
        spark.read
        .format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", TARGET_TABLE)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
        .count()
    )

    if loaded_count != clean_count:
        raise ValueError(
            f"PostgreSQL row count mismatch: "
            f"expected {clean_count}, found {loaded_count}"
        )

    print("=" * 60)
    print("POSTGRESQL LOAD VALIDATION")
    print("=" * 60)
    print(f"Expected row count : {clean_count}")
    print(f"Loaded row count   : {loaded_count}")
    print("Validation status  : SUCCESS")
    print("=" * 60)


finally:
    spark.stop()
