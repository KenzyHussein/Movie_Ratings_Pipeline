import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, split, explode, when, 
    count, avg, round as spark_round, current_timestamp,
    coalesce, array
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, LongType, ArrayType
)

spark = SparkSession.builder \
    .appName("MovieRatingsStreaming") \
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
INPUT_TOPIC = "processed_ratings"
PG_URL = "jdbc:postgresql://postgres:5432/movies_analytics"
PG_USER = "admin"
PG_PASSWORD = "admin_password"

# مخطط السجل الفردي
single_schema = StructType([
    StructField("user_id", IntegerType(), True),
    StructField("movie_id", IntegerType(), True),
    StructField("rating", DoubleType(), True),
    StructField("timestamp", LongType(), True),
    StructField("age", IntegerType(), True),
    StructField("gender", StringType(), True),
    StructField("occupation", StringType(), True),
    StructField("zip_code", StringType(), True),
    StructField("title", StringType(), True),
    StructField("genre", StringType(), True),
    StructField("release_year", StringType(), True)
])

# 1. قراءة الاستريم من كافكا من البداية
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", INPUT_TOPIC) \
    .option("startingOffsets", "earliest") \
    .load()

raw_str = col("value").cast("string")

# دعم الرسالة سواء وصلت كـ Array [{...}] أو كـ Object فردي {...}
parsed_array = from_json(raw_str, ArrayType(single_schema))
parsed_single = array(from_json(raw_str, single_schema))

parsed_df = raw_stream.select(
    coalesce(parsed_array, parsed_single).alias("data_array")
).select(explode(col("data_array")).alias("data")).select("data.*")

clean_df = parsed_df.filter(
    col("user_id").isNotNull() & col("movie_id").isNotNull() & col("rating").isNotNull())

enriched_df = clean_df.withColumn("age_group",when(col("age") < 18, "<18").when((col("age") >= 18) & (col("age") <= 35), "18-35").when((col("age") >= 36) & (col("age") <= 50), "36-50").otherwise("50+"))

# 2. معالجة وحفظ كل دفعة في PostgreSQL
def process_batch(batch_df, batch_id):
    count_records = batch_df.count()
    print(f"\n==================== [ BATCH {batch_id} ] ====================")
    print(f">> Total Processed Records: {count_records}")
    
    if count_records == 0:
        return

    batch_df.select("user_id", "movie_id", "title", "genre", "rating").show(3, truncate=False)
    batch_df.persist()

    movie_metrics = batch_df.groupBy("movie_id", "title").agg(
        count("rating").alias("total_ratings"),
        spark_round(avg("rating"), 2).alias("avg_rating")
    ).withColumn("last_updated", current_timestamp())

    category_metrics = batch_df.filter(col("genre").isNotNull()) \
        .withColumn("category", explode(split(col("genre"), "\\|"))) \
        .groupBy("category").agg(
            count("rating").alias("total_ratings"),
            spark_round(avg("rating"), 2).alias("avg_rating")
        ).withColumn("last_updated", current_timestamp())

    yearly_metrics = batch_df.filter(col("release_year").isNotNull()) \
        .groupBy("release_year").agg(
            count("rating").alias("total_ratings"),
            spark_round(avg("rating"), 2).alias("avg_rating")
        ).withColumn("last_updated", current_timestamp())

    demographics_metrics = batch_df.groupBy("gender", "occupation", "age_group").agg(
        count("rating").alias("total_ratings"),
        spark_round(avg("rating"), 2).alias("avg_rating")
    ).withColumn("last_updated", current_timestamp())

    # اتصال قاعدة البيانات وكتابة الـ Upsert
    spark._jvm.Class.forName("org.postgresql.Driver")
    db_props = spark._jvm.java.util.Properties()
    db_props.setProperty("user", PG_USER)
    db_props.setProperty("password", PG_PASSWORD)
    conn = spark._jvm.java.sql.DriverManager.getConnection(PG_URL, db_props)
    stmt = conn.createStatement()

    def upsert_records(df, table_name, conflict_cols, update_cols):
        rows = df.collect()
        for r in rows:
            cols = list(r.asDict().keys())
            vals = []
            for c in cols:
                v = r[c]
                if v is None:
                    vals.append("NULL")
                elif isinstance(v, (int, float)):
                    vals.append(str(v))
                else:
                    clean_v = str(v).replace("'", "''")
                    vals.append(f"'{clean_v}'")

            insert_clause = (
                f"INSERT INTO {table_name} ({', '.join(cols)}) "
                f"VALUES ({', '.join(vals)})"
            )

            # الجمع التراكمي: t = الصف القديم في الجدول، EXCLUDED = الصف الجديد
            update_clause = f"""
                total_ratings = {table_name}.total_ratings + EXCLUDED.total_ratings,
                avg_rating = ROUND((
                    ({table_name}.avg_rating * {table_name}.total_ratings
                    + EXCLUDED.avg_rating * EXCLUDED.total_ratings)
                    / ({table_name}.total_ratings + EXCLUDED.total_ratings)
                )::numeric, 2),
                last_updated = EXCLUDED.last_updated
            """

            conflict_clause = (
                f"ON CONFLICT ({', '.join(conflict_cols)}) DO UPDATE SET {update_clause}"
            )
            stmt.executeUpdate(f"{insert_clause} {conflict_clause};")

    upsert_records(movie_metrics, "movie_analytics", ["movie_id"], ["total_ratings", "avg_rating", "last_updated"])
    upsert_records(category_metrics, "category_analytics", ["category"], ["total_ratings", "avg_rating", "last_updated"])
    upsert_records(yearly_metrics, "yearly_analytics", ["release_year"], ["total_ratings", "avg_rating", "last_updated"])
    upsert_records(demographics_metrics, "demographics_analytics", ["gender", "occupation", "age_group"], ["total_ratings", "avg_rating", "last_updated"])

    stmt.close()
    conn.close()
    batch_df.unpersist()
    print(">> Successfully saved to PostgreSQL tables!")

query = enriched_df.writeStream \
    .foreachBatch(process_batch) \
    .outputMode("update") \
    .option("checkpointLocation", "/tmp/spark_checkpoints_v3") \
    .start()

query.awaitTermination()
