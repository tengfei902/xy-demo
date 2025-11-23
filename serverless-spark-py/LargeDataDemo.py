#!/usr/bin/env python3
"""
长时间运行的 PySpark SQL 任务
设计运行时间：5-15 分钟
"""

import time
import random
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import os

class LongRunningSparkSQLJob:
  def __init__(self):
    print("start to init LongRunningSparkSQLJob")
    self.spark = None
    self.start_time = None
    print("finished init LongRunningSparkSQLJob")

  def initialize_spark(self):
    """初始化 SparkSession 并进行配置优化"""
    self.start_time = time.time()

    self.spark = SparkSession.builder \
      .appName("LongRunningPySparkSQLJob") \
      .config("spark.sql.adaptive.enabled", "true") \
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
      .config("spark.sql.adaptive.skew.enabled", "true") \
      .config("spark.sql.shuffle.partitions", "200") \
      .config("spark.sql.autoBroadcastJoinThreshold", "-1") \
      .config("spark.executor.memory", "4g") \
      .config("spark.driver.memory", "2g") \
      .config("spark.executor.cores", "2") \
      .config("spark.executor.instances", "4") \
      .config("spark.default.parallelism", "200") \
      .config("spark.network.timeout", "600s") \
      .getOrCreate()

    # 设置日志级别
    # self.spark.sparkContext.setLogLevel("WARN")

  def generate_large_dataset(self):
    """生成大规模测试数据集"""
    print("start to generate_large_dataset")

    # 1. 生成用户数据 (50万用户)
    print("start to generate user data")
    users_schema = StructType([
      StructField("user_id", LongType(), True),
      StructField("username", StringType(), True),
      StructField("age", IntegerType(), True),
      StructField("gender", StringType(), True),
      StructField("user_level", IntegerType(), True),
      StructField("registration_date", DateType(), True)
    ])

    users_data = []
    for i in range(1, 500001):
      users_data.append((
        i,
        f"user_{i}",
        random.randint(18, 80),
        random.choice(["M", "F"]),
        random.randint(1, 5),
        # 随机注册日期（过去1-3650天）
        current_date()
      ))

    users_df = self.spark.createDataFrame(data=users_data, schema=users_schema)
    users_df.createOrReplaceTempView("users")
    print(f"finished generate user data: {users_df.count()}")

    # 2. 生成产品数据 (5000产品)
    print("start to generate product data")
    products_schema = StructType([
      StructField("product_id", LongType(), True),
      StructField("product_name", StringType(), True),
      StructField("price", DoubleType(), True),
      StructField("category_id", IntegerType(), True),
      StructField("status", StringType(), True)
    ])

    products_data = []
    for i in range(1, 5001):
      products_data.append((
        i,
        f"product_{i}",
        round(random.uniform(10, 1000), 2),
        random.randint(1, 100),
        random.choice(["ACTIVE", "INACTIVE"])
      ))

    products_df = self.spark.createDataFrame(products_data, products_schema)
    products_df.createOrReplaceTempView("products")
    print(f"finished generate product data: {products_df.count()}")

    # 3. 生成交易数据 (500万交易记录)
    print("start to generate trade data")
    transactions_schema = StructType([
      StructField("transaction_id", LongType(), True),
      StructField("user_id", LongType(), True),
      StructField("product_id", LongType(), True),
      StructField("transaction_time", TimestampType(), True),
      StructField("quantity", IntegerType(), True),
      StructField("amount", DoubleType(), True),
      StructField("status", StringType(), True)
    ])

    # 使用更高效的方式生成大量数据
    transactions_rdd = self.spark.sparkContext.parallelize(range(1, 5000001), 100)

    def generate_transaction(record_id):
      return (
        record_id,
        random.randint(1, 500000),  # user_id
        random.randint(1, 5000),    # product_id
        # 随机时间戳（过去一年内）
        from_utc_timestamp(
            current_timestamp() - expr(f"INTERVAL {random.randint(0, 31536000)} SECONDS"),
            "UTC"
        ),
        random.randint(1, 10),      # quantity
        round(random.uniform(1, 100), 2),  # amount
        random.choice(["COMPLETED", "CANCELLED"])
      )

    transactions_df = transactions_rdd.map(generate_transaction).toDF(transactions_schema)
    transactions_df.createOrReplaceTempView("transactions")
    print(f"finished generate trade data:{transactions_df.count()}")

    return transactions_df

  def complex_data_processing(self):
    """复杂数据转换和聚合处理"""
    print(msg="start to convert complext data")

    # 查询1: 数据关联和丰富
    query1 = """
        SELECT 
            t.transaction_id,
            t.user_id,
            t.product_id,
            t.amount,
            t.quantity,
            DATE(t.transaction_time) as transaction_date,
            HOUR(t.transaction_time) as transaction_hour,
            u.age,
            u.gender,
            u.user_level,
            p.price,
            p.category_id,
            (t.amount * t.quantity) as total_amount,
            CASE 
                WHEN t.amount > 50 THEN 'HIGH'
                WHEN t.amount > 20 THEN 'MEDIUM' 
                ELSE 'LOW'
            END as amount_segment
        FROM transactions t
        JOIN users u ON t.user_id = u.user_id
        JOIN products p ON t.product_id = p.product_id
        WHERE t.status = 'COMPLETED'
        AND p.status = 'ACTIVE'
        """

    enriched_df = self.spark.sql(query1)
    enriched_df.createOrReplaceTempView("enriched_transactions")
    print(f"finished fill data: {enriched_df.count()}")

    # 查询2: 聚合分析
    query2 = """
        SELECT 
            category_id,
            gender,
            user_level,
            transaction_hour,
            COUNT(*) as transaction_count,
            SUM(total_amount) as total_revenue,
            AVG(total_amount) as avg_transaction_value,
            MAX(total_amount) as max_transaction_value,
            MIN(total_amount) as min_transaction_value
        FROM enriched_transactions
        GROUP BY category_id, gender, user_level, transaction_hour
        HAVING COUNT(*) > 5
        """

    aggregated_df = self.spark.sql(query2)
    aggregated_df.createOrReplaceTempView("hourly_aggregates")
    print(f"finished aggregate data: {aggregated_df.count()}")

    # 查询3: 高级用户分析
    query3 = """
        WITH user_metrics AS (
            SELECT 
                user_id,
                COUNT(*) as total_transactions,
                SUM(total_amount) as lifetime_value,
                AVG(total_amount) as avg_transaction_size,
                MAX(transaction_date) as last_transaction_date,
                DATEDIFF(current_date(), MAX(transaction_date)) as days_since_last_transaction
            FROM enriched_transactions
            GROUP BY user_id
        ),
        category_metrics AS (
            SELECT
                category_id,
                COUNT(DISTINCT user_id) as unique_customers,
                SUM(total_amount) as category_revenue,
                PERCENTILE_APPROX(total_amount, 0.5) as median_transaction_value
            FROM enriched_transactions
            GROUP BY category_id
        )
        SELECT 
            um.*,
            cm.category_revenue,
            cm.median_transaction_value
        FROM user_metrics um
        CROSS JOIN (
            SELECT * FROM category_metrics 
            ORDER BY category_revenue DESC 
            LIMIT 1
        ) cm
        WHERE um.total_transactions > 3
        AND um.lifetime_value > 50
        """

    advanced_analysis_df = self.spark.sql(query3)
    print(f"finished analyze data: {advanced_analysis_df.count()}")

    return advanced_analysis_df

  def window_functions_analysis(self, processed_data):
    """窗口函数和复杂分析"""
    print("start to window analysis...")

    # 创建窗口规范
    user_window = Window.partitionBy("user_id").orderBy("transaction_date")
    category_window = Window.partitionBy("category_id").orderBy(col("total_revenue").desc())

    # 使用 DataFrame API 进行窗口计算
    windowed_df = self.spark.sql("""
            SELECT 
                user_id,
                product_id,
                total_amount,
                transaction_date,
                category_id
            FROM enriched_transactions
            WHERE user_id IS NOT NULL
        """)

    windowed_result = windowed_df \
      .withColumn("user_transaction_rank", row_number().over(user_window)) \
      .withColumn("user_cumulative_spend", sum("total_amount").over(user_window)) \
      .withColumn("user_avg_spend",
                  avg("total_amount").over(user_window.rowsBetween(Window.unboundedPreceding, Window.currentRow))) \
      .withColumn("days_between_transactions",
                  datediff(col("transaction_date"), lag("transaction_date", 1).over(user_window))) \
      .withColumn("category_revenue_rank", rank().over(category_window)) \
      .withColumn("prev_transaction_amount", lag("total_amount", 1).over(user_window)) \
      .withColumn("spend_trend",
                  when(col("total_amount") > col("prev_transaction_amount"), "INCREASING")
                  .when(col("total_amount") < col("prev_transaction_amount"), "DECREASING")
                  .otherwise("STABLE")) \
      .withColumn("customer_segment",
                  when(col("user_cumulative_spend") > 1000, "VIP")
                  .when(col("user_cumulative_spend") > 500, "PREMIUM")
                  .when(col("user_cumulative_spend") > 100, "STANDARD")
                  .otherwise("BASIC")) \
      .withColumn("segment_percent_rank",
                  percent_rank().over(Window.partitionBy("customer_segment").orderBy("total_amount")))

    windowed_result.createOrReplaceTempView("windowed_transactions")
    print(f"window analysis finished: {windowed_result.count()}")

    return windowed_result

  def iterative_computation(self, data):
    """迭代计算增加运行时间"""
    print("start to calculate")

    current_data = data.cache()
    iterations = 3

    for i in range(1, iterations + 1):
      print(f"calculate {i}/{iterations} times")
      iteration_start = time.time()

      # 复杂迭代计算
      current_data = current_data \
        .withColumn(f"iterated_value_{i}",
                    col("total_amount") * (1 + rand() * 0.1) * i) \
        .withColumn(f"complex_calc_{i}",
                    expr(f"""
                               CASE 
                                 WHEN user_level = 1 THEN total_amount * 0.9
                                 WHEN user_level = 2 THEN total_amount * 1.0  
                                 WHEN user_level = 3 THEN total_amount * 1.1
                                 WHEN user_level = 4 THEN total_amount * 1.2
                                 ELSE total_amount * 1.05
                               END * {i}
                           """))

      # 执行聚合操作
      iteration_result = current_data \
        .groupBy("customer_segment", "category_id") \
        .agg(
          sum(f"complex_calc_{i}").alias(f"segment_category_revenue_{i}"),
          avg(f"iterated_value_{i}").alias(f"avg_iterated_value_{i}"),
          count("*").alias("record_count"),
          stddev(f"complex_calc_{i}").alias(f"spend_volatility_{i}")
      ) \
        .cache()

      count_result = iteration_result.count()
      iteration_time = time.time() - iteration_start

      print(f"loop {i} records: {count_result}, cost: {iteration_time:.2f}s")

      # 显示部分结果
      iteration_result.show(5, truncate=False)

      # 暂停一段时间增加运行时间
      if i < iterations:
        print("waiting 30s for next loop...")
        time.sleep(30)

    return current_data

  def save_results(self, data):
    """保存结果数据"""
    print("start to save result...")

    output_base_path = "tos://tengfei-test/data/spark_sql_long_running_output"

    # 保存为 Parquet 格式
    parquet_path = f"{output_base_path}/parquet"
    data.write \
      .mode("overwrite") \
      .option("compression", "snappy") \
      .parquet(parquet_path)
    print(f"Parquet result saved: {parquet_path}")

    # 保存为 JSON 格式
    json_path = f"{output_base_path}/json"
    data.select("user_id", "customer_segment", "total_amount", "user_cumulative_spend") \
      .write \
      .mode("overwrite") \
      .json(json_path)
    print(f"JSON result saved: {json_path}")

    # 保存为 CSV 格式
    csv_path = f"{output_base_path}/csv"
    data.select("user_id", "customer_segment", "total_amount") \
      .limit(100000) \
      .write \
      .mode("overwrite") \
      .option("header", "true") \
      .csv(csv_path)
    print(f"CSV result saved: {csv_path}")

  def run(self):
    """运行完整任务"""
    try:
      print("start to run biz process")
      print("start initialize_spark")
      # 1. 初始化 Spark
      self.initialize_spark()

      print("finished initialize_spark")

      # 2. 生成大规模数据集
      base_data = self.generate_large_dataset()

      # 3. 复杂数据处理
      processed_data = self.complex_data_processing()

      # 4. 窗口函数分析
      windowed_data = self.window_functions_analysis(processed_data)

      # 5. 迭代计算
      final_data = self.iterative_computation(windowed_data)

      # 6. 保存结果
      self.save_results(final_data)

      # 计算总运行时间
      total_time = time.time() - self.start_time
      print(f"job completed!")
      print(f"total cost: {total_time:.2f} s ({total_time/60:.2f} min)")

    except Exception as e:
      print(f"job failed: {str(e)}")
      import traceback
      traceback.print_exc()
    finally:
      if self.spark:
        self.spark.stop()
        print("SparkSession closed")

def main():
  """主函数"""
  print("start to run main py script")
  job = LongRunningSparkSQLJob()
  job.run()

if __name__ == "__main__":
  print("start to invoke main")
  main()