from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
spark = SparkSession.builder \
 .appName("KafkaSparkOrdersWorkshop") \
 .getOrCreate()
spark.sparkContext.setLogLevel("WARN")
schema = StructType([
 StructField("customer", StringType(), True),
 StructField("product", StringType(), True),
 StructField("price", IntegerType(), True)
])
raw_df = spark.readStream \
 .format("kafka") \
 .option("kafka.bootstrap.servers", "localhost:9092") \
 .option("subscribe", "orders") \
 .option("startingOffsets", "latest") \
 .load()
json_df = raw_df.selectExpr("CAST(value AS STRING) as json_value")
orders_df = json_df.select(from_json(col("json_value"), schema).alias("data")) \
 .select("data.*")

##################################################################################################
# Task code will be written below this line
# Task 1 (Show Incoming Orders)

# query = orders_df.writeStream \
#  .outputMode("append") \
#  .format("console") \
#  .option("truncate", False) \
#  .start()
# query.awaitTermination()

##################################################################################################
# Task 2 (Select Product Names Only)

# products_df = orders_df.select("product")

# products_df.writeStream.outputMode("append").format("console") \
#     .option("truncate", False).start().awaitTermination()

##################################################################################################
# Task 3 (Filter Expensive Orders)

# expensive_df = orders_df.filter(col("price") > 500)

# expensive_df.writeStream.outputMode("append").format("console") \
#     .option("truncate", False).start().awaitTermination()

##################################################################################################
# Task 4 (Add Discounted Price)

# discount_df = orders_df.withColumn("discounted_price", col("price") * 0.9)

# discount_df.writeStream.outputMode("append").format("console") \
#     .option("truncate", False).start().awaitTermination()

##################################################################################################
# Bonus task (Count Orders per Customer)

count_df = orders_df.groupBy("customer").count()
query = count_df.writeStream \
 .outputMode("complete") \
 .format("console") \
 .option("truncate", False) \
 .start()
query.awaitTermination()

