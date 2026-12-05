from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, from_json, count, avg
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType
from pyspark.sql.functions import window

import sys

from dotenv import load_dotenv
import os

load_dotenv()

#==============================================================================================

mongo_url = f"mongodb://{os.getenv('BIGDATA_MONGO_HOST')}:{os.getenv('BIGDATA_MONGO_PORT')}/"
mongo_db = os.getenv('BIGDATA_MONGO_DBNAME')
mongo_raw = os.getenv('BIGDATA_MONGO_RAW_COLLECTION')
mongo_processed = os.getenv('BIGDATA_MONGO_PROCESSED_COLLECTION')
kafka_url = f"{os.getenv('BIGDATA_KAFKA_HOST')}:{os.getenv('BIGDATA_KAFKA_PORT')}"

def mdb_write(batch, batch_id):
    batch.write\
        .format("mongodb")\
        .mode("append")\
        .option("spark.mongodb.connection.uri", mongo_url)\
        .option("database", mongo_db)\
        .option("collection", mongo_raw)\
        .save()
    
def mdb_processed_write(batch, batch_id):
    batch.write\
        .format("mongodb")\
        .mode("append")\
        .option("spark.mongodb.connection.uri", mongo_url)\
        .option("database", mongo_db)\
        .option("collection", mongo_processed)\
        .save()
    
#==============================================================================================

spark = SparkSession.builder.appName("Traffic Data").getOrCreate()

#Read from kafka stream
#==============================================================================================
df: DataFrame = spark.readStream\
.format("kafka")\
.option("kafka.bootstrap.servers", kafka_url)\
.option("subscribe", "vehicle_positions")\
.load()

#Define schema for the json column
#==============================================================================================
schema = StructType([
    StructField("name", StringType()),
    StructField("origin", StringType()),
    StructField("destination", StringType()),
    StructField("time", TimestampType()),
    StructField("link", StringType()),
    StructField("position", FloatType()),
    StructField("spacing", FloatType()),
    StructField("speed", FloatType())
])

#df is a kafka message, with a binary "value" field
#We need to cast it into json string
#==============================================================================================
df = df.select(from_json(col("value").cast("string"), schema).alias("data"))
df = df.select("data.*")

#Write raw data to mongo
#==============================================================================================
mdb_raw_query = df.writeStream.outputMode("append").foreachBatch(mdb_write).start()

#Perform all the required calculations
#==============================================================================================
df = df.select("time", "link", "name", "speed")

df = df.withWatermark("time", "1 milliseconds").groupby(window("time", "1 seconds"), "link").agg(
    count("name").alias("vcount"),
    avg("speed").alias("vspeed"),
)

df = df.select(col("window.start").alias("time"), col("link"), col("vcount"), col("vspeed"))

#Write processed data to mongodb
#==============================================================================================
mdb_processed_query = df.writeStream.outputMode("append").foreachBatch(mdb_processed_write).start()

mdb_raw_query.awaitTermination()
mdb_processed_query.awaitTermination()
