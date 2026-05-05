package cn.itcast

import org.apache.spark.sql.{Dataset, Row, SparkSession}
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.types.{DataTypes, StructField, StructType}
import org.apache.spark.sql.functions._

object sparkstreaming_kafka {
  @throws[Exception]
  def main(args: Array[String]): Unit = {
    // 1. 创建 SparkSession
    val spark = SparkSession.builder
      .appName("WebsiteTrafficAnalysis")
      .master("local[2]") // 本地调试
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // 2. 定义 schema （和 Kafka 中的数据对应）
    val schema = new StructType(Array[StructField](
      DataTypes.createStructField("user_id", DataTypes.StringType, true),
      DataTypes.createStructField("item_id", DataTypes.StringType, true),
      DataTypes.createStructField("keyword", DataTypes.StringType, true),
      DataTypes.createStructField("action_type", DataTypes.StringType, true),
      DataTypes.createStructField("event_time", DataTypes.StringType, true),
      DataTypes.createStructField("duration_seconds", DataTypes.IntegerType, true)
    ))

    // 3. 从 Kafka 读取数据
    val kafkaDF = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "192.168.121.134:9092")
      .option("subscribe", "processed_user_behaviors")
      .option("startingOffsets", "earliest")
      .load()

    // 4. 解析 JSON
    val jsonDF = kafkaDF
      .selectExpr("CAST(value AS STRING) as json")
      .select(from_json(col("json"), schema).as("data"))
      .select("data.*")
      // 解析 event_time
      .withColumn("event_time", to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss"))
      // 生成 day_of_week 字段
      .withColumn("day_of_week", date_format(col("event_time"), "EEEE"))

    // 5. 增加 watermark （基于 event_time）
    val withEventTime = jsonDF.withWatermark("event_time", "2 minutes")

    // 星期几统计
    val weekStats = jsonDF
      .groupBy("day_of_week")
      .count()
      .orderBy(col("count").desc)
    // 窗口统计（热词排序）
    val hotwords = withEventTime
      .groupBy(
        window(col("event_time"), "1 minute", "30 seconds"),
        col("keyword")
      )
      .count()
      .orderBy(col("count").desc)
    // 6. 输出到控制台
    val hotquery = hotwords.writeStream
      .outputMode("complete")
      .format("console")
      .option("truncate", "false")
      .start()

    val weekQuery = weekStats.writeStream
      .outputMode("complete")
      .format("console")
      .option("truncate", false)
      .start()

    spark.streams.awaitAnyTermination()
  }
}
