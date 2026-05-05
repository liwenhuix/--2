package cn.itcast

import kafka.serializer.StringDecoder
import org.apache.spark.streaming.kafka.KafkaUtils
import org.apache.spark.streaming.{Seconds, StreamingContext}
import org.apache.spark.{SparkConf, SparkContext}

object SparkStreaming_Kafka_createDstream {
  def main(args: Array[String]): Unit = {
    val sparkConf: SparkConf = new SparkConf()
      .setAppName("createDirectStreamTest").setMaster("local[2]")
    val sc = new SparkContext(sparkConf)
    //设计日志级别
    sc.setLogLevel("WARN")
    val ssc = new StreamingContext(sc, Seconds(5))
    ssc.checkpoint("C:\\idea\\chapter02\\Kafka_direct")
    val kafkaParams = Map("metadata.broker.list" -> "hadoop01:9092,hadoop02:9092,hadoop03:9092", "group.id" -> "spark_direct0")
    val topics=Set("kafka_direct0")
    val dstream = KafkaUtils.createDirectStream[String,String,StringDecoder,StringDecoder](ssc, kafkaParams, topics)
    val topicData = dstream.map(_._2)
    val wordAndOne = topicData.flatMap(_.split(" ")).map((_, 1))
    val result = wordAndOne.reduceByKey(_ + _)
    result.print()
    ssc.start()
    ssc.awaitTermination()
  }
}
