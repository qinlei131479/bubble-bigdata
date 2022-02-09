package com.bubble.iot.utils

import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.spark.sql.{DataFrame, SparkSession}

import java.util.Properties

/**
 * kafka工具类
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/8 3:42 下午
 */
object KafkaUtil {

  /**
   * 消费kafka Message
   *
   * @param spark
   * @param topicName
   * @return
   */
  def readKafka(spark: SparkSession, topicName: String): DataFrame = {
    val StreamDF: DataFrame = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "master01:9092")
      .option("subscribe", topicName)
      // 设置每批次消费数据最大值
      .option("maxOffsetsPerTrigger", "100000")
      .load()
    StreamDF
  }

  /**
   * 构建kafka生产者
   *
   * @return KafkaProducer
   */
  def buildKafkaProducer(): KafkaProducer[String, String] = {
    val props = new Properties()
    props.put("bootstrap.servers", "master01:9092")
    props.put("acks", "1")
    props.put("retries", "3")
    props.put("key.serializer", classOf[StringSerializer].getName)
    props.put("value.serializer", classOf[StringSerializer].getName)

    // 2. 创建KafkaProducer对象，传入配置信息
    new KafkaProducer[String, String](props)
  }
}
