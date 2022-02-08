package com.bubble.iot.utils

import org.apache.spark.sql.{DataFrame, SparkSession}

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

}
