package com.bubble.order.utils

import com.bubble.order.config.AppConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.streaming.StreamingContext
import org.apache.spark.streaming.dstream.DStream
import org.apache.spark.streaming.kafka010._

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
   * @param spark     SparkSession
   * @param topicName 主题名称
   * @return
   */
  def readKafka(spark: SparkSession, topicName: String): DataFrame = {
    val StreamDF: DataFrame = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", AppConfig.KAFKA_BOOTSTRAP_SERVERS)
      .option("subscribe", topicName)
      // 设置每批次消费数据最大值
      .option("maxOffsetsPerTrigger", AppConfig.KAFKA_MAX_OFFSETS)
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
    props.put("bootstrap.servers", AppConfig.KAFKA_BOOTSTRAP_SERVERS)
    props.put("acks", "1")
    props.put("retries", "3")
    props.put("key.serializer", classOf[StringSerializer].getName)
    props.put("value.serializer", classOf[StringSerializer].getName)

    // 创建KafkaProducer对象，传入配置信息
    new KafkaProducer[String, String](props)
  }

  /**
   * 从指定的Kafka Topic中消费数据，默认从最新偏移量（largest）开始消费，支持Mysql存储偏移量
   *
   * @param ssc     StreamingContext实例
   * @param topics  topic名称，多个
   * @param groupId 分组ID
   * @param isMysql 是否Mysql存储偏移量
   * @return
   */
  def consumerKafka(ssc: StreamingContext, topics: Array[String], groupId: String, isMysql: Boolean): DStream[ConsumerRecord[String, String]] = {
    // 1.位置策略
    val locationStrategy: LocationStrategy = LocationStrategies.PreferConsistent
    // 2.消费Kafka 数据配置参数
    val kafkaParams = Map[String, Object](
      "bootstrap.servers" -> AppConfig.KAFKA_BOOTSTRAP_SERVERS,
      "key.deserializer" -> classOf[StringDeserializer],
      "value.deserializer" -> classOf[StringDeserializer],
      "group.id" -> groupId,
      "auto.offset.reset" -> "latest",
      "enable.auto.commit" -> (false: java.lang.Boolean)
    )
    // 3.消费数据策略
    var consumerStrategy: ConsumerStrategy[String, String] = null
    if (isMysql) {
      // TODO: 从MySQL数据库表中获取偏移量信息
      val offsetsMap: Map[TopicPartition, Long] = OffsetsUtil.getOffsetsToMap(topics, groupId)
      if (offsetsMap.isEmpty) {
        // TODO: 如果第一次消费topic数据，此时MySQL数据库表中没有偏移量信息, 从最大偏移量消费数据
        consumerStrategy = ConsumerStrategies.Subscribe(topics, kafkaParams)
      } else {
        println("-------not null------------")
        // TODO: 如果不为空，指定消费偏移量
        consumerStrategy = ConsumerStrategies.Subscribe(topics, kafkaParams, offsetsMap)
      }
    } else {
      consumerStrategy = ConsumerStrategies.Subscribe(topics, kafkaParams)
    }
    // 4.采用新消费者API获取数据，类似于Direct方式并返回DStream
    KafkaUtils.createDirectStream(ssc, locationStrategy, consumerStrategy)
  }

  /**
   * 从指定的Kafka Topic中消费数据，默认从最新偏移量（largest）开始消费
   *
   * @param ssc     StreamingContext实例对象
   * @param topics  topic名称，多个
   * @param groupId 分组ID
   * @return
   */
  def consumerKafka(ssc: StreamingContext, topics: Array[String], groupId: String): DStream[ConsumerRecord[String, String]] = {
    consumerKafka(ssc, topics, groupId, isMysql = false)
  }
}
