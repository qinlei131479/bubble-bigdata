package com.bubble.order.store

import bubble.common.core.utils.SparkSessionUtil
import com.bubble.order.config.AppConfig
import com.bubble.order.utils.{KafkaUtil, StreamingUtil}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery}
import org.apache.spark.sql.types.{StringType, StructType}
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * 第三步：持久化到Elasticsearch
 * Structured Streaming 实时消费Kafka Topic中数据，存入到索引中
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/9 10:52 下午
 */
object RealTimeOrder2Es {

  def main(args: Array[String]): Unit = {
    // 1. 创建SparkSession实例对象
    val spark: SparkSession = SparkSessionUtil.createSparkSession(this.getClass)
    import spark.implicits._
    // 2. 从Kafka Topic消费数据
    val kafkaStreamDF: DataFrame = KafkaUtil.readKafka(spark, AppConfig.KAFKA_ETL_TOPIC)

    // 定义Schema类型（数据格式）
    val orderSchema: StructType = new StructType()
      .add("orderId", StringType, nullable = true)
      .add("userId", StringType, nullable = true)
      .add("orderTime", StringType, nullable = true)
      .add("ip", StringType, nullable = true)
      .add("orderMoney", StringType, nullable = true)
      .add("orderStatus", StringType, nullable = true)
      .add("province", StringType, nullable = true)
      .add("city", StringType, nullable = true)

    // 3. 获取订单记录数据
    val orderStreamDF: DataFrame = kafkaStreamDF
      // 获取消息Message
      .selectExpr("CAST(value AS STRING)")
      .as[String] // 将DataFrame转换为Dataset
      .filter(msg => null != msg && msg.nonEmpty)
      // 提取字段，使用from_json函数
      .select(
        from_json($"value", orderSchema).as("order")
      )
      .select($"order.*")

    // 4. 将数据保存至Elasticsearch 索引中
    val query: StreamingQuery = orderStreamDF.writeStream
      // 设置追加模式Append
      .outputMode(OutputMode.Append())
      // 设置检查点目录
      .option("checkpointLocation", AppConfig.STREAMING_ES_CKPT)
      .format("es")
      .option("es.nodes", "121.89.200.198")
      .option("es.port", "9200")
      .option("es.net.http.auth.user", "elsearch")
      .option("es.net.http.auth.pass", "123456")
      .option("es.nodes.wan.only", "true")
      .option("es.http.timeout", "100ms")
      .option("es.index.auto.create", AppConfig.ES_INDEX_AUTO_CREATE)
      .option("es.write.operation", AppConfig.ES_WRITE_OPERATION)
      .option("es.mapping.id", AppConfig.ES_MAPPING_ID)
      .start(AppConfig.ES_INDEX_NAME)

    // 5. 通过扫描HDFS文件，优雅的关闭停止StreamingQuery
    StreamingUtil.stopStructuredStreaming(query, AppConfig.STOP_ES_FILE)

  }
}
