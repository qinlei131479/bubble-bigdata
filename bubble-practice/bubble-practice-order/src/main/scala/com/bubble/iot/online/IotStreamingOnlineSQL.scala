package com.bubble.iot.online

import bubble.common.core.utils.SparkSessionUtil
import com.bubble.order.utils.KafkaUtil
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery}
import org.apache.spark.sql.types.{DoubleType, LongType}
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * 对物联网设备状态信号数据，实时统计分析，基于SQL编程
 * 1）、信号强度大于30的设备
 * 2）、各种设备类型的数量
 * 3）、各种设备类型的平均信号强度
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/8 11:16 上午
 */
object IotStreamingOnlineSQL {

  def main(args: Array[String]): Unit = {
    // 1. 构建SparkSession会话实例对象，设置属性信息
    val spark: SparkSession = SparkSessionUtil.createSparkSession(this.getClass)
    // 导入隐式转换和函数库
    import org.apache.spark.sql.functions._
    import spark.implicits._
    // 2. 从Kafka读取数据，底层采用New Consumer API
    val iotStreamDF: DataFrame = KafkaUtil.readKafka(spark, "iotTopic")

    // 3. 对获取数据进行解析，封装到DeviceData中
    val etlStreamDF: DataFrame = iotStreamDF
      // 获取value字段的值，转换为String类型
      .selectExpr("CAST(value AS STRING)")
      // 将数据转换Dataset
      .as[String] // 内部字段名为value
      // 过滤数据
      .filter(line => null != line && line.nonEmpty)
      // 解析JSON数据：{"device":"device_65","deviceType":"db","signal":12.0,"time":1589718910796}
      .select(
        get_json_object($"value", "$.device").as("device_id"),
        get_json_object($"value", "$.deviceType").as("device_type"),
        get_json_object($"value", "$.signal").cast(DoubleType).as("signal"),
        get_json_object($"value", "$.time").cast(LongType).as("time")
      )

    // 4. 依据业务，分析处理
    // TODO: signal > 30 所有数据，按照设备类型 分组，统计数量、平均信号强度
    // 4.1 注册DataFrame为临时视图
    etlStreamDF.createOrReplaceTempView("view_tmp_stream_iot")
    // 4.2 编写SQL执行查询
    val resultStreamDF: DataFrame = spark.sql(
      """
        |SELECT
        |  device_type,
        |  COUNT(device_type) AS count_device,
        |  ROUND(AVG(signal), 2) AS avg_signal
        |FROM view_tmp_stream_iot
        |WHERE signal > 30 GROUP BY device_type
        |""".stripMargin)

    // 5. 启动流式应用，结果输出控制台
    val query: StreamingQuery = resultStreamDF.writeStream
      .outputMode(OutputMode.Complete())
      .format("console")
      .option("numRows", "10")
      .option("truncate", "false")
      .start()

    query.awaitTermination()
    query.stop()


  }
}
