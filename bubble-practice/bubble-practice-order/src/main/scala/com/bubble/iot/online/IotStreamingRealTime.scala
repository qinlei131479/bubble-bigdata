package com.bubble.iot.online

import bubble.common.core.utils.SparkSessionUtil
import com.alibaba.fastjson.JSON
import com.bubble.iot.entity.DeviceData
import com.bubble.order.utils.KafkaUtil
import org.apache.spark.sql.expressions.scalalang.typed.{avg, count}
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery}
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}

/**
 * 对物联网设备状态信号数据，实时统计分析:
 * 1）、信号强度大于30的设备
 * 2）、各种设备类型的数量
 * 3）、各种设备类型的平均信号强度
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/8 11:35 上午
 */
object IotStreamingRealTime {

  def main(args: Array[String]): Unit = {
    // 1. 构建SparkSession会话实例对象，设置属性信息
    val spark: SparkSession = SparkSessionUtil.createSparkSession(this.getClass)
    // 导入隐式转换和函数库
    import spark.implicits._
    // 2. 从Kafka读取数据，底层采用New Consumer API
    val iotStreamDF: DataFrame = KafkaUtil.readKafka(spark, "iotTopic")

    // 3. 对获取数据进行解析，封装到DeviceData中
    val etlStreamDS: Dataset[DeviceData] = iotStreamDF
      // 获取value字段的值，转换为String类型
      .selectExpr("CAST(value AS STRING)")
      // 将数据转换Dataset
      .as[String] // 内部字段名为value
      // 过滤数据
      .filter(line => null != line && line.nonEmpty)
      // 解析JSON数据：{"device":"device_65","deviceType":"db","signal":12.0,"time":1589718910796}
      .mapPartitions { iter =>
        iter.map(line => JSON.parseObject(line.trim, classOf[DeviceData]))
      }
    // 4. 依据业务，分析处理
    // TODO: signal > 30 所有数据，按照设备类型 分组，统计数量、平均信号强度
    val resultStreamDF: DataFrame = etlStreamDS
      // 过滤信号强度大于10
      .filter(device => device.signal > 10)
      // 按照设备类型 分组
      // TODO: def groupByKey[K: Encoder](func: T => K): KeyValueGroupedDataset[K, T]
      .groupByKey(device => device.deviceType)
      // 统计数量、平均信号强度
      .agg(
        count(device => device.deviceType),
        avg(device => device.signal)
      )
      // 指定列名称
      .toDF("device_type", "count_device", "avg_signal")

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
