package com.bubble.order.store

import com.bubble.order.config.AppConfig
import com.bubble.order.dao.HBaseDao
import com.bubble.order.utils.{KafkaUtil, OffsetsUtil, StreamingUtil}
import org.apache.spark.internal.Logging
import org.apache.spark.streaming.dstream.DStream
import org.apache.spark.streaming.kafka010.{HasOffsetRanges, OffsetRange}
import org.apache.spark.streaming.{Seconds, StreamingContext}
import org.apache.spark.{SparkConf, TaskContext}

/**
 * * SparkStreaming 实时消费Kafka Topic中数据，存入到HBase表中
 * TODO：相关说明
 * -a. Kafka 中一个Topic中的数据，存储在一个HBase表中
 * -b. 所有topic中的每条数据，都是JSON格式的数据
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/17 6:43 下午
 */
object RealTimeOrder2HBase extends Logging {
  /**
   * 从数据源读取流式数据，经过状态操作分析数据，最终将数据输出
   *
   * @param ssc StreamingContext实例
   */
  def streamingProcess(ssc: StreamingContext): Unit = {
    val groupId: String = AppConfig.STREAMING_ETL_GROUP_ID // 消费者GroupID
    val topics: Array[String] = AppConfig.KAFKA_ETL_TOPIC.split(",")
    val isMysql: Boolean = false
    // 1. 从Kafka Topic实时消费数据
    val kafkaDStream: DStream[String] = KafkaUtil
      .consumerKafka(ssc, topics, groupId, isMysql)
      .map(record => record.value())
    // 2. 将获取的数据，插入到HBase表中
    // kafkaDStream 直接从Kafka Topic中获取的数据，KafkaRDD就是直接获取的Topic的数据，未进行任何处理
    // TODO: 其一、创建空Array数组，指定类型
    var offsetRanges: Array[OffsetRange] = Array.empty[OffsetRange]
    kafkaDStream.foreachRDD(rdd =>
      if (!rdd.isEmpty()) {
        offsetRanges = rdd.asInstanceOf[HasOffsetRanges].offsetRanges
        //        rdd.coalesce(1).foreachPartition {
        //          _.foreach(println)
        //        }
        // TODO: 基于RDD的每个分区进行操作，将数据批量存储到HBase表中，使用Put方式
        rdd.foreachPartition { iter =>
          // 插入数据到HBase
          val isInsertSuccess = HBaseDao.insert(
            AppConfig.HBASE_ORDER_TABLE,
            AppConfig.HBASE_ORDER_TABLE_FAMILY,
            AppConfig.HBASE_ORDER_TABLE_COLUMNS,
            iter
          )
        }
        // 获取当前分区ID（RDD中每个分区的数据被一个Task处理，每个Task处理数据的时候有一个上下文对象TaskContext）
        val partitionId: Int = TaskContext.getPartitionId()
        // 依据分区ID, 获取到分数据中对应Kafka Topic中分区数据的偏移量
        val offsetRange = offsetRanges(partitionId)
        logWarning(s"${offsetRange.topic} - ${offsetRange.partition}: from [${offsetRange.fromOffset}], to [${offsetRange.untilOffset}]")
      }
    )
    if (isMysql) {
      // TODO: 其三、保存每批次数据偏移量到MySQL数据库表中
      OffsetsUtil.saveOffsetsToTable(offsetRanges, groupId)
    }
  }

  def main(args: Array[String]): Unit = {
    // 1. 构建流式上下文StreamingContext实例对象
    val ssc: StreamingContext = StreamingContext.getActiveOrCreate(
      () => {
        // a. 创建SparkConf对象
        val sparkConf = new SparkConf()
          .setAppName(this.getClass.getSimpleName.stripSuffix("$"))
          .setMaster("local[3]")
        // b. 创建StreamingContext对象
        new StreamingContext(sparkConf, Seconds(5))
      }
    )
    ssc.checkpoint(s"datas/spark/orders/offsets-${
      System.nanoTime()
    }")
    // 2. 从Kafka实时消费数据，经过处理以后，存储HBase表
    streamingProcess(ssc)

    // 3. 启动流式应用, 实时消费数据并进行处理
    ssc.start()

    // TODO: 通过扫描监控文件，优雅的关闭停止StreamingContext流式应用
    // 设置参数spark.streaming.stopGracefullyOnShutdown为true，优雅的关闭
    StreamingUtil.stopStreaming(ssc, AppConfig.STOP_HBASE_FILE)

    // 实时应用一旦运行起来，正常情况下不会自动的停止，除非遇到特殊情况，程序出现异常，需要等待
    //ssc.awaitTermination()

  }
}
