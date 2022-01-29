package com.bubble.streaming.window

import com.bubble.streaming.utils.{KafkaUtil, StreamingContextUtil}
import org.apache.commons.lang3.time.FastDateFormat
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.apache.spark.streaming.dstream.DStream
import org.apache.spark.streaming.{Seconds, StreamingContext}

import java.util.Date

/**
 * 实时消费Kafka Topic数据，每隔一段时间统计最近搜索日志中搜索词次数
 * 对每个窗口中数据RDD转换为DataFrame使用DSL或SQL编程统计
 *
 * @author ：Qinlei
 * @date ：Created in 2022/1/29 11:16 下午
 */
object BaiduSearchLogStreamingWindowSQL {

  def main(args: Array[String]): Unit = {
    // Streaming应用BatchInterval
    val BATCH_INTERVAL: Int = 2
    // Streaming应用窗口大小
    val WINDOW_INTERVAL: Int = BATCH_INTERVAL * 2
    val SLIDER_INTERVAL: Int = BATCH_INTERVAL * 1

    // 1. 获取StreamingContext实例对象
    val ssc: StreamingContext = StreamingContextUtil.getStreamingContext(this.getClass, BATCH_INTERVAL)

    // 2. 从Kafka消费数据，使用Kafka New Consumer API
    val kafkaDStream: DStream[String] = KafkaUtil
      .consumerKafka(ssc, "baidu-search-log")
      .map(record => record.value())
    // TODO: 先提取Message值，再进行窗口Window
    val etlDStream: DStream[Row] = kafkaDStream.transform { rdd =>
      val rowsRDD: RDD[Row] = rdd
        .map(recored => recored)
        .filter(msg => null != msg && msg.trim.split(",").length == 4)
        .mapPartitions { iter =>
          iter.map { msg =>
            // 获取Topic中每条数据Value值，进行分割
            val Array(sessionId, ip, datetime, keyword) = msg.trim.split(",")
            // 返回
            Row(sessionId, ip, datetime.toLong, keyword)
          }
        }
      // b. 返回Row对象
      rowsRDD
    }
    // 3. 窗口统计：每4秒统计最近6秒数据
    val windowDStream: DStream[Row] = etlDStream.window(
      Seconds(WINDOW_INTERVAL), Seconds(SLIDER_INTERVAL)
    )
    // 4. 对窗口数据RDD转换为DataFrame，搜索词统计，结果打印控制台
    windowDStream.foreachRDD { (rdd, time) =>
      val batchTime = FastDateFormat.getInstance("yyyy/MM/dd HH:mm:ss")
        .format(new Date(time.milliseconds))
      println("-------------------------------------------")
      println(s"Time: $batchTime")
      println("-------------------------------------------")
      // TODO: 先判断RDD是否有数据，有数据在输出
      if (!rdd.isEmpty()) {
        // TODO: 对窗口中的数据RDD转换为DataFrame，使用DSL统计各个省份订单数目
        // 将RDD缓存到内存
        rdd.persist(StorageLevel.MEMORY_AND_DISK)

        /**
         * RDD转换为DataFrame，就是给RDD加上SChema信息, 采用定义Schema
         * RDD[Row]  schema
         */
        // a. 构建Schema信息
        val schema: StructType = StructType(
          StructField("sessionId", StringType, nullable = true) ::
            StructField("ip", StringType, nullable = true) ::
            StructField("date_time", LongType, nullable = true) ::
            StructField("keyword", StringType, nullable = true) :: Nil
        )
        // b. 构建SparkSession实例对象
        val spark: SparkSession = SparkSession.builder()
          .config(rdd.sparkContext.getConf)
          .config("spark.sql.shuffle.partitions", "3")
          .getOrCreate()
        import spark.implicits._
        // c. 构建DataFrame
        val logsDF: DataFrame = spark.createDataFrame(rdd, schema)
        // d. 编写DSL分析
        val resultDF = logsDF.groupBy($"keyword").count()
        resultDF.show(10, truncate = false)

        // 当数据不再使用，释放资源
        rdd.unpersist()
      }
    }

    // 5.启动流式应用，一直运行，直到程序手动关闭或异常终止
    ssc.start()
    ssc.awaitTermination()
    ssc.stop(stopSparkContext = true, stopGracefully = true)

  }
}
