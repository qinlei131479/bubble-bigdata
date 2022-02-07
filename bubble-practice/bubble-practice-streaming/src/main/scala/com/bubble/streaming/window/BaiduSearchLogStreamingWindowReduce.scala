package com.bubble.streaming.window

import com.bubble.streaming.utils.{KafkaUtil, StreamingContextUtil}
import org.apache.spark.streaming.dstream.DStream
import org.apache.spark.streaming.{Seconds, StreamingContext}

/**
 * 实时消费Kafka Topic数据，每隔一段时间统计最近搜索日志中搜索词次数
 * 批处理时间间隔：BatchInterval = 2s
 * 窗口大小间隔：WindowInterval = 4s
 * 滑动大小间隔：SliderInterval = 2s
 *
 * @author ：Qinlei
 * @date ：Created in 2022/1/29 10:55 下午
 */
object BaiduSearchLogStreamingWindowReduce {

  def main(args: Array[String]): Unit = {
    // Streaming应用BatchInterval
    val BATCH_INTERVAL: Int = 2
    // Streaming应用窗口大小
    val WINDOW_INTERVAL: Int = BATCH_INTERVAL * 2
    val SLIDER_INTERVAL: Int = BATCH_INTERVAL * 1

    // 1. 获取StreamingContext实例对象
    val ssc: StreamingContext = StreamingContextUtil.getStreamingContext(this.getClass, BATCH_INTERVAL)
    // 设置检查点目录，保存中间状态数据
    ssc.checkpoint(s"datas/spark/streaming/window-${System.nanoTime()}")

    // 2. 从Kafka消费数据，使用Kafka New Consumer API
    val kafkaDStream: DStream[String] = KafkaUtil
      .consumerKafka(ssc, "baidu-search-log")
      .map(record => record.value())
    // 3. 添加窗口，设置对应参数
    val windowDStream: DStream[String] = kafkaDStream.window(
      Seconds(WINDOW_INTERVAL), Seconds(SLIDER_INTERVAL)
    )
    // 4. 对每批次的数据进行搜索词进行次数统计
    val etlDStream: DStream[(String, Int)] = windowDStream.transform { rdd =>
      val resultRDD = rdd
        // 过滤不合格的数据
        .filter(message => null != message && message.trim.split(",").length == 4)
        // 提取搜索词，转换数据为二元组，表示每个搜索词出现一次
        .map { message =>
          val keyword: String = message.trim.split(",").last
          keyword -> 1
        }
        // 按照单词分组，聚合统计
        .reduceByKey((tmp, item) => tmp + item)
      // 返回
      resultRDD
    }
    // 4. 对获取流式数据进行ETL后，使用窗口聚合函数统计计算
    val resultDStream: DStream[(String, Int)] = etlDStream.reduceByKeyAndWindow(
      (tmp: Int, value: Int) => tmp + value, //
      Seconds(WINDOW_INTERVAL), //
      Seconds(SLIDER_INTERVAL) //
    )
    val rstDStream: DStream[(String, Int)] = etlDStream.reduceByKeyAndWindow(
      (tmp: Int, value: Int) => tmp + value, //
      (tmp: Int, value: Int) => tmp - value, //
      Seconds(WINDOW_INTERVAL), //
      slideDuration = Seconds(SLIDER_INTERVAL), //
      numPartitions = ssc.sparkContext.defaultParallelism, //
      (keyValue: (String, Int)) => keyValue._2 > 0
    )

    // 5. 将结果数据输出 -> 将每批次的数据处理以后输出
    //countDStream.print()
    rstDStream.print()
    // 6.启动流式应用，一直运行，直到程序手动关闭或异常终止
    ssc.start()
    ssc.awaitTermination()
    ssc.stop(stopSparkContext = true, stopGracefully = true)

  }
}
