package com.bubble.spark.streaming

import org.apache.commons.lang3.time.FastDateFormat
import org.apache.spark.SparkConf
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel
import org.apache.spark.streaming.dstream.{DStream, ReceiverInputDStream}
import org.apache.spark.streaming.{Seconds, StreamingContext}

/**
 * 基于IDEA集成开发环境，编程实现从TCP Socket实时读取流式数据，对每批次中数据进行词频统计
 * 服务器节点master01需要启动服务： nc -lk 9999
 */
object SparkStreamingWordCount {

  def main(args: Array[String]): Unit = {
    // TODO: 1. 构建StreamingContext流式上下文实例对象
    val ssc: StreamingContext = {
      val sc: SparkConf = new SparkConf()
        .setAppName(this.getClass.getSimpleName.stripSuffix("$"))
        .setMaster("local[3]")
      new StreamingContext(sc, Seconds(5))
    }
    // TODO: 2. 从数据源端读取数据，此处是TCP Socket读取数据
    val inputDStream: ReceiverInputDStream[String] = ssc.socketTextStream(
      "master01", 9999, storageLevel = StorageLevel.MEMORY_AND_DISK
    )
    // TODO: 3. 对每批次的数据进行词频统计
    val resultDStream: DStream[(String, Int)] = inputDStream.transform { rdd =>
      // 过滤不合格的数据
      val resultRDD: RDD[(String, Int)] = rdd
        .filter(line => null != line && line.nonEmpty)
        // 按照分隔符划分单词
        .flatMap(line => line.trim.split("\\s+"))
        // 转换数据为二元组，表示每个单词出现一次
        .map(word => (word, 1))
        // 按照单词分组，聚合统计
        .reduceByKey(_ + _)
      resultRDD
    }
    resultDStream.foreachRDD { (resultRDD, batchTime) =>
      val formatTime = FastDateFormat
        .getInstance("yyyy-MM-dd HH:mm:ss")
        .format(batchTime.milliseconds)
      println("-----------------")
      println(s"time:$formatTime")
      println("-----------------")
      if (!resultRDD.isEmpty()) {
        resultRDD.coalesce(1)
          .foreachPartition(iter => iter.foreach(println))
      }
    }
    ssc.start()
    // 流式应用启动以后，正常情况一直运行（接收数据、处理数据和输出数据），除非人为终止程序或者程序异常停止
    ssc.awaitTermination()
    // 关闭流式应用(参数一：是否关闭SparkContext，参数二：是否优雅的关闭）
    ssc.stop(stopSparkContext = true, stopGracefully = true)

  }
}
