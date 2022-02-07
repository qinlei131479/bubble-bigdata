package com.bubble.streaming.utils

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.spark.SparkConf
import org.apache.spark.streaming.{Seconds, StreamingContext}

/**
 * 工具类提供：构建流式应用上下文StreamingContext实例对象
 *
 * StreamingContext 工具类
 */
object StreamingContextUtil {
  /**
   * 获取StreamingContext实例，传递批处理时间间隔
   *
   * @param clazz         实例化类
   * @param batchInterval 批次时间
   * @return
   */
  def getStreamingContext(clazz: Class[_], batchInterval: Int): StreamingContext = {
    // i. 创建SparkConf对象，设置应用配置信息
    val sparkConf = new SparkConf()
      .setAppName(clazz.getSimpleName.stripSuffix("$"))
      .setMaster("local[3]")
      // 设置Kryo序列化
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .registerKryoClasses(Array(classOf[ConsumerRecord[String, String]]))
    // 设置保存文件数据时，算法版本：2
    // .set("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
    // ii.创建流式上下文对象, 传递SparkConf对象和时间间隔
    new StreamingContext(sparkConf, Seconds(batchInterval))
  }

}
