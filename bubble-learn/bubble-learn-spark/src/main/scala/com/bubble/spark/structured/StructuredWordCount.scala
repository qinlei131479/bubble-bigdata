package com.bubble.spark.structured

import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery}
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * 使用Structured Streaming从TCP Socket实时读取数据，进行词频统计，将结果打印到控制台
 * nc -lk 9999
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/6 10:18 下午
 */
object StructuredWordCount {

  def main(args: Array[String]): Unit = {
    // 设置Spark应用程序运行时用户：root，默认情况是当前用户
    System.setProperty("user.name", "root")
    System.setProperty("HADOOP_USER_NAME", "root")
    // TODO: 构建SparkSession实例对象
    val spark: SparkSession = SparkSession.builder()
      .appName(this.getClass.getSimpleName.stripSuffix("$"))
      .master("local[2]")
      // 设置Shuffle分区数目
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    // 导入隐式转换和函数库
    import spark.implicits._

    // TODO: 1. 从TCP Socket 读取数据
    val inputStreamDF: DataFrame = spark.readStream
      .format("socket")
      .option("host", "master01")
      .option("port", 9999)
      .load()
    // TODO: 2. 业务分析：词频统计WordCount
    val resultStreamDF: DataFrame = inputStreamDF
      // 将DataFrame转换为Dataset进行操作
      .as[String]
      // 过滤数据
      .filter(line => null != line && line.nonEmpty)
      // 分割单词
      .flatMap(line => line.trim.split("\\s+"))
      // 按照单词分组，聚合
      .groupBy($"value").count()

    // TODO: 3. 设置Streaming应用输出及启动
    val query: StreamingQuery = resultStreamDF.writeStream
      // TODO: 设置输出模式：Complete表示将ResultTable中所有结果数据输出
      // .outputMode(OutputMode.Complete())
      // TODO: 设置输出模式：Update表示将ResultTable中有更新结果数据输出
      .outputMode(OutputMode.Update())
      .format("console")
      .option("numRows", "10")
      .option("truncate", "false")
      // 流式应用，需要启动start
      .start()

    // 流式查询等待流式应用终止
    query.awaitTermination()
    // 等待所有任务运行完成才停止运行
    query.stop()

  }
}
