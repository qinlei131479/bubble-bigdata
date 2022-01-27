package com.bubble.spark

import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext}

/**
 * 基于Scala语言使用SparkCore编程实现词频统计：WordCount
 * 从HDFS上读取数据，统计WordCount，并将结果保存到HDFS上
 *
 * 注意：当前为测试环境，需要删除resources下Hadoop相关配置，或者在HDFS下创建datas/wordcount.data也可
 */
object SparkWordCount {

  def main(args: Array[String]): Unit = {
    // 设置系统用户名
    System.setProperty("HADOOP_USER_NAME", "root")
    // TODO：创建SparkContext实例对象，需要传递SparkConf对象，设置应用配置信息
    val sparkConf: SparkConf = new SparkConf()
      .setAppName("SparkWordCount")
      .setMaster("local[2]") //设置本地运行模式
    val sc: SparkContext = new SparkContext(sparkConf)
    // TODO：1、读取数据，封装数据到RDD集合
    val inputRDD: RDD[String] = sc.textFile("datas/wordcount.data")
    // TODO：2、分析数据，调用RDD函数
    val resultRDD: RDD[(String, Int)] = inputRDD
      .flatMap(line => line.split("\\s+"))
      .map(word => (word, 1))
      .reduceByKey((temp, item) => temp + item)
    // TODO：3、保存数据，将最终RDD结果保存到外部存储系统
    resultRDD.foreach(tuple => println(tuple))
    resultRDD.saveAsTextFile(s"datas/wc-output-${System.nanoTime()}")
    // TODO：4、排序
    resultRDD
      .map(tuple => tuple.swap)
      .sortByKey(ascending = false)
      .take(3)
      .foreach(tuple => println(tuple))
    // 关闭资源
    sc.stop()
  }


}
