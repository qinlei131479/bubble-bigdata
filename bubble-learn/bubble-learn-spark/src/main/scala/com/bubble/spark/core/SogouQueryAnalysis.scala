package com.bubble.spark.core

import com.bubble.spark.entity.SogouRecord
import com.hankcs.hanlp.HanLP
import com.hankcs.hanlp.seg.common.Term
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel
import org.apache.spark.{SparkConf, SparkContext}

import java.util

/**
 * 搜狗查询数据分析
 */
object SogouQueryAnalysis {

  def main(args: Array[String]): Unit = {
    // 构建Spark Application应用层入口实例对象
    val sc: SparkContext = {
      val sparkConf: SparkConf = new SparkConf()
        .setMaster("local[2]")
        .setAppName(this.getClass.getSimpleName.stripSuffix("$"))
      SparkContext.getOrCreate(sparkConf)
    }
    // TODO: 1、读取搜狗搜索数据分析
    val sogouRDD: RDD[String] = sc.textFile("datas/spark/sogou/Sogou.sample", minPartitions = 2)
    //    println(s"Count = ${sogouRDD.count()}")
    //    println(sogouRDD.first())
    // TODO: 2、数据ETL操作
    var etlRDD: RDD[SogouRecord] = sogouRDD
      .filter(line => null != line && line.trim.split("\\s+").length == 6)
      .mapPartitions { iter => {
        iter.map(line => {
          var array = line.trim.split("\\s+")
          // 构建
          SogouRecord(
            array(0), array(1),
            array(2).replaceAll("\\[|\\]", ""),
            array(3).toInt, array(4).toInt, array(5)
          )
        })
      }
      }
    println(etlRDD.first())
    // 由于数据被使用多次，需要缓存
    etlRDD.persist(StorageLevel.MEMORY_AND_DISK)
    // TODO: 搜索关键词统计
    import scala.collection.JavaConverters._
    val resultRDD: RDD[(String, Int)] = etlRDD
      .filter(record => null != record.queryWords && record.queryWords.trim.length > 0)
      .flatMap { record => {
        val terms: util.List[Term] = HanLP.segment(record.queryWords)
        terms.asScala.map(term => (term.word, 1))
      }
      }
      .reduceByKey((temp, item) => temp + item)

    resultRDD.sortBy(tuple => tuple._2, ascending = false)
      .take(20).foreach(println)

    // TODO: 用户搜索点击统计
    val userTotalRDD: RDD[((String, String), Int)] = etlRDD.mapPartitions(iter =>
      iter.map { record =>
        ((record.userId, record.queryWords), 1)
      })
      .reduceByKey((temp, item) => temp + item)
    val resRDD: RDD[Int] = userTotalRDD.map(tuple => tuple._2)
    println(s"max count = ${resRDD.max()}")
    println(s"min count = ${resRDD.min()}")
    println(s"mean count = ${resRDD.mean()}")

    // TODO: 搜索时间段统计
    etlRDD.map {
      record =>
        val hour = record.queryTime.substring(0, 2)
        (hour, 1)
    }.reduceByKey((temp, item) => temp + item)
      .top(24)(Ordering.by(tuple => tuple._2))
      .foreach(println)

    // 清除缓存
    etlRDD.unpersist()
    // 关闭
    sc.stop()
  }
}
