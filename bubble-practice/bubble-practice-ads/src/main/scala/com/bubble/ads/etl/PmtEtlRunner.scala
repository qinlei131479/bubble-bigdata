package com.bubble.ads.etl

import bubble.common.core.config.ApplicationConfig
import bubble.common.core.entity.Region
import bubble.common.core.utils.{IpUtil, SparkSessionUtil}
import org.apache.spark.SparkFiles
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}
import org.lionsoul.ip2region.{DbConfig, DbSearcher}

/**
 * 广告数据进行ETL处理，具体步骤如下:
 * 第一步、加载json数据
 * 第二步、解析IP地址为省份和城市
 * 第三步、数据保存至Hive表
 */
object PmtEtlRunner {
  /**
   * 解析IP地址为省份和城市
   *
   * @param dataFrame df
   * @return
   */
  def processData(dataFrame: DataFrame): DataFrame = {
    val spark: SparkSession = dataFrame.sparkSession
    // TODO：将数据字典文件进行分布式缓存
    spark.sparkContext.addFile(ApplicationConfig.IP_DATA_REGION_PATH)
    val rowsRDD: RDD[Row] = dataFrame.rdd.mapPartitions { iter =>
      val searcher: DbSearcher = new DbSearcher(new DbConfig(), SparkFiles.get("ip2region.db"))
      iter.map { row =>
        val ipValue = row.getAs[String]("ip")
        val region: Region = IpUtil.convertIp2Region(ipValue, searcher)
        // 参数追加，：在前表示往后加，在后表示在加载最前面
        val newSeq: Seq[Any] = row.toSeq :+ region.province :+ region.city
        Row.fromSeq(newSeq)
      }
    }
    // 获取新的Schema
    val newSchema = dataFrame.schema
      .add("province", StringType, nullable = true)
      .add("city", StringType, nullable = true)
    // 创建新的DataFrame
    val df: DataFrame = spark.createDataFrame(rowsRDD, newSchema)
    // 添加一个日期字段，作为分区列
    df.withColumn("date_str", date_sub(current_date(), 1).cast(StringType))
  }

  /**
   * 保存数据至Parquet
   *
   * @param dataFrame df
   */
  def saveAsParquet(dataFrame: DataFrame): Unit = {
    dataFrame
      .write.mode(SaveMode.Overwrite)
      .partitionBy("date_str")
      .parquet("/datas/dataset/ads-etl")
  }

  /**
   * 保存数据至Hive
   *
   * @param dataFrame df
   */
  def saveAsHive(dataFrame: DataFrame): Unit = {
    dataFrame
      .coalesce(1) //降低df分区数目
      .write.mode(SaveMode.Append)
      .format("hive") //必须指定，否则报错
      .partitionBy("date_str")
      .saveAsTable("spark_ads.pmt_ads_info")
  }

  def main(args: Array[String]): Unit = {
    // 设置Spark应用程序运行时用户：root，默认情况是当前用户
    System.setProperty("user.name", "root")
    System.setProperty("HADOOP_USER_NAME", "root")
    // TODO：1、创建SparkSession对象，导入隐式转换
    val spark: SparkSession = SparkSessionUtil.createSparkSession(this.getClass)
    // TODO：2、从文件（json）系统加载业务数据
    val adsDF: DataFrame = spark.read.json(ApplicationConfig.DATAS_PATH)
    //    adsDF.show(20,truncate = false)
    // TODO：3、解析IP转换为省份和城市
    val etlDF: DataFrame = processData(adsDF)
    //    etlDF.select($"date_str", $"ip", $"province", $"city").show(20, truncate = false)
    // TODO：4、保存etl数据至Hive分区表
    saveAsParquet(etlDF)
    saveAsHive(etlDF)

    // 应用停止
    spark.stop()
  }
}
