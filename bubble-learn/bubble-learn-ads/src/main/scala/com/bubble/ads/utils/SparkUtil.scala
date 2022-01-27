package com.bubble.ads.utils

import com.bubble.ads.config.AppConfig
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

/**
 * 构建SparkSession实例对象工具类，加载配置属性
 */
object SparkUtil extends Logging {
  /**
   * 创建Session实例对象
   *
   * @param clazz 入口类
   * @return SparkSession
   */
  def createSparkSession(clazz: Class[_]): SparkSession = {
    //1、创建SparkSession.Builder，设置应用名称
    val builder: SparkSession.Builder = SparkSession
      .builder()
      .appName(clazz.getSimpleName.stripSuffix("$"))
      .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
      .config("spark.sql.debug.maxToStringFields", "20000")
    //2、判断是否本地模式
    if (AppConfig.APP_LOCAL_MODE) {
      builder
        .master(AppConfig.APP_SPARK_MASTER)
        .config("spark.sql.shuffle.partitions", "4")
    }
    //3、判断是否与Hive集成
    if (AppConfig.APP_IS_HIVE) {
      builder
        .enableHiveSupport()
        .config("hive.metastore.uris", AppConfig.APP_HIVE_METASTORE_URIS)
        .config("hive.exec.dynamic.partition.mode", "nonstrict")
      //logWarning("集成Hive。。。。。。")
    }
    //4、获取创建SparkSession实例对象
    builder.getOrCreate()
  }

}
