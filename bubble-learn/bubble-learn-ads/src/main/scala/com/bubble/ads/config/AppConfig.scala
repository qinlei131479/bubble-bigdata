package com.bubble.ads.config

import com.typesafe.config.{Config, ConfigFactory}

/**
 * 加载config.properties配置文件
 *
 * lazy只有第一次使用是才初始化
 */
object AppConfig {
  //加载属性
  private val config: Config = ConfigFactory.load("config.properties")
  //运行模式，开发测试为本地模式
  lazy val APP_LOCAL_MODE: Boolean = config.getBoolean("app.is.local")
  lazy val APP_SPARK_MASTER: String = config.getString("app.spark.master")
  // 是否集成hive MetaStore模式
  lazy val APP_IS_HIVE: Boolean = config.getBoolean("app.is.hive")
  lazy val APP_HIVE_METASTORE_URIS: String = config.getString("app.hive.metastore.uris")
  //mysql数据库配置
  lazy val MYSQL_JDBC_DRIVER: String = config.getString("mysql.jdbc.driver")
  lazy val MYSQL_JDBC_URL: String = config.getString("mysql.jdbc.url")
  lazy val MYSQL_JDBC_USERNAME: String = config.getString("mysql.jdbc.username")
  lazy val MYSQL_JDBC_PASSWORD: String = config.getString("mysql.jdbc.password")
  //广告业务数据存储路径
  lazy val DATAS_PATH: String = config.getString("datas.path")
  //字典数据路径
  lazy val IP_DATA_REGION_PATH: String = config.getString("ip_data.region.path")


}
