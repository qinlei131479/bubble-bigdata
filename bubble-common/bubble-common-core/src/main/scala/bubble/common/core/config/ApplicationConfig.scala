package bubble.common.core.config

import com.typesafe.config.{Config, ConfigFactory}

/**
 * 公共配置类
 * ConfigFactory.load() 默认加载classpath下的配置文件：
 * 加载顺序为：application.conf -> application.json --> application.properties
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/7 11:40 上午
 */
object ApplicationConfig {

  //加载属性
  val config: Config = ConfigFactory.load()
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

  // 全局IP
  lazy val GLOBAL_IP: String = config.getString("global.ip")
}
