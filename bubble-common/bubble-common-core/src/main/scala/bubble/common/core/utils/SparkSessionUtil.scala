package bubble.common.core.utils

import bubble.common.core.config.ApplicationConfig
import org.apache.spark.sql.SparkSession

/**
 * SparkSession工具类
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/7 11:38 上午
 */
object SparkSessionUtil {

  def main(args: Array[String]): Unit = {
    println(ApplicationConfig.GLOBAL_IP)
    println(ApplicationConfig.APP_SPARK_MASTER)
    println(ApplicationConfig.DATAS_PATH)
    println(ApplicationConfig.MYSQL_JDBC_URL)
  }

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
      .config("spark.sql.debug.maxToStringFields", "20000")
    //2、判断是否本地模式
    if (ApplicationConfig.APP_LOCAL_MODE) {
      builder
        .master(ApplicationConfig.APP_SPARK_MASTER)
        .config("spark.sql.shuffle.partitions", "4")
    }
    //3、判断是否与Hive集成
    if (ApplicationConfig.APP_IS_HIVE) {
      builder
        .enableHiveSupport()
        .config("hive.metastore.uris", ApplicationConfig.APP_HIVE_METASTORE_URIS)
        .config("hive.exec.dynamic.partition.mode", "nonstrict")
      //logWarning("集成Hive。。。。。。")
    }
    //4、获取创建SparkSession实例对象
    builder.getOrCreate()
  }
}
