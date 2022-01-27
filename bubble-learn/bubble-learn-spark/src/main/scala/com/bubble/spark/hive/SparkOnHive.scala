package com.bubble.spark.hive

import org.apache.spark.sql.SparkSession

/**
 * SparkSQL集成Hive，读取数据，进行数据分析
 * 执行main之前，必须先启动 nohup hive --service metastore > metastore.log 2>&1 &
 */
object SparkOnHive {

  def main(args: Array[String]): Unit = {
    System.setProperty("HADOOP_USER_NAME", "root")
    //采用构造者设计模式
    val spark: SparkSession = SparkSession
      .builder()
      .appName(this.getClass.getSimpleName.stripSuffix("$"))
      .master("local[4]")
      //指定hive元数据在hdfs上的位置
      .config("spark.sql.warehouse.dir", "hdfs://master01:8020/user/hive/warehouse")
      // 导入hive集成
      .config("hive.metastore.uris", "thrift://master01:9083")
      .enableHiveSupport()
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()
    // 导入隐式转换
    spark.read.table("test_hive.employee")
      .show(10, truncate = false)

    spark.sql("select * from test_hive.employee")
      .show(10, truncate = false)

    spark.close()
  }
}
