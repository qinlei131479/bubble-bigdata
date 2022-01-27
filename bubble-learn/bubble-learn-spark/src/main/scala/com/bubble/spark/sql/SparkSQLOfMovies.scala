package com.bubble.spark.sql

import org.apache.spark.rdd.RDD
import org.apache.spark.sql._
import org.apache.spark.storage.StorageLevel

import java.util.Properties

/**
 *
 */
object SparkSQLOfMovies {

  def main(args: Array[String]): Unit = {
    //采用构造者设计模式
    val spark: SparkSession = SparkSession
      .builder()
      .appName(this.getClass.getSimpleName.stripSuffix("$"))
      .master("local[4]")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()
    // 导入隐式转换
    import spark.implicits._
    // TODO:1、读取电影评分数据，从本地文件系统读取
    val usersRDD: RDD[String] = spark.sparkContext
      .textFile("datas/movies/ml/u.user", minPartitions = 2)
    println(s"Count : = ${usersRDD.count()}")
    println(usersRDD.first())
    // TODO:2、转换数据指定Schema信息，封装到DataFrame
    val userDF: DataFrame = usersRDD
      .map { line =>
        val Array(id, age, sex, name, userId) = line.split("\\|")
        (id.toInt, age.toInt, sex, name, userId)
      }
      .toDF("id", "age", "sex", "name", "userId")
    //    userDF.printSchema()
    //    userDF.show(10, truncate = false)
    // 多次使用可缓存
    userDF.persist(StorageLevel.MEMORY_AND_DISK).count()
    // TODO:3、基于SQL方式分析
    userDF.createOrReplaceTempView("tmp_view_user")
    val top10UserDF: DataFrame = spark.sql(
      """
        |SELECT
        | sex,age,COUNT(*) sexNum
        |FROM
        | tmp_view_user
        | GROUP BY sex,age
        | ORDER BY age ASC
        |LIMIT 20
        |""".stripMargin
    )
    top10UserDF.printSchema()
    top10UserDF.show(20, truncate = false)
    // TODO:4、基于DSL方式分析
    import org.apache.spark.sql.functions._
    val resultDF: Dataset[Row] = userDF
      .groupBy($"sex", $"age")
      .agg(
        count($"userId").as("sexNum")
      )
      .orderBy($"age".asc)
      .limit(20)
    resultDF.printSchema()
    resultDF.show(20, truncate = false)
    // TODO:5、保存结果数据至MySQL和CSV文件
    resultDF.cache()
    // TODO:5.1、保存至MySQL
    resultDF
      .write.mode(SaveMode.Overwrite)
      .option("driver", "com.mysql.cj.jdbc.Driver")
      .option("user", "root")
      .option("password", "iflash")
      .jdbc("jdbc:mysql://localhost:3306/hadoop", "tb_usertotal", new Properties())
    // TODO:5.2、保存至CSV文件
    resultDF.write.mode(SaveMode.Overwrite)
      .option("header", "true")
      .csv("datas/movies/tb_usertotal")
    resultDF.persist()

    // 释放缓存
    userDF.persist()
    Thread.sleep(1000000000)
    spark.close()
  }
}
