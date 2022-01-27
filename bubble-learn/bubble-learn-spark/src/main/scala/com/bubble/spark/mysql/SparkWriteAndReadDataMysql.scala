package com.bubble.spark.mysql

import org.apache.hadoop.hbase.client.Result
import org.apache.hadoop.hbase.io.ImmutableBytesWritable
import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext}

import java.sql.{Connection, DriverManager, PreparedStatement}

/**
 * 将RDD数据集保存至Mysql
 */
object SparkWriteAndReadDataMysql {

  def main(args: Array[String]): Unit = {
    // 构建Spark Application应用层入口实例对象
    val sc: SparkContext = {
      val sparkConf: SparkConf = new SparkConf()
        .setMaster("local[2]")
        // 设置kryo序列化方式
        .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        // 注册序列化数据类型
        .registerKryoClasses(Array(classOf[ImmutableBytesWritable], classOf[Result]))
        .setAppName(this.getClass.getSimpleName.stripSuffix("$"))
      SparkContext.getOrCreate(sparkConf)
    }
    write(sc)
    // read(sc)
    // 关闭
    sc.stop()
  }

  /**
   * 写入数据至HBase
   *
   * @param sc 应用配置
   */
  def write(sc: SparkContext): Unit = {
    // TODO: 1、读取数据，封装RDD
    val inputRDD: RDD[String] = sc.textFile("datas/spark/wordCount.data", minPartitions = 2)
    // TODO: 2、处理分析数据，调用RDD中transformation函数
    val resultRDD: RDD[(String, Int)] = inputRDD
      //过滤无效数据
      .filter(line => null != line && line.nonEmpty)
      //每行数据分隔单词
      .flatMap(line => line.trim.split("\\s+"))
      //转换为二元组，表示每个单词出一次
      .map(word => word -> 1)
      // 分组聚合
      .reduceByKey((temp, item) => temp + item)
    // TODO: 3、将RDD结果保存至Mysql表中
    resultRDD.coalesce(1)
      .foreachPartition { iter => saveToMysql(iter)
      }
  }

  /**
   * 保存数据
   *
   * @param datas 聚合数据
   * @return
   */
  def saveToMysql(datas: Iterator[(String, Int)]): Unit = {
    //1、加载驱动类
    Class.forName("com.mysql.cj.jdbc.Driver")
    var conn: Connection = null
    var pstmt: PreparedStatement = null
    try {
      //2、获取连接
      conn = DriverManager.getConnection(
        "jdbc:mysql://localhost:3306/hadoop",
        "root", "iflash")
      //3、插入数据
      val insetSql = "INSERT INTO hadoop.tb_wordcount(count,word) VALUES(?,?)"
      pstmt = conn.prepareStatement(insetSql)
      // 获取当前数据库的事务级别
      val autoCommit: Boolean = conn.getAutoCommit
      conn.setAutoCommit(false)
      //设置参数
      datas.foreach { case (word, count) =>
        pstmt.setString(1, count.toString)
        pstmt.setString(2, word)

        pstmt.addBatch()
      }
      // 批量插入
      pstmt.executeBatch()
      conn.commit()
      conn.setAutoCommit(autoCommit)
    } catch {
      case e: Exception => e.printStackTrace()
    } finally {
      //4、关闭连接
      if (pstmt != null) {
        pstmt.close()
      }
      if (conn != null) {
        conn.close()
      }
    }

  }

  /**
   * 读取HBase数据
   *
   * @param sc 应用配置
   */
  def read(sc: SparkContext): Unit = {
  }
}
