package com.bubble.spark.hbase

import com.bubble.spark.util.HBaseConnUtil
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hbase.CellUtil
import org.apache.hadoop.hbase.client.{Put, Result}
import org.apache.hadoop.hbase.io.ImmutableBytesWritable
import org.apache.hadoop.hbase.mapreduce.{TableInputFormat, TableOutputFormat}
import org.apache.hadoop.hbase.util.Bytes
import org.apache.spark.rdd.RDD
import org.apache.spark.{SparkConf, SparkContext}

/**
 * 将RDD数据集保存至HBase
 */
object SparkWriteAndReadDataHBase {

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
    // 连接HBase客户端信息
    val conf: Configuration = new HBaseConnUtil().readData("htb_wordcount")
    //    write(sc, conf)
    read(sc, conf)
    // 关闭
    sc.stop()
  }

  /**
   * 写入数据至HBase
   *
   * @param sc 应用配置
   */
  def write(sc: SparkContext, conf: Configuration): Unit = {
    // TODO: 1、读取数据，封装RDD
    val inputRDD: RDD[String] = sc
      .textFile("datas/spark/wordCount.data", minPartitions = 2)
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
    // TODO: 3、将RDD结果保存至HBase表中，创建表 create 'htb_wordcount','info'
    // 3.1、将RDD结果转换为格式RDD[(ImmutableBytesWritable:RowKey,Put)]
    val putsRDD: RDD[(ImmutableBytesWritable, Put)] = resultRDD
      .map { case (word, count) =>
        val rowKey = new ImmutableBytesWritable(Bytes.toBytes(word))
        val put: Put = new Put(rowKey.get())
        put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("count"), Bytes.toBytes(count.toString))
        (rowKey, put)
      }
    putsRDD.saveAsNewAPIHadoopFile(
      "datas/hbase/wc-1001",
      classOf[ImmutableBytesWritable],
      classOf[Put],
      classOf[TableOutputFormat[ImmutableBytesWritable]],
      conf
    )
  }

  /**
   * 读取HBase数据
   *
   * @param sc 应用配置
   */
  def read(sc: SparkContext, conf: Configuration): Unit = {
    val hbaseRDD: RDD[(ImmutableBytesWritable, Result)] = sc
      .newAPIHadoopRDD[ImmutableBytesWritable, Result, TableInputFormat](
        conf,
        classOf[TableInputFormat],
        classOf[ImmutableBytesWritable],
        classOf[Result]
      )
    println(s"count = ${hbaseRDD.count()}")
    //java.io.NotSerializableException: org.apache.hadoop.hbase.io.ImmutableBytesWritable
    hbaseRDD.take(10).foreach {
      case (rowKey, result) =>
        result.rawCells().foreach(cell => {
          val cf = Bytes.toString(CellUtil.cloneFamily(cell))
          val key = Bytes.toString(CellUtil.cloneQualifier(cell))
          val value = Bytes.toString(CellUtil.cloneValue(cell))
          println(s"\t$cf : $key = $value")
        })
    }
  }

}
