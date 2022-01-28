package com.bubble.spark.util

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.hbase.HBaseConfiguration
import org.apache.hadoop.hbase.mapreduce.{TableInputFormat, TableOutputFormat}

/**
 * HBase连接工具类
 */
class HBaseConnUtil {
  /**
   * 连接HBase配置
   *
   * @param tableName 表名
   * @param isRead    是否读操作
   * @return
   */
  def getConf(tableName: String, isRead: Boolean): Configuration = {
    val conf: Configuration = HBaseConfiguration.create()
    conf.set("hbase.zookeeper.quorum", "master01,node01,node02")
    conf.set("hbase.zookeeper.property.clientPort", "2181")
    conf.set("zookeeper.znode.parent", "/hbase")
    if (isRead) {
      conf.set(TableInputFormat.INPUT_TABLE, tableName)
    } else {
      conf.set(TableOutputFormat.OUTPUT_TABLE, tableName)
    }
    conf
  }

  /**
   * 写数据
   *
   * @param tableName 表名
   * @return
   */
  def writeData(tableName: String): Configuration = {
    getConf(tableName, isRead = false)
  }

  /**
   * 读数据
   *
   * @param tableName 表名
   * @return
   */
  def readData(tableName: String): Configuration = {
    getConf(tableName, isRead = true)
  }
}
