package com.bubble.ads

import org.lionsoul.ip2region.{DataBlock, DbConfig, DbSearcher}

/**
 * 测试使用Ip2Region工具库解析IP地址
 */
object IpConvertTest {

  def main(args: Array[String]): Unit = {
    val searcher: DbSearcher = new DbSearcher(new DbConfig(), "datas/spark/dataset/ip2region.db")
    //解析IP:182.92.208.23
    val block: DataBlock = searcher.btreeSearch("36.58.93.58")
    println(block)
    var Array(_, _, province, city, _) = block.getRegion.split("\\|")
    println(s"省=$province,市=$city")
  }
}
