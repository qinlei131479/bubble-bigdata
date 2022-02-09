package bubble.common.core.utils

import bubble.common.core.entity.Region
import org.lionsoul.ip2region.{DataBlock, DbSearcher}

import scala.util.Random

/**
 * IP转换工具类
 */
object IpUtil {
  /**
   * IP转换为Region
   *
   * @param ip       ip地址
   * @param searcher DbSearcher
   * @return
   */
  def convertIp2Region(ip: String, searcher: DbSearcher): Region = {
    // val searcher: DbSearcher = new DbSearcher(new DbConfig(), AppConfig.IP_DATA_REGION_PATH)
    // 解析IP:182.92.208.23
    val block: DataBlock = searcher.btreeSearch(ip)
    val Array(_, _, province, city, _) = block.getRegion.split("\\|")
    Region(ip, province, city)
  }

  /**
   * 将Int类型IPv4地址转换为字符串类型
   *
   * @param ip ipInt
   * @return String
   */
  def number2IpString(ip: Int): String = {
    val buffer: Array[Int] = new Array[Int](4)
    buffer(0) = (ip >> 24) & 0xff
    buffer(1) = (ip >> 16) & 0xff
    buffer(2) = (ip >> 8) & 0xff
    buffer(3) = ip & 0xff
    // 返回IPv4地址
    buffer.mkString(".")
  }

  /**
   * 随机获取ip地址
   *
   * @return
   */
  def getRandomIp: String = {
    // ip范围
    val range: Array[(Int, Int)] = Array(
      (607649792, 608174079), //36.56.0.0-36.63.255.255
      (1038614528, 1039007743), //61.232.0.0-61.237.255.255
      (1783627776, 1784676351), //106.80.0.0-106.95.255.255
      (2035023872, 2035154943), //121.76.0.0-121.77.255.255
      (2078801920, 2079064063), //123.232.0.0-123.235.255.255
      (-1950089216, -1948778497), //139.196.0.0-139.215.255.255
      (-1425539072, -1425014785), //171.8.0.0-171.15.255.255
      (-1236271104, -1235419137), //182.80.0.0-182.92.255.255
      (-770113536, -768606209), //210.25.0.0-210.47.255.255
      (-569376768, -564133889) //222.16.0.0-222.95.255.255
    )
    // 随机数：IP地址范围下标
    val random = new Random()
    val index = random.nextInt(10)
    val ipNumber: Int = range(index)._1 + random.nextInt(range(index)._2 - range(index)._1)

    // 转换Int类型IP地址为IPv4格式
    number2IpString(ipNumber)
  }
}
