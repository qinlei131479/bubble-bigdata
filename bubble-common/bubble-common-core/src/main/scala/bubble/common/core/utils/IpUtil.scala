package bubble.common.core.utils

import bubble.common.core.entity.Region
import org.lionsoul.ip2region.{DataBlock, DbSearcher}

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
}
