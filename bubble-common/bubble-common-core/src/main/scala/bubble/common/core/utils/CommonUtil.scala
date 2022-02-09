package bubble.common.core.utils

import org.apache.commons.lang3.time.FastDateFormat

/**
 * 公共的工具类
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/9 5:57 下午
 */
object CommonUtil {

  /**
   * 获取当前时间
   *
   * @param time   时间
   * @param format 格式化
   * @return 字符串时间
   */
  def getDate(time: Long, format: String = "yyyyMMddHHmmssSSS"): String = {
    val fastFormat: FastDateFormat = FastDateFormat.getInstance(format)
    val formatDate: String = fastFormat.format(time) // 格式化日期
    formatDate
  }

}
