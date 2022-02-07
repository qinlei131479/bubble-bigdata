package bubble.common.core.entity

/**
 * 封装解析IP地址值 Region
 *
 * @param ip       ip地址
 * @param province 省
 * @param city     市
 */
case class Region(
                   ip: String,
                   province: String,
                   city: String
                 )
