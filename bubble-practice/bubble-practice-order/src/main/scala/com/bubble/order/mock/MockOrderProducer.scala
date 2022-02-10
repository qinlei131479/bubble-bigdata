package com.bubble.order.mock

import bubble.common.core.utils.{CommonUtil, IpUtil}
import com.bubble.order.config.AppConfig
import com.bubble.order.entity.OrderRecord
import com.bubble.order.utils.KafkaUtil
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.json4s.jackson.Json

import scala.util.Random

/**
 * 第一步：模拟生产订单数据，发送到Kafka Topic中
 * Topic中每条数据Message类型为String，以JSON格式数据发送
 * 数据转换：
 * 将Order类实例对象转换为JSON格式字符串数据（可以使用json4s类库）
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/9 5:46 下午
 */
object MockOrderProducer {

  def main(args: Array[String]): Unit = {
    var producer: KafkaProducer[String, String] = null
    try {
      producer = KafkaUtil.buildKafkaProducer()

      // 随机数实例对象
      val random: Random = new Random()
      // 订单状态：订单打开 0，订单取消 1，订单关闭 2，订单完成 3
      val allStatus = Array(0, 1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)

      while (true) {
        // 每次循环 模拟产生的订单数目
        val batchNumber: Int = random.nextInt(2) + 1
        (1 to batchNumber).foreach { number =>
          val currentTime: Long = System.currentTimeMillis()
          val orderId: String = s"${CommonUtil.getDate(currentTime)}%06d".format(number)
          val userId: String = s"${1 + random.nextInt(5)}%08d".format(random.nextInt(1000))
          val orderTime: String = CommonUtil.getDate(currentTime, format = "yyyy-MM-dd HH:mm:ss.SSS")
          val orderMoney: String = s"${5 + random.nextInt(500)}.%02d".format(random.nextInt(100))
          val orderStatus: Int = allStatus(random.nextInt(allStatus.length))
          // 3. 订单记录数据
          val orderRecord: OrderRecord = OrderRecord(
            orderId, userId, orderTime, IpUtil.getRandomIp, orderMoney.toDouble, orderStatus
          )
          // 转换为JSON格式数据
          val orderJson = new Json(org.json4s.DefaultFormats).write(orderRecord)
          println(orderJson)
          // 4. 构建ProducerRecord对象
          val record = new ProducerRecord[String, String](AppConfig.KAFKA_SOURCE_TOPICS, orderJson)
          // 5. 发送数据：def send(messages: KeyedMessage[K,V]*), 将数据发送到Topic
          producer.send(record)
        }
        Thread.sleep(random.nextInt(10) + 5)
      }
    } catch {
      case e: Exception => e.printStackTrace()
    } finally {
      if (null != producer) producer.close()
    }
  }
}
