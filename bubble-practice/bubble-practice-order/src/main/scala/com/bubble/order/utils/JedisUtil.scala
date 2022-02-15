package com.bubble.order.utils

import redis.clients.jedis.{Jedis, JedisPool, JedisPoolConfig}

import java.util.Properties

/**
 * JedisPool工具类
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/14 12:17 下午
 */
object JedisUtil {

  /**
   *
   * @param host  主机
   * @param port  端口
   * @param props 配置参数
   * @return
   */
  def getJedisPoolInstance(host: String, port: Int, props: Properties = new Properties()): JedisPool = {
    // 创建池子的配置对象，将配置信息放到对象中
    val poolConfig: JedisPoolConfig = new JedisPoolConfig
    // 设置 最大连接数
    poolConfig.setMaxTotal(props.getProperty("redis.max.total", "10").toInt)
    // 设置最大的空闲数
    poolConfig.setMaxIdle(props.getProperty("redis.max.idle", "5").toInt)
    // 设置最小的空闲数
    poolConfig.setMinIdle(props.getProperty("redis.min.idle", "2").toInt)

    // 创建一个JedisPool连接池
    new JedisPool(poolConfig, host, port)
  }

  /**
   *
   * @param jedis
   */
  def release(jedis: Jedis): Unit = {
    // 将Jedis连接对象放回到池中
    jedis.close()
  }

}
