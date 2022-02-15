package com.bubble.order.report

import bubble.common.core.utils.SparkSessionUtil
import com.bubble.order.config.AppConfig
import com.bubble.order.utils.{JedisUtil, KafkaUtil, StreamingUtil}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql._
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery}
import org.apache.spark.sql.types.{DataTypes, DoubleType, StringType}

/**
 * 实时订单报表：从Kafka Topic实时消费订单数据，进行销售订单额统计，维度如下：
 * 第一、总销售额：sum
 * 第二、各省份销售额：province
 * 第三、重点城市销售额：city
 * "北京市", "上海市", "深圳市", "广州市", "杭州市", "成都市", "南京市", "武汉市", "西安市"
 * TODO：每日实时统计，每天统计的数据为当日12:00 - 24：00产生的数据
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/14 12:21 下午
 */
object DailyRealTimeOrderReport {

  // 重点城市：9个城市
  val hotCities: Array[String] = Array(
    "北京市", "上海市", "深圳市", "广州市", "杭州市", "成都市", "南京市", "武汉市", "西安市"
  )

  /**
   * 实时统计：总销售额，使用sum函数
   *
   * @param orderStreamDF DataFrame实例
   */
  def reportAmtTotal(orderStreamDF: DataFrame): StreamingQuery = {
    // a. 导入隐式转换
    import orderStreamDF.sparkSession.implicits._
    // b. 业务计算
    val resultStreamDF: Dataset[Row] = orderStreamDF
      // 设置水位Watermark阈值
      .withWatermark("order_timestamp", "10 minutes")
      // TODO: 按照订单日期分组
      .groupBy($"order_date")
      // 累加统计订单销售额总额
      .agg(sum($"money").cast(DataTypes.createDecimalType(10, 2)).as("total_amt"))
      .withColumn("prefix", lit("orders:money:total"))
      .withColumn("field", lit("global"))
      .select(
        concat_ws(":", $"prefix", $"order_date").as("key"),
        $"field", //
        $"total_amt".cast(StringType).as("value") //
      )
    // c. 输出Redis及启动流式应用
    resultStreamDF
      .writeStream
      .outputMode(OutputMode.Update())
      .queryName("query-amt-total")
      // 设置检查点目录
      .option("checkpointLocation", AppConfig.STREAMING_AMT_TOTAL_CKPT)
      // 输出至Redis
      .foreachBatch { (batchDF: DataFrame, _: Long) => saveToRedis(batchDF) }
      // 流式应用，需要启动start
      .start
  }

  /**
   * 实时统计：各省份销售额，按照province省份分组
   *
   * @param orderStreamDF DataFrame
   */
  def reportAmtProvince(orderStreamDF: DataFrame): StreamingQuery = {
    // a. 导入隐式转换
    import orderStreamDF.sparkSession.implicits._
    // b. 业务计算
    val resultStreamDF: Dataset[Row] = orderStreamDF
      // 设置水位Watermark阈值
      .withWatermark("order_timestamp", "10 minutes")
      // TODO: 按照订单日期order_date和省份province分组，求和
      .groupBy($"order_date", $"province")
      .agg(sum($"money").cast(DataTypes.createDecimalType(10, 2)).as("total_amt"))
      .withColumn("prefix", lit("orders:money:province"))
      .select(
        concat_ws(":", $"prefix", $"order_date").as("key"),
        $"province".as("field"), //
        $"total_amt".cast(StringType).as("value") //
      )
    // c. 输出Redis及启动流式应用
    resultStreamDF
      .writeStream
      .outputMode(OutputMode.Update())
      .queryName("query-amt-province")
      // 设置检查点目录
      .option("checkpointLocation", AppConfig.STREAMING_AMT_PROVINCE_CKPT)
      // 输出至Redis
      .foreachBatch { (batchDF: DataFrame, _: Long) => saveToRedis(batchDF) }
      .start() // 流式应用，需要启动start

  }

  /**
   * 实时统计：重点城市销售额，按照city城市分组
   *
   * @param orderStreamDF DataFrame
   */
  def reportAmtCity(orderStreamDF: DataFrame): StreamingQuery = {
    // a. 导入隐式转换
    val session: SparkSession = orderStreamDF.sparkSession
    import session.implicits._
    // 重点城市：9个城市
    val citiesBroadcast: Broadcast[Array[String]] = session.sparkContext.broadcast(hotCities)
    // 自定义UDF函数，判断是否重点城市
    val city_is_contains: UserDefinedFunction = udf(
      //(cityName: String) => cities.contains(cityName)
      (cityName: String) => citiesBroadcast.value.contains(cityName)
    )
    // b. 业务计算
    val resultStreamDF: Dataset[Row] = orderStreamDF
      // 过滤获取重点省份订单
      .filter(city_is_contains($"city"))
      // 设置水位Watermark阈值
      .withWatermark("order_timestamp", "10 minutes")
      // TODO：按照订单日期order_date和省份province分组，求和
      .groupBy($"order_date", $"city")
      .agg(sum($"money").cast(DataTypes.createDecimalType(10, 2)).as("total_amt"))
      .withColumn("prefix", lit("orders:money:city"))
      .select(
        concat_ws(":", $"prefix", $"order_date").as("key"),
        $"city".as("field"), //
        $"total_amt".cast(StringType).as("value") //
      )
    // c. 输出Redis及启动流式应用
    resultStreamDF
      .writeStream
      .outputMode(OutputMode.Update())
      .queryName("query-amt-city")
      // 设置检查点目录
      .option("checkpointLocation", AppConfig.STREAMING_AMT_CITY_CKPT)
      // 输出至Redis
      .foreachBatch { (batchDF: DataFrame, _: Long) => saveToRedis(batchDF) }
      .start() // 流式应用，需要启动start

  }

  /**
   * 将数据DataFrame保存至Redis数据库
   *
   * @param batchDF DataFrame
   */
  def saveToRedis(batchDF: DataFrame): Unit = {
    batchDF.rdd.foreachPartition { iter =>
      // 1. 获取Jedis连接对象
      val jedis = JedisUtil
        .getJedisPoolInstance(
          AppConfig.REDIS_HOST, AppConfig.REDIS_PORT.toInt
        )
        .getResource
      jedis.select(AppConfig.REDIS_DB.toInt) // 选择数据库DB
      // 2. 将每个分区数据插入Redis中
      iter.foreach { row =>
        // 获取key，field和value字段的值
        val redisKey: String = row.getAs[String]("key")
        val redisField: String = row.getAs[String]("field")
        val redisValue: String = row.getAs[String]("value")
        //println(s"key = $redisKey, field = $redisKey, value = $redisValue")
        // 调用hset插入redis哈希中
        jedis.hset(redisKey, redisField, redisValue)
      }
      // 3. 释放资源
      JedisUtil.release(jedis)
    }
  }


  def main(args: Array[String]): Unit = {
    // 1. 获取SparkSession实例对象
    val spark: SparkSession = SparkSessionUtil.createSparkSession(this.getClass)
    import spark.implicits._
    // 2. 从KAFKA读取消费数据
    val kafkaStreamDF: DataFrame = KafkaUtil.readKafka(spark, AppConfig.KAFKA_ETL_TOPIC)

    // 3. 提供数据字段
    val orderStreamDF: DataFrame = kafkaStreamDF
      // 获取value字段的值，转换为String类型
      .selectExpr("CAST(value AS STRING)")
      // 转换为Dataset类型
      .as[String]
      // 过滤数据：通话状态为success
      .filter(record => null != record && record.trim.split(",").length > 0)
      // 提取字段：orderTime、orderMoney、province和city
      .select(
        to_date(get_json_object($"value", "$.orderTime")).as("order_date"),
        to_timestamp(get_json_object($"value", "$.orderTime")).as("order_timestamp"),
        get_json_object($"value", "$.orderMoney").cast(DoubleType).as("money"),
        get_json_object($"value", "$.province").as("province"),
        get_json_object($"value", "$.city").as("city")
      )

    // 4. 实时报表统计：总销售额、各省份销售额及重点城市销售额
    reportAmtTotal(orderStreamDF)
    reportAmtProvince(orderStreamDF)
    reportAmtCity(orderStreamDF)

    // 5. 定时扫描HDFS文件，优雅的关闭停止StreamingQuery
    spark.streams.active.foreach { query =>
      StreamingUtil.stopStructuredStreaming(query, AppConfig.STOP_STATE_FILE)
    }
  }
}
