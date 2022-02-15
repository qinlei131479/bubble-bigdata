package com.bubble.order.report

import bubble.common.core.utils.SparkSessionUtil
import com.bubble.order.config.AppConfig
import com.bubble.order.utils.{KafkaUtil, StreamingUtil}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql._
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery}
import org.apache.spark.sql.types.{DataTypes, DoubleType}

/**
 * * 实时订单报表：
 * 从Kafka Topic实时消费订单数据，进行销售订单额统计，结果实时存储Redis数据库，维度如下：
 * 第一、总销售额：sum
 * 第二、各省份销售额：province
 * 第三、重点城市销售额：city
 * "北京市", "上海市", "深圳市", "广州市", "杭州市", "成都市", "南京市", "武汉市", "西安市"
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/11 11:20 下午
 */
object RealTimeOrderReport {
  // 重点城市：9个城市
  val hotCities: Array[String] = Array(
    "北京市", "上海市", "深圳市", "广州市", "杭州市", "成都市", "南京市", "武汉市", "西安市"
  )

  /**
   * 实时统计：总销售额，使用sum函数
   *
   * @param orderStreamDF DataFrame
   * @return
   */
  def reportAmtTotal(orderStreamDF: DataFrame): StreamingQuery = {
    // a. 导入隐式转换
    import orderStreamDF.sparkSession.implicits._
    // b. 业务计算
    val resultStreamDF: Dataset[Row] = orderStreamDF
      // 累加统计订单销售额总额
      .agg(sum($"money").cast(DataTypes.createDecimalType(10, 2))
        .as("total_amt"))
      .withColumn("total", lit("global"))
    // c. 输出Redis及启动流式应用
    resultStreamDF.writeStream
      .outputMode(OutputMode.Update())
      .queryName("query-amt-total")
      // 设置检查点目录
      .option("checkpointLocation", AppConfig.STREAMING_AMT_TOTAL_CKPT)
      // 结果输出到Redis
      .foreachBatch { (batchDF: DataFrame, _: Long) =>
        batchDF
          .coalesce(1) // 降低分区数目
          // TODO: 行转列
          .groupBy()
          .pivot($"total").sum("total_amt")
          // 添加一列, 统计类型
          .withColumn("type", lit("total"))
          .write
          .mode(SaveMode.Append)
          .format("org.apache.spark.sql.redis")
          .option("host", AppConfig.REDIS_HOST)
          .option("port", AppConfig.REDIS_PORT)
          .option("dbNum", AppConfig.REDIS_DB)
          .option("table", "orders:money")
          .option("key.column", "type")
          .save()
      }
      .start() // 流式应用，需要启动start

  }

  /**
   * 实时统计：各省份销售额，按照province省份分组
   *
   * @param orderStreamDF DataFrame
   * @return
   */
  def reportAmtProvince(orderStreamDF: DataFrame): StreamingQuery = {
    // a. 导入隐式转换
    import orderStreamDF.sparkSession.implicits._
    // b. 业务计算
    val resultStreamDF: Dataset[Row] = orderStreamDF
      // 按照省份province分组，求和
      .groupBy($"province")
      .agg(sum($"money").cast(DataTypes.createDecimalType(10, 2))
        .as("total_amt"))
    // c. 输出Redis及启动流式应用
    resultStreamDF
      .writeStream
      .outputMode(OutputMode.Update())
      .queryName("query-amt-province")
      // 设置检查点目录
      .option("checkpointLocation", AppConfig.STREAMING_AMT_PROVINCE_CKPT)
      // 结果输出到Redis
      .foreachBatch { (batchDF: DataFrame, _: Long) =>
        batchDF
          .coalesce(1) // 降低分区数目
          // TODO: 行转列
          .groupBy()
          .pivot($"province").sum("total_amt")
          // 添加一列, 统计类型
          .withColumn("type", lit("province"))
          .write
          .mode(SaveMode.Append)
          .format("org.apache.spark.sql.redis")
          .option("host", AppConfig.REDIS_HOST)
          .option("port", AppConfig.REDIS_PORT)
          .option("dbNum", AppConfig.REDIS_DB)
          .option("table", "orders:money")
          .option("key.column", "type")
          .save()
      }
      .start() // 流式应用，需要启动start

  }

  /**
   * 实时统计：重点城市cities销售额，按照city城市分组
   *
   * @param orderStreamDF DataFrame
   * @return
   */
  def reportAmtCity(orderStreamDF: DataFrame): StreamingQuery = {
    // a. 导入隐式转换
    val session: SparkSession = orderStreamDF.sparkSession
    import session.implicits._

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
      // 按照省份province分组，求和
      .groupBy($"city")
      .agg(sum($"money").cast(DataTypes.createDecimalType(10, 2))
        .as("total_amt"))
    // c. 输出Redis及启动流式应用
    resultStreamDF.writeStream
      .outputMode(OutputMode.Update())
      .queryName("query-amt-city")
      // 设置检查点目录
      .option("checkpointLocation", AppConfig.STREAMING_AMT_CITY_CKPT)
      // 结果输出到Redis
      .foreachBatch { (batchDF: DataFrame, _: Long) =>
        batchDF
          .coalesce(1) // 降低分区数目
          // TODO: 行转列
          .groupBy()
          .pivot($"city").sum("total_amt")
          // 添加一列, 统计类型
          .withColumn("type", lit("city"))
          .write
          .mode(SaveMode.Append)
          .format("org.apache.spark.sql.redis")
          .option("host", AppConfig.REDIS_HOST)
          .option("port", AppConfig.REDIS_PORT)
          .option("dbNum", AppConfig.REDIS_DB)
          .option("table", "orders:money")
          .option("key.column", "type")
          .save()
      }
      .start() // 流式应用，需要启动start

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
      // 提取字段：orderMoney、province和city
      .select(get_json_object($"value", "$.orderMoney").cast(DoubleType).as("money"), //
        get_json_object($"value", "$.province").as("province"), //
        get_json_object($"value", "$.city").as("city") //
      )

    // 4. 实时报表统计：总销售额、各省份销售额及重点城市销售额
    reportAmtTotal(orderStreamDF)
    reportAmtProvince(orderStreamDF)
    reportAmtCity(orderStreamDF)

    // 5. 定时扫描HDFS文件，优雅的关闭停止StreamingQuery
    spark.streams.active.foreach {
      query =>
        StreamingUtil.stopStructuredStreaming(query, AppConfig.STOP_STATE_FILE)
    }

  }
}
