package com.bubble.streaming.offset

import org.apache.commons.lang3.time.FastDateFormat
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.SparkConf
import org.apache.spark.rdd.RDD
import org.apache.spark.streaming.dstream.DStream
import org.apache.spark.streaming.kafka010._
import org.apache.spark.streaming.{Seconds, State, StateSpec, StreamingContext}

/**
 * 偏移量管理：kafka自身consumer_offsets
 *
 * @author ：Qinlei
 * @date ：Created in 2022/1/30 9:49 上午
 */
object StreamingOffsetsKafkaSelf {

  /**
   * 抽象一个函数：专门从数据源读取流式数据，经过状态操作分析数据，最终将数据输出
   *
   * @param ssc 流式上下文StreamingContext实例对象
   */
  def processData(ssc: StreamingContext): Unit = {
    val groupId = "gui_0001" // 消费组ID

    // 1. 从Kafka消费数据，使用Kafka New Consumer API
    val kafkaDStream: DStream[ConsumerRecord[String, String]] = {
      // i.位置策略
      val locationStrategy: LocationStrategy = LocationStrategies.PreferConsistent
      // ii.读取哪些Topic数据
      val topics = Array("baidu-search-logs")
      // iii.消费Kafka 数据配置参数
      val kafkaParams = Map[String, Object](
        "bootstrap.servers" -> "master01:9092",
        "key.deserializer" -> classOf[StringDeserializer],
        "value.deserializer" -> classOf[StringDeserializer],
        "group.id" -> groupId,
        "auto.offset.reset" -> "latest",
        "enable.auto.commit" -> (false: java.lang.Boolean)
      )
      // iv.消费数据策略
      /*
        1. 从MySQL表加载偏移量
        2.判断是否有值，如果没有值，表示第一次消费数据，从最新偏移量开始
        3. 如果有值，从指定偏移量消费数据
       */
      val consumerStrategy: ConsumerStrategy[String, String] = ConsumerStrategies.Subscribe(topics, kafkaParams)

      // v.采用新消费者API获取数据，类似于Direct方式
      val kafkaDStream: DStream[ConsumerRecord[String, String]] = KafkaUtils.createDirectStream(
        ssc, locationStrategy, consumerStrategy
      )
      // vi.返回DStream
      kafkaDStream
    }

    // TODO：其一、定义数组存储每批次数据对应RDD中各个分区的Topic Partition中偏移量信息
    var offsetRanges: Array[OffsetRange] = Array.empty

    // 2. 对每批次的数据进行搜索词进行次数统计
    val reduceDStream: DStream[(String, Int)] = kafkaDStream.transform { rdd =>
      // TODO：其二、直接从Kafka获取的每批次KafkaRDD中获取偏移量信息
      offsetRanges = rdd.asInstanceOf[HasOffsetRanges].offsetRanges

      val reduceRDD: RDD[(String, Int)] = rdd
        // 过滤不合格的数据
        .filter { record =>
          val message: String = record.value()
          null != message && message.trim.split(",").length == 4
        }
        // 提取搜索词，转换数据为二元组，表示每个搜索词出现一次
        .map { record =>
          val keyword: String = record.value().trim.split(",").last
          keyword -> 1
        }
        // 按照单词分组，聚合统计
        .reduceByKey((tmp, item) => tmp + item) // TODO: 先聚合，再更新，优化
      // 返回
      reduceRDD
    }

    // 3、实时累加统计搜索词搜索次数，使用mapWithState函数
    /*
      def mapWithState[StateType: ClassTag, MappedType: ClassTag](
          spec: StateSpec[K, V, StateType, MappedType]
        ): MapWithStateDStream[K, V, StateType, MappedType]
     */
    // 状态更新函数，针对每条数据进行更新状态
    val spec: StateSpec[String, Int, Int, (String, Int)] = StateSpec.function(
      // mappingFunction: (KeyType, Option[ValueType], State[StateType]) => MappedType
      (keyword: String, countOption: Option[Int], state: State[Int]) => {
        // a. 获取当前批次中搜索词搜索次数
        val currentState: Int = countOption.getOrElse(0)
        // b. 从以前状态中获取搜索词搜索次数
        val previousState = state.getOption().getOrElse(0)
        // c. 搜索词总的搜索次数
        val latestState = currentState + previousState
        // d. 更行状态
        state.update(latestState)
        // e. 返回最新搜索次数
        (keyword, latestState)
      }
    )
    // 调用mapWithState函数进行实时累加状态统计
    val stateDStream: DStream[(String, Int)] = reduceDStream.mapWithState(spec)

    // 5. 将结果数据输出 -> 将每批次的数据处理以后输出
    stateDStream.foreachRDD { (resultRDD, batchTime) =>
      // 将batchTime进行转换：yyyy-MM-dd HH:mm:ss
      val formatTime = FastDateFormat.getInstance("yyyy-MM-dd HH:mm:ss")
        .format(batchTime.milliseconds)
      println("-------------------------------------------")
      println(s"Time: $formatTime")
      println("-------------------------------------------")
      // 判断结果RDD是否有数据，没有数据不要打印
      if (!resultRDD.isEmpty()) {
        // TODO: 针对RDD数据进行输出，以前在SparkCore中怎么编写此处就编写
        resultRDD.coalesce(1).foreachPartition(iter => iter.foreach(println))
      }

      // TODO: 其三、当每批次结果RDD保存至外部存储系统以后，手动异步提交偏移量值Kafka Topic中
      kafkaDStream.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
    }

  }

  def main(args: Array[String]): Unit = {
    // 1. 获取StreamingContext实例对象
    val ssc: StreamingContext = {
      // a. 创建SparkConf对象，设置应用配置信息
      val sparkConf = new SparkConf()
        .setAppName(this.getClass.getSimpleName.stripSuffix("$"))
        .setMaster("local[3]")
        // TODO: 设置消费最大数量
        .set("spark.streaming.kafka.maxRatePerPartition", "10000")
      // b. 传递SparkConf和BatchInterval创建流式上下对象
      val context = new StreamingContext(sparkConf, Seconds(5))
      // c. 返回实例对象
      context
    }
    // TODO: 设置检查点目录
    ssc.checkpoint("datas/spark/streaming/state-1002")

    // TODO: 调用处理流式数据代码
    processData(ssc)

    // TODO: 启动流式应用，等待终止（人为或程序异常）
    ssc.start()
    ssc.awaitTermination() // 流式应用启动以后，一直等待终止，否则一直运行
    // 无论是否异常最终关闭流式应用（优雅的关闭）
    ssc.stop(stopSparkContext = true, stopGracefully = true)
  }
}
