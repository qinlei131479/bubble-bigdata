package com.bubble.streaming.state

import com.bubble.streaming.utils.{KafkaUtil, StreamingContextUtil}
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.spark.rdd.RDD
import org.apache.spark.streaming.dstream.DStream
import org.apache.spark.streaming.{State, StateSpec, StreamingContext}

/**
 * 实时消费Kafka Topic数据，累加统计各个搜索词的搜索次数，实现百度搜索风云榜
 */
object BaiduSearchLogMapWithState {

  def main(args: Array[String]): Unit = {
    // 1. 获取StreamingContext实例对象
    val ssc: StreamingContext = StreamingContextUtil.getStreamingContext(this.getClass, 5)

    // TODO: 设置检查点目录，存储以前的状态数据
    ssc.checkpoint(s"datas/spark/baidu-search-logs/state-1001-${System.nanoTime()}")

    // 2. 从Kafka消费数据，使用Kafka New Consumer API
    val kafkaDStream: DStream[ConsumerRecord[String, String]] = KafkaUtil
      .consumerKafka(ssc, "baidu-search-logs")
    // 3. 对每批次的数据进行搜索词次数统计
    val reduceDStream: DStream[(String, Int)] = kafkaDStream.transform { rdd =>
      // TODO： 数据格式 -> 9ff75446e7822928,106.90.139.4,20200919174620234,美国纽约州发生枪击案
      val reduceRDD: RDD[(String, Int)] = rdd
        // 获取Topic中每条数据Message
        .map(record => record.value())
        // 过滤数据
        .filter(msg => null != msg && msg.trim.split(",").length == 4)
        // 提取：搜索词，以二元组形式表示被搜索一次
        .map { msg =>
          val keyword = msg.trim.split(",")(3)
          (keyword, 1)
        }
        // 按照搜索词分组，聚合：表示当前批次中数据各个搜索词被搜索的次数
        .reduceByKey(_ + _)
      // 返回每批次数据聚合结果
      reduceRDD
    }
    // TODO: 4、实时累加统计搜索词搜索次数，使用mapWithState函数
    /*
      def mapWithState[StateType: ClassTag, MappedType: ClassTag](
          spec: StateSpec[K, V, StateType, MappedType]
        ): MapWithStateDStream[K, V, StateType, MappedType]
     */
    // 状态更新函数，针对每条数据进行更新状态
    val spec: StateSpec[String, Int, Int, (String, Int)] = StateSpec.function(
      // (KeyType, Option[ValueType], State[StateType]) => MappedType
      // TODO: mappingFunction: (KeyType, Option[ValueType], State[StateType]) => MappedType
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
    stateDStream.print()

    // 6.启动流式应用，一直运行，直到程序手动关闭或异常终止
    ssc.start()
    ssc.awaitTermination()
    ssc.stop(stopSparkContext = true, stopGracefully = true)
  }
}
