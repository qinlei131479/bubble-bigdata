package com.bubble.spark.entity

/**
 * 搜狗实验室样例数据
 * https://www.sogou.com/labs/resource/q.php
 *
 * @param queryTime  访问时间： HH:mm:ss
 * @param userId     用户ID
 * @param queryWords 查询词
 * @param resultRank 该URL在返回结果中的排名
 * @param clickRank  用户点击顺序号
 * @param clickUrl   用户点击URL
 */
case class SogouRecord(
                        queryTime: String,
                        userId: String,
                        queryWords: String,
                        resultRank: Int,
                        clickRank: Int,
                        clickUrl: String
                      )
