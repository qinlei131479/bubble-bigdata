package com.bubble.spark.hanlp

import com.hankcs.hanlp.HanLP
import com.hankcs.hanlp.seg.common.Term
import com.hankcs.hanlp.tokenizer.StandardTokenizer

import java.util
import scala.collection.JavaConverters._

/**
 * HanLP基本使用
 */
object HanLPTest {

  def main(args: Array[String]): Unit = {
    val terms: util.List[Term] = HanLP.segment("奥特曼全集视频")
    terms.forEach(item => println(item.word))

    val terms1: util.List[Term] = StandardTokenizer.segment("放假++端午++重阳")
    println(terms1.asScala.map(_.word.replaceAll("\\s+", "").trim))
  }
}
