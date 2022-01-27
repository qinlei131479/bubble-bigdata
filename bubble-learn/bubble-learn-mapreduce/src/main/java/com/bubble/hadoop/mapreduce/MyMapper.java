package com.bubble.hadoop.mapreduce;

import java.io.IOException;
import java.util.StringTokenizer;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * 二阶段之Map阶段
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/1/8 9:15 下午
 */
public class MyMapper extends Mapper<Object, Text, Text, IntWritable> {

	private final static IntWritable ONE = new IntWritable(1);
	private final Text word = new Text();

	@Override
	public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
		StringTokenizer itr = new StringTokenizer(value.toString());
		while (itr.hasMoreTokens()) {
			word.set(itr.nextToken());
			context.write(word, ONE);
		}
	}
}
