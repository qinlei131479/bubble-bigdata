package com.bubble.hadoop.mapreduce;

import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * 二阶段之Reduce阶段
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/1/8 9:16 下午
 */
public class MyReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
	private final IntWritable result = new IntWritable();

	@Override
	public void reduce(Text key, Iterable<IntWritable> values, Context context)
			throws IOException, InterruptedException {
		int sum = 0;
		for (IntWritable val : values) {
			sum += val.get();
		}
		result.set(sum);
		context.write(key, result);
	}
}
