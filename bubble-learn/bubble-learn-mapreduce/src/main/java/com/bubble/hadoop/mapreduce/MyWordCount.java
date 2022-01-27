package com.bubble.hadoop.mapreduce;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

/**
 * 环境配置： 1、启动HDFS集群 2、启动Yarn集群
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/1/8 9:03 下午
 */
public class MyWordCount {

	public static void main(String[] args) throws Exception {
		System.setProperty("HADOOP_USER_NAME", "root");
		// 定义配置
		Configuration conf = new Configuration(true);
		GenericOptionsParser parser = new GenericOptionsParser(conf, args);
		String[] params = parser.getRemainingArgs();
		// 定义JOB
		Job job = Job.getInstance(conf, "myJob");

		job.setJarByClass(MyWordCount.class);
		job.setJar(
				"/Users/qinlei/Documents/WorkSpace/IdeaProjects/bubble/bubble-learn/bubble-learn-mapreduce/target/bubble-learn-mapreduce-1.0-SNAPSHOT.jar");
		// 定义输入输出目录
		Path inFile = new Path(params[0]);
		TextInputFormat.addInputPath(job, inFile);
		// /user/god/output必须不能存在，否则创建失败
		Path outFile = new Path(params[1]);
		if (outFile.getFileSystem(conf).exists(outFile)) {
			outFile.getFileSystem(conf).delete(outFile, true);
		}
		TextOutputFormat.setOutputPath(job, outFile);
		// 设置map阶段处理
		job.setMapperClass(MyMapper.class);
		job.setMapOutputKeyClass(Text.class);
		job.setMapOutputValueClass(IntWritable.class);
		// 设置reduce阶段处理
		job.setReducerClass(MyReducer.class);
		// Submit the job, then poll for progress until the job is complete
		job.waitForCompletion(true);
	}
}
