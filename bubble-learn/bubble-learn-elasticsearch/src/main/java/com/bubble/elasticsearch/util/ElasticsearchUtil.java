package com.bubble.elasticsearch.util;

import java.io.IOException;

import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;

/**
 * Elasticsearch工具类
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/2/20 11:17 下午
 */
public class ElasticsearchUtil {
	private final static String HOSTNAME = "124.222.227.120";
	private final static Integer PORT = 9200;
	private final static String SCHEME = "http";

	/**
	 * 获取ES客户端连接
	 * 
	 * @return ES实例
	 */
	public static RestHighLevelClient getConnect() {
		// new HttpHost("node02", 9200, "http")
		RestHighLevelClient client = new RestHighLevelClient(RestClient.builder(new HttpHost(HOSTNAME, PORT, SCHEME)));
		return client;
	}

	/**
	 * 关闭客户端
	 * 
	 * @param client
	 *            ES实例
	 */
	public static void close(RestHighLevelClient client) {
		try {
			if (client != null) {
				client.close();
			}
		} catch (IOException e) {
			e.printStackTrace();
		}
	}

	public static void main(String[] args) {
		System.out.println(getConnect());
	}
}
