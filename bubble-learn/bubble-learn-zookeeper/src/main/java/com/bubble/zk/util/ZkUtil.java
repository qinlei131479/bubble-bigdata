package com.bubble.zk.util;

import java.io.IOException;

import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;

/**
 * zookeeper工具类
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/2/19 4:48 下午
 */
public class ZkUtil {
	public final static String PARENT_NODE = "/servers";
	/**
	 * 注意:逗号前后不能有空格
	 */
	private final static String CONNECT_STRING = "master01:2181,node01:2181,node02:2181";
	private final static int SESSION_TIMEOUT = 2000;
	private static ZooKeeper zkClient = null;

	/**
	 * 创建到 zk 的客户端连接
	 * 
	 * @throws IOException
	 *             异常
	 */
	public static ZooKeeper getConnect() throws IOException {
		return getConnect((watchedEvent) -> {
			System.out.println("----no watch----");
		});
	}

	/**
	 * 创建到 zk 的客户端连接
	 * 
	 * @param watcher
	 *            自定义监听器
	 * @return
	 * @throws IOException
	 *             异常
	 */
	public static ZooKeeper getConnect(Watcher watcher) throws IOException {
		// if (zkClient == null) {
		// // synchronized (ZkUtil.class) {
		// zkClient = new ZooKeeper(CONNECT_STRING, SESSION_TIMEOUT, watcher);
		// // }
		// }
		return new ZooKeeper(CONNECT_STRING, SESSION_TIMEOUT, watcher);
	}
}
