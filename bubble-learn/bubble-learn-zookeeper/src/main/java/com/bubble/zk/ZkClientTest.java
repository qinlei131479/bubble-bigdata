package com.bubble.zk;

import java.util.List;

import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;
import org.junit.Before;
import org.junit.Test;

/**
 * zookeeper客户端命令学习
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/2/19 11:43 上午
 */
public class ZkClientTest {

	/**
	 * 注意:逗号前后不能有空格
	 */
	private final static String CONNECT_STRING = "master01:2181,node01:2181,node02:2181";
	private final static int SESSION_TIMEOUT = 2000;
	private ZooKeeper zkClient = null;

	/**
	 * 初始化
	 * 
	 * @throws Exception
	 *             异常信息
	 */
	@Before
	public void init() throws Exception {
		zkClient = new ZooKeeper(CONNECT_STRING, SESSION_TIMEOUT, new Watcher() {
			@Override
			public void process(WatchedEvent watchedEvent) {
				// 收到事件通知后的回调函数(用户的业务逻辑)
				System.out.println(watchedEvent.getType() + "--" + watchedEvent.getPath());
				// 再次启动监听
				try {
					List<String> children = zkClient.getChildren("/", true);
					for (String child : children) {
						System.out.println(child);
					}
				} catch (Exception e) {
					e.printStackTrace();
				}
			}
		});
	}

	/**
	 * 创建子节点
	 * 
	 * @throws Exception
	 *             异常信息
	 */
	@Test
	public void create() throws Exception {
		// 参数 1:要创建的节点的路径; 参数 2:节点数据 ; 参数 3:节点权限 ; 参数 4:节点的类型
		String nodeCreated = zkClient.create("zkTest", "paopao".getBytes(), ZooDefs.Ids.OPEN_ACL_UNSAFE,
				CreateMode.PERSISTENT);
		System.out.println(nodeCreated);
	}

	/**
	 * 获取子节点
	 * 
	 * @throws Exception
	 *             异常信息
	 */
	@Test
	public void getChildren() throws Exception {
		List<String> children = zkClient.getChildren("/", true);
		for (String child : children) {
			System.out.println(child);
		}
		// 延时阻塞
		Thread.sleep(Long.MAX_VALUE);

	}

	/**
	 * 判断 znode 是否存在
	 * 
	 * @throws Exception
	 *             异常信息
	 */
	@Test
	public void exist() throws Exception {
		Stat stat = zkClient.exists("/zkTest/paopao", false);
		System.out.println(stat == null ? "not exist" : "exist");
	}
}
