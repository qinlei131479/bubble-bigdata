package com.bubble.zk.distribute;

import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;

import com.bubble.zk.util.ZkUtil;

/**
 * 分布式zookeeper服务端
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/19 4:51 下午
 */
public class DistributeServer {

	public static void main(String[] args) throws Exception {
		// 1获取zk连接
		DistributeServer server = new DistributeServer();
		ZooKeeper zkClient = ZkUtil.getConnect();
		// 2 利用 zk 连接注册服务器信息
		server.registerServer(zkClient, args[0]);
		// 3 启动业务功能
		server.business(zkClient, args[0]);
	}

	/**
	 * 注册服务器
	 *
	 * @param zkClient
	 *            zk客户端
	 * @param hostname
	 *            主机名称
	 * @throws Exception
	 *             异常
	 */
	public void registerServer(ZooKeeper zkClient, String hostname) throws Exception {
		String create = zkClient.create(ZkUtil.PARENT_NODE + "/server", hostname.getBytes(),
				ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL_SEQUENTIAL);
		System.out.println(hostname + " is online " + create);
	}

	/**
	 * 业务功能
	 *
	 * @param zkClient
	 *            zk客户端
	 * @param hostname
	 *            主机名称
	 * @throws Exception
	 *             异常
	 */
	public void business(ZooKeeper zkClient, String hostname) throws Exception {
		System.out.println(hostname + " is working ..." + zkClient.toString());
		Thread.sleep(Long.MAX_VALUE);
	}
}
