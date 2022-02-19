package com.bubble.zk.distribute;

import java.util.ArrayList;
import java.util.List;

import org.apache.zookeeper.ZooKeeper;

import com.bubble.zk.util.ZkUtil;

/**
 * 分布式zookeeper客户端
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/2/19 4:51 下午
 */
public class DistributeClient {
	private static ZooKeeper zkClient = null;

	public static void main(String[] args) throws Exception {
		// 1获取zk连接
		DistributeClient client = new DistributeClient();
		zkClient = ZkUtil.getConnect((watchedEvent) -> {
			// 收到事件通知后的回调函数(用户的业务逻辑)
			System.out.println(watchedEvent.getType() + "--" + watchedEvent.getPath());
			// 再次启动监听
			try {
				getServerList();
			} catch (Exception e) {
				e.printStackTrace();
			}
		});
		// 2 利用 zk 连接注册服务器信息
		// 2获取servers的子节点信息，从中获取服务器信息列表
		getServerList();
		// 3 启动业务功能
		client.business();
	}

	/**
	 * 获取服务器列表信息
	 * 
	 * @throws Exception
	 *             异常
	 */
	public static void getServerList() throws Exception {
		// 1获取服务器子节点信息，并且对父节点进行监听
		List<String> children = zkClient.getChildren(ZkUtil.PARENT_NODE, true);
		// 2存储服务器信息列表
		ArrayList<String> servers = new ArrayList<>();
		// 3遍历所有节点，获取节点中的主机名称信息
		for (String child : children) {
			byte[] data = zkClient.getData(ZkUtil.PARENT_NODE + "/" + child, false, null);
			servers.add(new String(data));
		}
		// 4打印服务器列表信息
		System.out.println(servers);
	}

	/**
	 * 业务功能
	 * 
	 * @throws Exception
	 *             异常
	 */
	public void business() throws Exception {
		System.out.println("client is working ...");
		Thread.sleep(Long.MAX_VALUE);
	}
}
