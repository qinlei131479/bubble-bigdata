package com.bubble.zk.lock;

import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.locks.InterProcessLock;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.apache.curator.retry.ExponentialBackoffRetry;

import com.bubble.zk.util.ZkUtil;

/**
 * Curator 是一个专门解决分布式锁的框架，解决了原生 Java API 开发分布式遇到的问题。
 *
 * @author ：Qinlei
 * @date ：Created in 2022/2/19 9:16 下午
 */
public class CuratorLockTest {
	private static final String ROOT_NODE = "/locks";

	public static void main(String[] args) {
		new CuratorLockTest().test();
	}

	/**
	 * 测试分布式锁的使用
	 */
	private void test() {
		// 创建分布式锁 1
		final InterProcessLock lock1 = new InterProcessMutex(getCuratorFramework(), ROOT_NODE);
		// 创建分布式锁 2
		final InterProcessLock lock2 = new InterProcessMutex(getCuratorFramework(), ROOT_NODE);
		new Thread(() -> {
			try {
				lock1.acquire();
				System.out.println("线程 1 获取锁");
				// 测试锁重入
				lock1.acquire();
				System.out.println("线程 1 再次获取锁");
				Thread.sleep(5 * 1000);
				lock1.release();
				System.out.println("线程 1 释放锁");
				lock1.release();
				System.out.println("线程 1 再次释放锁");
			} catch (Exception e) {
				e.printStackTrace();
			}
		}).start();
		new Thread(() -> {
			try {
				lock2.acquire();
				System.out.println("线程 2 获取锁");
				// 测试锁重入
				lock2.acquire();
				System.out.println("线程 2 再次获取锁");
				Thread.sleep(5 * 1000);
				lock2.release();
				System.out.println("线程 2 释放锁");
				lock2.release();
				System.out.println("线程 2 再次释放锁");
			} catch (Exception e) {
				e.printStackTrace();
			}
		}).start();
	}

	/**
	 * 构建CuratorFramework客户端
	 * 
	 * @return zookeeper客户端
	 */
	private CuratorFramework getCuratorFramework() {
		// 重试策略，初试时间 3 秒，重试 3 次
		RetryPolicy policy = new ExponentialBackoffRetry(3000, 3);
		// 通过工厂创建 Curator
		CuratorFramework client = CuratorFrameworkFactory.builder().connectString(ZkUtil.CONNECT_STRING)
				.connectionTimeoutMs(ZkUtil.SESSION_TIMEOUT).sessionTimeoutMs(ZkUtil.SESSION_TIMEOUT)
				.retryPolicy(policy).build();
		// 开启连接
		client.start();
		System.out.println("zookeeper 初始化完成...");
		return client;
	}
}
