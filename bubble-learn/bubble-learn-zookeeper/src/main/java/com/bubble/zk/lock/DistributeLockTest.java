package com.bubble.zk.lock;

import java.io.IOException;

import org.apache.zookeeper.KeeperException;

/**
 * @author ：Qinlei
 * @date ：Created in 2022/2/19 6:25 下午
 */
public class DistributeLockTest {

	public static void main(String[] args) throws IOException, InterruptedException, KeeperException {
		String locks = "/locks";
		// 创建分布式锁 1
		final DistributeLock lock1 = new DistributeLock(locks);
		// 创建分布式锁 2
		final DistributeLock lock2 = new DistributeLock(locks);
		new Thread(() -> {
			try {
				lock1.zkLock();
				System.out.println("线程 1 获取锁");
				Thread.sleep(5 * 1000);
				lock1.zkUnLock();
				System.out.println("线程 1 释放锁");
			} catch (Exception e) {
				e.printStackTrace();
			}
		}).start();
		new Thread(() -> {
			try {
				lock2.zkLock();
				System.out.println("线程 2 获取锁");
				Thread.sleep(5 * 1000);
				lock2.zkUnLock();
				System.out.println("线程 2 释放锁");
			} catch (Exception e) {
				e.printStackTrace();
			}
		}).start();
	}
}
