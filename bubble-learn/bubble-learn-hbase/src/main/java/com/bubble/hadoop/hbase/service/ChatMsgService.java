package com.bubble.hadoop.hbase.service;

import java.util.List;

import com.bubble.hadoop.hbase.entity.Msg;

/**
 * @author ：Qinlei
 * @date ：Created in 2022/1/13 4:17 下午
 */
public interface ChatMsgService {
	/**
	 * 根据日期、发件人、收件人查询消息
	 * 
	 * @param date
	 *            日期
	 * @param sender
	 *            发件人
	 * @param receiver
	 *            收件人
	 * @return 一个消息列表
	 * @throws Exception
	 *             ex
	 */
	List<Msg> getMsg(String date, String sender, String receiver) throws Exception;

	/**
	 * 关闭资源
	 * 
	 * @throws Exception
	 *             ex
	 */
	void close() throws Exception;
}
