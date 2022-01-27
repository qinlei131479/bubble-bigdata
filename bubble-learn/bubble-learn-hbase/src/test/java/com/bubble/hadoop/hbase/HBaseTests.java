package com.bubble.hadoop.hbase;

import java.io.IOException;
import java.util.List;

import org.junit.Test;

import com.bubble.hadoop.hbase.entity.Msg;
import com.bubble.hadoop.hbase.service.ChatMsgService;
import com.bubble.hadoop.hbase.service.impl.HBaseNativeChatMsgServiceImpl;

/**
 * @author ：Qinlei
 * @date ：Created in 2022/1/13 4:29 下午
 */
public class HBaseTests {

	private final ChatMsgService chatMsgService;

	public HBaseTests() throws IOException {
		chatMsgService = new HBaseNativeChatMsgServiceImpl();
	}

	@Test
	public void getMsg() throws Exception {
		List<Msg> msgList = chatMsgService.getMsg("2022-01-13", "16517394994", "15566621879");
		msgList.forEach(msg -> {
			System.out.println(msg);
		});
	}
}
