package com.bubble.hadoop.hbase.utils;

import java.io.IOException;
import java.util.Date;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.MD5Hash;

import com.bubble.hadoop.hbase.entity.Msg;

import cn.hutool.core.date.DateUtil;

/**
 * 陌陌消息随机生成器
 * 
 * 1. 通过ExcelReader工具类从Excel中随机读取数据，并生成一个Msg对象 <br>
 * 2. 设计rowkey，避免热点问题，尽量让每条数据均匀地分布到每个Region中（已经创建了6个Region）<br>
 * 3. 将Msg对象put到HBase中 <br>
 * 4. 生成10W条数据方便测试
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/1/13 3:13 下午
 */
public class MoMoMsgGen {

	public static void main(String[] args) throws IOException {
		Map<String, List<String>> msgList = ExcelReaderUtil.readXlsx("datas/learn/hbase/测试数据集.xlsx", "陌陌数据");
		System.out.println(getRowkey(getOneMsg(msgList)));

		// 获取Hbase连接
		Configuration config = HBaseConfiguration.create();
		Connection connection = ConnectionFactory.createConnection(config);

		// 2. 获取HBase表MOMO_CHAT:MSG
		Table table = connection.getTable(TableName.valueOf("MOMO_CHAT:MSG"));
		int i = 0;
		int max = 100000;
		while (i < max) {
			Msg msg = getOneMsg(msgList);
			// 3. 初始化操作Hbase所需的变量（列蔟、列名）
			byte[] rowkey = getRowkey(msg);
			String cf = "C1";
			String colMsg_time = "msg_time";
			String colSender_nickyname = "sender_nickyname";
			String colSender_account = "sender_account";
			String colSender_sex = "sender_sex";
			String colSender_ip = "sender_ip";
			String colSender_os = "sender_os";
			String colSender_phone_type = "sender_phone_type";
			String colSender_network = "sender_network";
			String colSender_gps = "sender_gps";
			String colReceiver_nickyname = "receiver_nickyname";
			String colReceiver_ip = "receiver_ip";
			String colReceiver_account = "receiver_account";
			String colReceiver_os = "receiver_os";
			String colReceiver_phone_type = "receiver_phone_type";
			String colReceiver_network = "receiver_network";
			String colReceiver_gps = "receiver_gps";
			String colReceiver_sex = "receiver_sex";
			String colMsg_type = "msg_type";
			String colDistance = "distance";
			String colMessage = "message";

			// 4. 构建put请求
			Put put = new Put(rowkey);

			// 5. 挨个添加陌陌消息的所有列
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colMsg_time), Bytes.toBytes(msg.getMsg_time()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colSender_nickyname),
					Bytes.toBytes(msg.getSender_nickyname()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colSender_account), Bytes.toBytes(msg.getSender_account()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colSender_sex), Bytes.toBytes(msg.getSender_sex()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colSender_ip), Bytes.toBytes(msg.getSender_ip()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colSender_os), Bytes.toBytes(msg.getSender_os()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colSender_phone_type),
					Bytes.toBytes(msg.getSender_phone_type()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colSender_network), Bytes.toBytes(msg.getSender_network()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colSender_gps), Bytes.toBytes(msg.getSender_gps()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colReceiver_nickyname),
					Bytes.toBytes(msg.getReceiver_nickyname()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colReceiver_ip), Bytes.toBytes(msg.getReceiver_ip()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colReceiver_account),
					Bytes.toBytes(msg.getReceiver_account()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colReceiver_os), Bytes.toBytes(msg.getReceiver_os()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colReceiver_phone_type),
					Bytes.toBytes(msg.getReceiver_phone_type()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colReceiver_network),
					Bytes.toBytes(msg.getReceiver_network()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colReceiver_gps), Bytes.toBytes(msg.getReceiver_gps()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colReceiver_sex), Bytes.toBytes(msg.getReceiver_sex()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colMsg_type), Bytes.toBytes(msg.getMsg_type()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colDistance), Bytes.toBytes(msg.getDistance()));
			put.addColumn(Bytes.toBytes(cf), Bytes.toBytes(colMessage), Bytes.toBytes(msg.getMessage()));

			// 6. 发起put请求
			table.put(put);
			// 显示进度
			++i;
			System.out.println(i + " / " + max);
		}
		table.close();
		connection.close();
	}

	/**
	 * 基于从Excel表格中读取的数据随机生成一个Msg对象
	 * 
	 * @param resultMap
	 *            Excel读取的数据（Map结构）
	 * @return 一个Msg对象
	 */
	public static Msg getOneMsg(Map<String, List<String>> resultMap) {
		// 1. 构建Msg实体类对象
		Msg msg = new Msg();
		// 将当前系统的时间设置为消息的时间，以年月日 时分秒的形式存储
		msg.setMsg_time(DateUtil.formatDateTime(new Date()));

		// 2. 调用ExcelReader中的randomColumn随机生成一个列的数据
		// 初始化sender_nickyname字段，调用randomColumn随机取nick_name设置数据
		msg.setSender_nickyname(ExcelReaderUtil.randomColumn(resultMap, "sender_nickyname"));
		msg.setSender_account(ExcelReaderUtil.randomColumn(resultMap, "sender_account"));
		msg.setSender_sex(ExcelReaderUtil.randomColumn(resultMap, "sender_sex"));
		msg.setSender_ip(ExcelReaderUtil.randomColumn(resultMap, "sender_ip"));
		msg.setSender_os(ExcelReaderUtil.randomColumn(resultMap, "sender_os"));
		msg.setSender_phone_type(ExcelReaderUtil.randomColumn(resultMap, "sender_phone_type"));
		msg.setSender_network(ExcelReaderUtil.randomColumn(resultMap, "sender_network"));
		msg.setSender_gps(ExcelReaderUtil.randomColumn(resultMap, "sender_gps"));
		msg.setReceiver_nickyname(ExcelReaderUtil.randomColumn(resultMap, "receiver_nickyname"));
		msg.setReceiver_ip(ExcelReaderUtil.randomColumn(resultMap, "receiver_ip"));
		msg.setReceiver_account(ExcelReaderUtil.randomColumn(resultMap, "receiver_account"));
		msg.setReceiver_os(ExcelReaderUtil.randomColumn(resultMap, "receiver_os"));
		msg.setReceiver_phone_type(ExcelReaderUtil.randomColumn(resultMap, "receiver_phone_type"));
		msg.setReceiver_network(ExcelReaderUtil.randomColumn(resultMap, "receiver_network"));
		msg.setReceiver_gps(ExcelReaderUtil.randomColumn(resultMap, "receiver_gps"));
		msg.setReceiver_sex(ExcelReaderUtil.randomColumn(resultMap, "receiver_sex"));
		msg.setMsg_type(ExcelReaderUtil.randomColumn(resultMap, "msg_type"));
		msg.setDistance(ExcelReaderUtil.randomColumn(resultMap, "distance"));
		msg.setMessage(ExcelReaderUtil.randomColumn(resultMap, "message"));
		return msg;
	}

	/**
	 * 根据Msg实体对象生成rowkey
	 * 
	 * @param msg
	 *            msg
	 * @return Bytes.toBytes(rowkeyString)
	 */
	public static byte[] getRowkey(Msg msg) {
		// ROWKEY = MD5Hash_发件人账号_收件人账号_消息时间戳
		// 使用StringBuilder将发件人账号、收件人账号、消息时间戳使用下划线（_）拼接起来
		StringBuilder builder = new StringBuilder();
		builder.append(msg.getSender_account());
		builder.append("_");
		builder.append(msg.getReceiver_account());
		builder.append("_");
		// 获取消息的时间戳
		long timestamp = DateUtil.parse(msg.getMsg_time()).getTime();
		builder.append(timestamp);

		// 使用Bytes.toBytes将拼接出来的字符串转换为byte[]数组
		// 使用MD5Hash.getMD5AsHex生成MD5值，并取其前8位
		String md5AsHex = MD5Hash.getMD5AsHex(builder.toString().getBytes());
		String md5Hex8bit = md5AsHex.substring(0, 8);

		// 再将MD5值和之前拼接好的发件人账号、收件人账号、消息时间戳，再使用下划线拼接，转换为Bytes数组
		String rowkeyString = md5Hex8bit + "_" + builder.toString();
		// System.out.println(rowkeyString);
		return Bytes.toBytes(rowkeyString);
	}
}
