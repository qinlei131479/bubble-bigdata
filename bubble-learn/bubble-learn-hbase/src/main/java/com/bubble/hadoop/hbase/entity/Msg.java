package com.bubble.hadoop.hbase.entity;

import lombok.Data;

/**
 * MSG 实体类
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/1/13 3:09 下午
 */
@Data
public class Msg {
	private String msg_time; // 消息时间
	private String sender_nickyname; // 发件人昵称
	private String sender_account; // 发件人账号
	private String sender_sex; // 发件人性别
	private String sender_ip; // 发件人IP
	private String sender_os; // 发件人系统
	private String sender_phone_type; // 发件人手机型号
	private String sender_network; // 发件人网络制式
	private String sender_gps; // 发件人GPS
	private String receiver_nickyname; // 收件人昵称
	private String receiver_ip; // 收件人IP
	private String receiver_account; // 收件人账号
	private String receiver_os; // 收件人系统
	private String receiver_phone_type; // 收件人手机型号
	private String receiver_network; // 收件人网络制式
	private String receiver_gps; // 收件人GPS
	private String receiver_sex; // 收件人性别
	private String msg_type; // 消息类型
	private String distance; // 双方距离
	private String message; // 消息

	@Override
	public String toString() {
		return "Msg{" + "msg_time='" + msg_time + '\'' + ", sender_nickyname='" + sender_nickyname + '\''
				+ ", sender_account='" + sender_account + '\'' + ", sender_sex='" + sender_sex + '\'' + ", sender_ip='"
				+ sender_ip + '\'' + ", sender_os='" + sender_os + '\'' + ", sender_phone_type='" + sender_phone_type
				+ '\'' + ", sender_network='" + sender_network + '\'' + ", sender_gps='" + sender_gps + '\''
				+ ", receiver_nickyname='" + receiver_nickyname + '\'' + ", receiver_ip='" + receiver_ip + '\''
				+ ", receiver_account='" + receiver_account + '\'' + ", receiver_os='" + receiver_os + '\''
				+ ", receiver_phone_type='" + receiver_phone_type + '\'' + ", receiver_network='" + receiver_network
				+ '\'' + ", receiver_gps='" + receiver_gps + '\'' + ", receiver_sex='" + receiver_sex + '\''
				+ ", msg_type='" + msg_type + '\'' + ", distance='" + distance + '\'' + ", message='" + message + '\''
				+ '}';
	}
}
