package com.bubble.elasticsearch.entity;

import lombok.Data;

/**
 * 岗位实体类
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/2/20 11:07 下午
 */
@Data
public class JobDetail {

	// 因为此处无需将id序列化为文档中
	private long id; // 唯一标识
	private String area; // 职位所在区域
	private String exp; // 岗位要求的工作经验
	private String edu; // 学历要求
	private String salary; // 薪资范围
	private String job_type; // 职位类型（全职/兼职）
	private String cmp; // 公司名
	private String pv; // 浏览量
	private String title; // 岗位名称
	private String jd; // 职位描述

	@Override
	public String toString() {
		return "JobDetail{" + "id=" + id + ", area='" + area + '\'' + ", exp='" + exp + '\'' + ", edu='" + edu + '\''
				+ ", salary='" + salary + '\'' + ", job_type='" + job_type + '\'' + ", cmp='" + cmp + '\'' + ", pv='"
				+ pv + '\'' + ", title='" + title + '\'' + ", jd='" + jd + '\'' + '}';
	}
}
