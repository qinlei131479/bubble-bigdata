package com.bubble.elasticsearch.service;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import com.bubble.elasticsearch.entity.JobDetail;

/**
 * 全文检索
 * 
 * @author qinlei
 */
public interface JobFullTextService {

	/**
	 * 添加一个职位数据
	 * 
	 * @param jobDetail
	 *            岗位实例
	 * @throws IOException
	 *             岗位实例
	 */
	void add(JobDetail jobDetail) throws IOException;

	/**
	 * 根据ID检索指定职位数据
	 * 
	 * @param id
	 *            岗位id
	 * @return 岗位
	 * @throws IOException
	 *             异常
	 */
	JobDetail findById(long id) throws IOException;

	/**
	 * 修改职位薪资
	 * 
	 * @param jobDetail
	 *            岗位实例
	 * @throws IOException
	 *             异常
	 */
	void update(JobDetail jobDetail) throws IOException;

	/**
	 * 根据ID删除指定位置数据
	 * 
	 * @param id
	 *            岗位id
	 * @throws IOException
	 *             异常
	 */
	void deleteById(long id) throws IOException;

	/**
	 * 根据关键字检索数据
	 * 
	 * @param keywords
	 *            关键词
	 * @return 岗位集合
	 * @throws IOException
	 *             异常
	 */
	List<JobDetail> searchByKeywords(String keywords) throws IOException;

	/**
	 * 分页检索
	 * 
	 * @param keywords
	 *            关键词
	 * @param pageNum
	 *            页数
	 * @param pageSize
	 *            每页数量
	 * @return map对象
	 * @throws IOException
	 *             异常
	 */
	Map<String, Object> searchByPage(String keywords, int pageNum, int pageSize) throws IOException;

	/**
	 * scroll分页解决深分页问题
	 * 
	 * @param keywords
	 *            关键词
	 * @param scrollId
	 *            scrollID
	 * @param pageSize
	 *            每页数量
	 * @return map对象
	 * @throws IOException
	 *             异常
	 */
	Map<String, Object> searchByScrollPage(String keywords, String scrollId, int pageSize) throws IOException;

}
