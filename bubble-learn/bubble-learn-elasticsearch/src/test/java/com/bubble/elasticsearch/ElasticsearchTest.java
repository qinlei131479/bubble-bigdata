package com.bubble.elasticsearch;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.junit.Before;
import org.junit.Test;

import com.bubble.elasticsearch.entity.JobDetail;
import com.bubble.elasticsearch.service.JobFullTextService;
import com.bubble.elasticsearch.service.impl.JobFullTextServiceImpl;

/**
 * Elasticsearch测试类
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/2/21 11:28 上午
 */
public class ElasticsearchTest {

	private JobFullTextService jobFullTextService;

	@Before
	public void beforeTest() {
		jobFullTextService = new JobFullTextServiceImpl();
	}

	@Test
	public void addTest() throws IOException {
		// 1. 测试新增索引文档
		JobDetail jobDetail = new JobDetail();
		jobDetail.setId(11);
		jobDetail.setArea("江苏省-南京市");
		jobDetail.setCmp("Elasticsearch大学");
		jobDetail.setEdu("本科及以上");
		jobDetail.setExp("一年工作经验");
		jobDetail.setTitle("大数据工程师");
		jobDetail.setJob_type("全职");
		jobDetail.setPv("1700次浏览");
		jobDetail.setJd("会Hadoop就行");
		jobDetail.setSalary("5-9千/月");

		jobFullTextService.add(jobDetail);
	}

	@Test
	public void updateTest() throws IOException {
		JobDetail jobDetail = jobFullTextService.findById(11);
		jobDetail.setTitle("大数据开发工程师");
		jobFullTextService.update(jobDetail);
		System.out.println(jobFullTextService.findById(11));
	}

	@Test
	public void findByIdTest() throws IOException {
		JobDetail jobDetail = jobFullTextService.findById(11);
		System.out.println(jobDetail);
	}

	@Test
	public void deleteByIdTest() throws IOException {
		jobFullTextService.deleteById(1);
	}

	@Test
	public void searchByKeywordsTest() throws IOException {
		List<JobDetail> jobDetailList = jobFullTextService.searchByKeywords("销售");
		for (JobDetail jobDetail : jobDetailList) {
			System.out.println(jobDetail);
		}
	}

	@Test
	public void searchByPageTest() throws IOException {
		Map<String, Object> resultMap = jobFullTextService.searchByPage("销售", 1, 10);
		System.out.println("总共:" + resultMap.get("total"));
		List<JobDetail> jobDetailList = (List<JobDetail>) resultMap.get("content");
		for (JobDetail jobDetail : jobDetailList) {
			System.out.println(jobDetail);
		}
	}

	@Test
	public void searchByScrollPageTest1() throws IOException {
		Map<String, Object> result = jobFullTextService.searchByScrollPage("销售", null, 10);
		System.out.println("scrollId: " + result.get("scroll_id"));
		List<JobDetail> content = (List<JobDetail>) result.get("content");
		for (JobDetail jobDetail : content) {
			System.out.println(jobDetail);
		}
	}

	@Test
	public void searchByScrollPageTest2() throws IOException {
		Map<String, Object> result = jobFullTextService.searchByScrollPage("销售",
				"FGluY2x1ZGVfY29udGV4dF91dWlkDXF1ZXJ5QW5kRmV0Y2gBFmhDMndBQVBfUTRDOTY5RDBxR2dyZmcAAAAAAAAG_xZxTmdpZWJ4Z1J5Nmp3My1DblJIOURR",
				10);
		System.out.println("scrollId: " + result.get("scroll_id"));
		List<JobDetail> content = (List<JobDetail>) result.get("content");
		for (JobDetail jobDetail : content) {
			System.out.println(jobDetail);
		}
	}

}
