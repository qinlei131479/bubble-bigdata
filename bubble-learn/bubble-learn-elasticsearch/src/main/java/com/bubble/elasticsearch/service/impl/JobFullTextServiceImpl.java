package com.bubble.elasticsearch.service.impl;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchScrollRequest;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.common.text.Text;
import org.elasticsearch.common.xcontent.XContentType;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.MultiMatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.elasticsearch.search.fetch.subphase.highlight.HighlightField;

import com.bubble.elasticsearch.entity.JobDetail;
import com.bubble.elasticsearch.service.JobFullTextService;
import com.bubble.elasticsearch.util.ElasticsearchUtil;

import cn.hutool.json.JSONUtil;

/**
 * 全文检索实现类
 * 
 * @author ：Qinlei
 * @date ：Created in 2022/2/20 11:15 下午
 */
public class JobFullTextServiceImpl implements JobFullTextService {
	/**
	 * 岗位索引
	 */
	private static final String JOB_IDX_NAME = "job_idx";

	@Override
	public void add(JobDetail jobDetail) throws IOException {
		// 1. 构建IndexRequest对象，用来描述ES发起请求的数据。
		IndexRequest indexRequest = new IndexRequest(JOB_IDX_NAME);
		// 2. 设置文档ID。
		indexRequest.id(jobDetail.getId() + "");

		// 3. 构建一个实体类对象，并使用FastJSON将实体类对象转换为JSON。
		// 4. 使用IndexRequest.source方法设置请求数据。
		indexRequest.source(JSONUtil.toJsonStr(jobDetail), XContentType.JSON);
		RestHighLevelClient client = null;
		try {
			client = ElasticsearchUtil.getConnect();
			// 5. 使用ES High level client调用index方法发起请求
			client.index(indexRequest, RequestOptions.DEFAULT);
		} catch (IOException e) {
			e.printStackTrace();
		} finally {
			ElasticsearchUtil.close(client);
			System.out.println("数据创建成功!");
		}
	}

	@Override
	public JobDetail findById(long id) throws IOException {
		// 1. 构建GetRequest请求。
		GetRequest getRequest = new GetRequest(JOB_IDX_NAME, id + "");
		RestHighLevelClient client = ElasticsearchUtil.getConnect();
		// 2. 使用RestHighLevelClient.get发送GetRequest请求，并获取到ES服务器的响应。
		GetResponse response = client.get(getRequest, RequestOptions.DEFAULT);
		ElasticsearchUtil.close(client);
		// 3. 将ES响应的数据转换为JSON字符串
		String json = response.getSourceAsString();
		// 4. 并使用FastJSON将JSON字符串转换为JobDetail类对象
		JobDetail jobDetail = JSONUtil.toBean(json, JobDetail.class);
		// 5. 设置ID字段
		jobDetail.setId(id);
		return jobDetail;

	}

	@Override
	public void update(JobDetail jobDetail) throws IOException {
		// 1. 判断对应ID的文档是否存在
		RestHighLevelClient client = ElasticsearchUtil.getConnect();
		// a) 构建GetRequest
		GetRequest getRequest = new GetRequest(JOB_IDX_NAME, jobDetail.getId() + "");
		// b) 执行client的exists方法，发起请求，判断是否存在
		boolean exists = client.exists(getRequest, RequestOptions.DEFAULT);
		if (exists) {
			// 2. 构建UpdateRequest请求
			UpdateRequest updateRequest = new UpdateRequest(JOB_IDX_NAME, jobDetail.getId() + "");
			// 3. 设置UpdateRequest的文档，并配置为JSON格式
			updateRequest.doc(JSONUtil.toJsonStr(jobDetail), XContentType.JSON);
		}
		ElasticsearchUtil.close(client);
	}

	@Override
	public void deleteById(long id) throws IOException {
		RestHighLevelClient client = ElasticsearchUtil.getConnect();
		// 1. 构建delete请求
		DeleteRequest deleteRequest = new DeleteRequest(JOB_IDX_NAME, id + "");

		// 2. 使用client执行delete请求
		client.delete(deleteRequest, RequestOptions.DEFAULT);
		ElasticsearchUtil.close(client);
	}

	@Override
	public List<JobDetail> searchByKeywords(String keywords) throws IOException {
		RestHighLevelClient client = ElasticsearchUtil.getConnect();
		// 1. 构建SearchRequest检索请求
		SearchRequest searchRequest = new SearchRequest(JOB_IDX_NAME);

		// 2. 创建一个SearchSourceBuilder专门用于构建查询条件
		SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();

		// 3. 使用QueryBuilders.multiMatchQuery构建一个查询条件，并配置到SearchSourceBuilder
		MultiMatchQueryBuilder queryBuilder = QueryBuilders.multiMatchQuery(keywords, "jd", "title");
		searchSourceBuilder.query(queryBuilder);

		// 4. 调用SearchRequest.source将查询条件设置到检索请求
		searchRequest.source(searchSourceBuilder);

		// 5. 执行RestHighLevelClient.search发起请求
		SearchResponse searchResponse = client.search(searchRequest, RequestOptions.DEFAULT);
		ElasticsearchUtil.close(client);
		// 6. 遍历结果
		SearchHits hits = searchResponse.getHits();
		List<JobDetail> jobDetailList = new ArrayList<>();
		for (SearchHit hit : hits) {
			// 1) 获取命中的结果
			String json = hit.getSourceAsString();
			// 2) 将JSON字符串转换为对象
			JobDetail jobDetail = JSONUtil.toBean(json, JobDetail.class);
			// 3) 使用SearchHit.getId设置文档ID
			jobDetail.setId(Long.parseLong(hit.getId()));

			jobDetailList.add(jobDetail);
		}
		return jobDetailList;
	}

	@Override
	public Map<String, Object> searchByPage(String keywords, int pageNum, int pageSize) throws IOException {
		// 1. 构建SearchRequest检索请求
		SearchRequest searchRequest = new SearchRequest(JOB_IDX_NAME);

		// 2. 创建一个SearchSourceBuilder专门用于构建查询条件
		SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();

		// 3. 使用QueryBuilders.multiMatchQuery构建一个查询条件，并配置到SearchSourceBuilder
		MultiMatchQueryBuilder queryBuilder = QueryBuilders.multiMatchQuery(keywords, "jd", "title");
		searchSourceBuilder.query(queryBuilder);

		// 4. 设置SearchSourceBuilder的from和size参数，构建分页
		searchSourceBuilder.from((pageNum - 1) * pageSize);
		searchSourceBuilder.size(pageSize);
		// 设置高亮查询
		HighlightBuilder highlightBuilder = new HighlightBuilder();
		highlightBuilder.preTags("<font color='red'>");
		highlightBuilder.postTags("</font>");
		highlightBuilder.field("title");
		highlightBuilder.field("jd");
		searchSourceBuilder.highlighter(highlightBuilder);
		// 4. 调用SearchRequest.source将查询条件设置到检索请求
		searchRequest.source(searchSourceBuilder);

		// 5. 执行RestHighLevelClient.search发起请求
		RestHighLevelClient client = ElasticsearchUtil.getConnect();
		SearchResponse searchResponse = client.search(searchRequest, RequestOptions.DEFAULT);
		ElasticsearchUtil.close(client);
		// 6. 遍历结果
		SearchHits hits = searchResponse.getHits();
		List<JobDetail> jobDetailList = new ArrayList<>();
		for (SearchHit hit : hits) {
			// 1) 获取命中的结果
			String json = hit.getSourceAsString();
			// 2) 将JSON字符串转换为对象
			JobDetail jobDetail = JSONUtil.toBean(json, JobDetail.class);
			// 3) 使用SearchHit.getId设置文档ID
			jobDetail.setId(Long.parseLong(hit.getId()));

			// 1. 获取高亮字段
			Map<String, HighlightField> highlightFieldMap = hit.getHighlightFields();
			// 1.1 获取title高亮字段
			HighlightField titleHl = highlightFieldMap.get("title");
			// 1.2 获取jd高亮字段
			HighlightField jdHl = highlightFieldMap.get("jd");
			// 2. 将高亮字段进行替换普通字段
			// 2.1 处理title高亮，判断高亮是否为空，不为空则将高亮Fragment（碎片）拼接在一起，替换原有普通字段
			if (titleHl != null) {
				Text[] fragments = titleHl.getFragments();
				StringBuilder stringBuilder = new StringBuilder();
				for (Text fragment : fragments) {
					stringBuilder.append(fragment.string());
				}
				jobDetail.setTitle(stringBuilder.toString());
			}

			// 2.2 处理jd高亮
			if (jdHl != null) {
				Text[] fragments = jdHl.getFragments();
				StringBuilder stringBuilder = new StringBuilder();
				for (Text fragment : fragments) {
					stringBuilder.append(fragment.string());
				}
				jobDetail.setJd(stringBuilder.toString());
			}
			jobDetailList.add(jobDetail);
		}
		// 8. 将结果封装到Map结构中（带有分页信息）
		// a) total -> 使用SearchHits.getTotalHits().value获取到所有的记录数
		// b) content -> 当前分页中的数据
		Map<String, Object> result = new HashMap<>(16);
		result.put("total", hits.getTotalHits().value);
		result.put("content", jobDetailList);
		return result;

	}

	@Override
	public Map<String, Object> searchByScrollPage(String keywords, String scrollId, int pageSize) throws IOException {
		Map<String, Object> result = new HashMap<>(16);
		List<JobDetail> jobList = new ArrayList<>();
		try {
			SearchResponse searchResponse = null;
			RestHighLevelClient client = ElasticsearchUtil.getConnect();
			if (scrollId == null) {
				// 1. 创建搜索请求
				SearchRequest searchRequest = new SearchRequest("job_idx");
				// 2. 构建查询条件
				SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
				searchSourceBuilder.query(QueryBuilders.multiMatchQuery(keywords, "title", "jd"));
				// 3. 设置分页大小
				searchSourceBuilder.size(pageSize);
				// 4. 设置查询条件、并设置滚动快照有效时间
				searchRequest.source(searchSourceBuilder);
				searchRequest.scroll(TimeValue.timeValueMinutes(1));
				// 5. 发起请求

				searchResponse = client.search(searchRequest, RequestOptions.DEFAULT);
			} else {
				SearchScrollRequest searchScrollRequest = new SearchScrollRequest(scrollId);
				searchScrollRequest.scroll(TimeValue.timeValueMinutes(1));
				searchResponse = client.scroll(searchScrollRequest, RequestOptions.DEFAULT);
			}
			ElasticsearchUtil.close(client);
			// 6. 迭代响应结果
			SearchHits hits = searchResponse.getHits();
			for (SearchHit hit : hits) {
				JobDetail jobDetail = JSONUtil.toBean(hit.getSourceAsString(), JobDetail.class);
				jobDetail.setId(Long.parseLong(hit.getId()));
				jobList.add(jobDetail);
			}
			result.put("content", jobList);
			result.put("scroll_id", searchResponse.getScrollId());

		} catch (IOException e) {
			e.printStackTrace();
		}
		return result;

	}
}
