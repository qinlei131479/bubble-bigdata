# 本地运行模式 ETL应用运行(ads_elt)提交应用命令
EXTERNAL_JARS=/home/submit-ads-app/jars
${SPARK_HOME}/bin/spark-submit --master local[2]  \
--conf "spark.sql.shuffle.partitions=2"  \
--class com.course.ads.etl.PmtEtlRunner  \
--jars ${EXTERNAL_JARS}/ip2region-1.7.2.jar,${EXTERNAL_JARS}/config-1.4.1.jar   \
hdfs://master01:8020/spark/apps/course-hadoop-ads.jar

#报表Report应用运行(ads_report)提交应用命令
EXTERNAL_JARS=/home/submit-ads-app/jars
${SPARK_HOME}/bin/spark-submit --master local[2] \
--conf "spark.sql.shuffle.partitions=2"  \
--class com.course.ads.report.PmtReportRunner \
--jars ${EXTERNAL_JARS}/mysql-connector-java-8.0.27.jar,${EXTERNAL_JARS}/config-1.4.1.jar,${EXTERNAL_JARS}/protobuf-java-3.7.1.jar \
hdfs://master01:8020/spark/apps/course-hadoop-ads.jar
