# 按各个地域统计
CREATE TABLE `hadoop`.`region_stat_analysis`
(
    `report_date` varchar(255) NOT NULL,
    `province`    varchar(255) NOT NULL,
    `city`        varchar(255) NOT NULL,
    `count`       bigint DEFAULT NULL,
    PRIMARY KEY (`report_date`, `province`, `city`)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4;
# 按广告投放地域统计
CREATE TABLE `hadoop`.`ads_region_analysis`
(
    `report_date`      varchar(255) NOT NULL,
    `province`         varchar(255) NOT NULL,
    `city`             varchar(255) NOT NULL,
    `orginal_req_cnt`  bigint DEFAULT NULL,
    `valid_req_cnt`    bigint DEFAULT NULL,
    `ad_req_cnt`       bigint DEFAULT NULL,
    `join_rtx_cnt`     bigint DEFAULT NULL,
    `success_rtx_cnt`  bigint DEFAULT NULL,
    `ad_show_cnt`      bigint DEFAULT NULL,
    `ad_click_cnt`     bigint DEFAULT NULL,
    `media_show_cnt`   bigint DEFAULT NULL,
    `media_click_cnt`  bigint DEFAULT NULL,
    `dsp_pay_money`    bigint DEFAULT NULL,
    `dsp_cost_money`   bigint DEFAULT NULL,
    `success_rtx_rate` double DEFAULT NULL,
    `ad_click_rate`    double DEFAULT NULL,
    `media_click_rate` double DEFAULT NULL,
    PRIMARY KEY (`report_date`, `province`, `city`)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4;