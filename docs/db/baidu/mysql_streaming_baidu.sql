-- 创建偏移量表
CREATE TABLE `hadoop`.`tb_offset`
(
    `topic`     varchar(255) NOT NULL,
    `partition` int          NOT NULL,
    `groupid`   varchar(255) NOT NULL,
    `offset`    bigint       NOT NULL,
    PRIMARY KEY (`topic`, `partition`, `groupid`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;