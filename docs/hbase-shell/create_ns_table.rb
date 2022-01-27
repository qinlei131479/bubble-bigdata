# 一 命名空间
# 1、创建命名空间
create_namespace 'MOMO_CHAT'
# 2、查看命名空间
list_namespace
# 2、删除命名空间
drop_namespace 'MOMO_CHAT'

# 二 命名空间建表
# 1、创建表
create 'MOMO_CHAT:MSG', 'C1'
# 2、更新表压缩算法
alter 'MOMO_CHAT:MSG', {NAME => 'C1', COMPRESSION => 'GZ'}
# 2、指定表预分期
create 'MOMO_CHAT:MSG', {NAME => 'C1', COMPRESSION => 'GZ'}, {NUMREGIONS => 6, SPLITALGO => 'HexStringSplit'}
