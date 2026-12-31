# 基于golang开发一个底层存储基于s3的nfs 服务

## 要求

* s3 支持minio，oss，aws s3，提供配置参数
* nfs 包基于https://github.com/willscott/go-nfs
* 对于s3的文件系统扩展github.com/go-git/go-billy/v5 实现s3 支持
* 提供基于docker 的构建测试