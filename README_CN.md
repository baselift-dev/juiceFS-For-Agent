# 面向 Agent 工作负载的 JuiceFS

这是一个经过脱敏的 JuiceFS 定制版公开快照，面向 Agent 工作负载维护。

仓库包含 JuiceFS 客户端、元数据引擎、对象存储适配、FUSE、S3 网关、SDK，以及本版本维护的文件系统和本地执行能力。

## 范围

- 支持 Redis、MySQL、PostgreSQL、TiKV、FoundationDB 等元数据引擎的 POSIX 文件系统客户端。
- 多种对象存储后端和 S3 兼容网关。
- FUSE 挂载、缓存、元数据 WAL、文件打包和本地执行支持。
- 项目提供的 Go、Java、Python 和 WebDAV 集成。

## 配置

凭据、元数据地址、对象存储端点和基准测试位置必须通过环境变量或部署配置提供。
本仓库不包含生产凭据、私有端点、云账号标识或组织专用主机名。

标准构建和部署流程请参考 JuiceFS 上游文档。重新分发前请阅读 LICENSE 和源码中的上游归属说明。

## 构建

    go build ./cmd/juicefs
    go test ./pkg/... ./cmd/...

定制路径保留在同一 Go 模块中，可与核心文件系统实现一起测试。
