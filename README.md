# go-nfs-s3

基于 AWS S3 API 的 NFSv3/v4 服务。底层文件系统实现为 `go-billy`，使用 `go-nfs` 暴露网络文件系统。

## 支持的对象存储

- AWS S3：无需填写 endpoint，使用标准 AWS 凭据链。
- MinIO：填写 endpoint 并启用 `S3_FORCE_PATH_STYLE=true`。
- 阿里云 OSS：填写 OSS S3兼容 endpoint 和对应 region、AK/SK。

> 兼容说明：使用 `S3_ENDPOINT`（MinIO/OSS）时，服务端会将 AWS SDK 请求校验和策略切换为 `when_required`，避免 OSS 对 `STREAMING-UNSIGNED-PAYLOAD-TRAILER` 的不兼容问题。

## 配置

| 参数 | 环境变量 | 默认值 |
|---|---|---|
| `-listen` | `NFS_LISTEN_ADDR` | `:2049` |
| `-bucket` | `S3_BUCKET` | 必填 |
| `-prefix` | `S3_PREFIX` | 空 |
| `-region` | `AWS_REGION` | `us-east-1` |
| `-endpoint` | `S3_ENDPOINT` | 空 |
| `-access-key` | `AWS_ACCESS_KEY_ID` | AWS 凭据链 |
| `-secret-key` | `AWS_SECRET_ACCESS_KEY` | AWS 凭据链 |
| `-session-token` | `AWS_SESSION_TOKEN` | 空 |
| `-force-path-style` | `S3_FORCE_PATH_STYLE` | `false` |
| `-cache-size` | `NFS_CACHE_SIZE` | `1024` |
| `-large-file-threshold` | `NFS_LARGE_FILE_THRESHOLD` | `32MB` |
| `-multipart-part-size` | `S3_MULTIPART_PART_SIZE` | `8MB` |
| `-multipart-workers` | `S3_MULTIPART_WORKERS` | `4` |
| `-metadata-cache-ttl` | `S3_METADATA_CACHE_TTL` | `1s` |

`-large-file-threshold` 以上文件会切换为本地临时文件缓冲，避免内存全量加载；上传时超过 `-multipart-part-size` 会使用 S3 Multipart Upload。
只读文件按 NFS 请求的实际范围从 S3 读取，不会在打开文件时下载整个对象。Multipart 分片由 `-multipart-workers` 并发上传；`-metadata-cache-ttl` 可缓存短期 HEAD 和目录列表结果，设置为 `0` 可关闭。

## 运行

```bash
docker compose up --build
```

在 Linux 客户端挂载：

```bash
sudo mkdir -p /mnt/nfs-s3
sudo mount -t nfs -o vers=3,tcp,port=2049,mountport=2049,noacl,nolock 127.0.0.1:/ /mnt/nfs-s3
```

## 本地构建

```bash
go mod tidy
go test ./...
go build ./cmd/nfs-s3
```
