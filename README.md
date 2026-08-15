# 街区活动报名管理服务

纯后端 API 服务，使用 Go 编写并固定监听 `8111`，数据写入 SQLite。接口覆盖居民、活动类型、活动、报名、签到、操作日志等资源，统一 JSON 响应，删除采用软归档。

## 运行

```bash
go test ./...
DB_PATH=./data/events.db go run .
docker buildx build --platform linux/arm64,linux/amd64 -t event-api:local .
docker run --rm -p 8111:8111 -v event-data:/data event-api:local
```

## 示例

```bash
curl http://localhost:8111/health
curl -X POST http://localhost:8111/api/events -H 'Content-Type: application/json' -d '{"name":"周六跳蚤市集","actor":"admin","payload":{"capacity":30}}'
curl 'http://localhost:8111/api/events?page=1&size=10&q=跳蚤&sort=name'
curl -X POST http://localhost:8111/api/actions/register -H 'Content-Type: application/json' -d '{"actor":"u1001","target_id":1,"note":"报名"}'
curl http://localhost:8111/api/stats
```
