# 街区活动报名管理服务

纯后端 API 服务，使用 Go 编写并固定监听 `8111`，数据写入 SQLite。接口覆盖居民、活动类型、活动、报名、候补报名、签到、操作日志等资源，统一 JSON 响应，删除采用软归档。

所有响应遵循统一格式 `{code, message, data, errors}`。名额扣减、唯一性、状态流转与审计日志均在 `BEGIN IMMEDIATE` 事务中完成，正确处理并发。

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

# 正式报名（名额不足时返回 event_full；存在候补队列时返回 waitlist_priority）
curl -X POST http://localhost:8111/api/actions/register -H 'Content-Type: application/json' -d '{"actor":"ops","event_id":1,"resident_id":1,"contact":"13800000001","note":"报名"}'
# 取消正式报名，释放名额并返回该活动候补人数
curl -X POST http://localhost:8111/api/actions/cancel_registration -H 'Content-Type: application/json' -d '{"actor":"ops","target_id":1}'

# 提交候补申请（仅当活动满员时允许；同一居民同一活动仅允许一条有效候补；
# 已正式报名者不可候补；已归档居民不可候补；contact 必填，note 限 500 字）
curl -X POST http://localhost:8111/api/actions/waitlist -H 'Content-Type: application/json' -d '{"actor":"ops","event_id":1,"resident_id":2,"contact":"13800000002","note":"想参加"}'
# 将候补记录转为正式报名（需有剩余名额；仅队首候补可转正，按申请顺序 FIFO；同步写入操作日志）
curl -X POST http://localhost:8111/api/actions/promote_waitlist -H 'Content-Type: application/json' -d '{"actor":"ops","target_id":1}'
# 取消候补
curl -X POST http://localhost:8111/api/actions/cancel_waitlist -H 'Content-Type: application/json' -d '{"actor":"ops","target_id":1}'

# 正式报名只读资源（读自专用 registrations 表，写操作须走 /api/actions/*）
curl 'http://localhost:8111/api/registrations?event_id=1&status=active&page=1&size=10'

# 候补列表：按活动、居民姓名(q)、状态、申请时间分页查询（返回 total 总数；
# 非法 event_id / 未知状态 / 错误日期返回 400；to 日期含当天）
curl 'http://localhost:8111/api/waitlists?event_id=1&status=waiting&q=张&page=1&size=10&from=2026-08-15&to=2026-08-16'
curl http://localhost:8111/api/waitlists/1

# 统计：各活动候补人数(waiting)与转正人数(converted)
curl http://localhost:8111/api/stats
```

## 候补状态

`waiting` 等待中 · `converted` 已转正 · `cancelled` 已取消
