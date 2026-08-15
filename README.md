# 街区活动报名管理服务

纯后端 API 服务，使用 Go 编写并固定监听 `8111`，数据写入 SQLite。接口覆盖居民、活动类型、活动、报名、签到、签到码、操作日志等资源，统一 JSON 响应，删除采用软归档。

## 运行

```bash
go test ./...
DB_PATH=./data/events.db go run .
docker buildx build --platform linux/arm64,linux/amd64 -t event-api:local .
docker run --rm -p 8111:8111 -v event-data:/data event-api:local
```

## 签到码迭代说明

- 运营人员可为**未归档**活动生成短期有效签到码，保存：短码、生成时间、过期时间、启用状态、使用次数（`max_uses=0` 表示不限次）。
- 同一活动同时只允许一个**可用的启用码**；过期或用尽后会自动停用并允许立即换码。
- 签到支持两种方式：
  1. 用正式报名记录 `registration_id`（兼容旧参数 `target_id`）直接签到；
  2. 用 `checkin_code` + `registration_id` 签到，码与报名所属活动必须一致。姓名、手机号等联系信息不参与匹配。
- 同一报名只能签到一次，重复签到统一返回 `already_checked_in`。
- 生成、停用、使用码均写审计日志；关键写操作在单个事务（`BEGIN IMMEDIATE`）内完成，并以 `idx_checkins_reg` 唯一索引与 `idx_checkin_codes_event_enabled` 部分唯一索引作为并发兜底，防止并发重复签到 / 超用。
- 活动归档会同步停用已有签到码，归档后两种签到方式均返回 `event_archived`。
- 普通活动详情只返回签到码状态（不含明文 `code`）与已签到人数；明文仅通过签到码专用资源和生成响应提供。
- 报名名单支持 `pending=0/1` 与 `has_checkin_code=0/1`，并按单条报名返回 `checked_in`、`has_checkin_code` 和 `checkin_code_id`。
- 签到码和签到记录通过外键关联活动、报名和签到码，触发器拒绝跨活动或类型错误的关联；旧数据库会幂等升级并清理孤立数据。
- `ttl_minutes`、`max_uses` 和列表筛选参数采用严格类型/范围校验；时间统一使用 RFC3339 UTC。

## 示例

### 基础资源

```bash
curl http://localhost:8111/health
curl -X POST http://localhost:8111/api/events -H 'Content-Type: application/json' -d '{"name":"周六跳蚤市集","actor":"admin","payload":{"capacity":30}}'
curl 'http://localhost:8111/api/events?page=1&size=10&q=跳蚤&sort=name'
curl http://localhost:8111/api/events/1
curl http://localhost:8111/api/stats
```

### 居民与报名

```bash
# 创建居民
curl -X POST http://localhost:8111/api/residents -H 'Content-Type: application/json' -d '{"name":"张三","actor":"admin","payload":{"phone":"13800000001"}}'

# 创建正式报名记录（payload 含 event_id / resident_id / name / phone）
curl -X POST http://localhost:8111/api/registrations -H 'Content-Type: application/json' -d '{"name":"张三","actor":"admin","payload":{"event_id":1,"resident_id":1,"name":"张三","phone":"13800000001"}}'

# 报名名单：按活动 + 待签到 + 单条报名是否关联签到码筛选
curl 'http://localhost:8111/api/registrations?event_id=1&pending=1&has_checkin_code=1&size=100'
curl 'http://localhost:8111/api/registrations?pending=0'
curl 'http://localhost:8111/api/registrations?has_checkin_code=0'
```

### 签到码：生成 / 停用 / 查询

```bash
# 生成签到码（ttl_minutes 默认 30、上限 1440；max_uses=0 表示不限次）
curl -X POST http://localhost:8111/api/actions/generate_checkin_code -H 'Content-Type: application/json' -d '{"actor":"ops","event_id":1,"ttl_minutes":30,"max_uses":0}'
# => {"code":0,"message":"created","data":{"id":1,"code":"AB3K9Q","event_id":1,"enabled":true,"max_uses":0,"used_count":0,"expires_at":"2026-08-15T07:30:00Z","available":true,...}}

# 停用签到码（用 code_id 或 event_id 定位）
curl -X POST http://localhost:8111/api/actions/disable_checkin_code -H 'Content-Type: application/json' -d '{"actor":"ops","code_id":1}'
curl -X POST http://localhost:8111/api/actions/disable_checkin_code -H 'Content-Type: application/json' -d '{"actor":"ops","event_id":1}'

# 签到码列表 / 详情（GET，只读；写操作走 actions）
curl 'http://localhost:8111/api/checkin_codes?event_id=1&enabled=1'
curl http://localhost:8111/api/checkin_codes/1
```

### 签到

```bash
# 方式一：用正式报名记录 ID 签到
curl -X POST http://localhost:8111/api/actions/checkin -H 'Content-Type: application/json' -d '{"actor":"volunteer","registration_id":1}'

# 方式二：用签到码 + 报名记录 ID 签到
curl -X POST http://localhost:8111/api/actions/checkin -H 'Content-Type: application/json' -d '{"actor":"volunteer","checkin_code":"AB3K9Q","registration_id":1}'

# 签到记录列表 / 详情（GET，只读）
curl 'http://localhost:8111/api/checkins?event_id=1'
curl 'http://localhost:8111/api/checkins?registration_id=1'
curl http://localhost:8111/api/checkins/1
```

### 归档

```bash
# 归档活动（之后不能生成签到码）
curl -X DELETE 'http://localhost:8111/api/events/1?actor=admin'
```

## 响应约定

统一响应体：`{"code":int,"message":string,"data":any,"errors":[string]}`。常见 `message`：

| message | 含义 |
| --- | --- |
| `created` / `done` / `checked_in` / `disabled` / `archived` / `updated` / `ok` | 成功 |
| `validation_failed` | 参数缺失 / 不合法（详见 `errors`） |
| `event_not_found` / `registration_not_found` / `code_not_found` / `no_active_code` / `not_found` | 资源不存在 |
| `event_archived` / `event_inactive` | 活动已归档 / 未启用，不能生成签到码或签到 |
| `active_code_exists` | 该活动已有启用中的签到码，需先停用 |
| `code_disabled` / `code_expired` / `code_exhausted` | 签到码停用 / 过期 / 超用 |
| `already_checked_in` | 该报名已签到（统一错误） |
| `registration_inactive` / `registration_invalid_event` | 报名已取消 / 报名缺少有效活动关联 |
| `code_event_mismatch` | 签到码与报名不属于同一活动 |
