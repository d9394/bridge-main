# Bridge Main

WeChat 消息桥接主平台，负责上下游插件的连接、消息路由和转发。

## 架构

```
┌─────────────────┐     ┌─────────────────┐
│  ilink_plugin   │◄───►│                 │
│   (上游插件)     │     │   Bridge Main   │
└─────────────────┘     │    (主平台)      │
                        │                 │
┌─────────────────┐     │  - 消息路由      │
│  opencode_plugin│◄───►│  - 会话管理      │
│   (下游插件)     │     │  - 权限控制      │
└─────────────────┘     └─────────────────┘
```

## 目录结构

```
bridge-main/
├── main.py              # 入口文件
├── core/                # 核心模块
│   ├── platform.py      # 平台管理
│   ├── router.py        # 消息路由
│   ├── session.py       # 会话管理
│   ├── database.py      # 数据库
│   └── models.py        # 数据模型
├── upstream/            # 上游管理
├── downstream/          # 下游管理 (WebSocket/HTTP)
├── commands/            # 命令处理
├── utils/               # 工具函数
├── security/            # 安全日志
├── config.yaml          # 主配置
├── ilink_config.yaml    # ilink 插件配置
├── Dockerfile           # Docker 镜像
├── build.sh             # 构建脚本
└── run.sh               # 运行脚本
```

## 配置

### config.yaml

```yaml
plugins:
  ilink_main:
    type: upstream
    secret: "your-secret"
  opencode_main:
    type: downstream
    secret: "your-secret"
```

### ilink_config.yaml

```yaml
ws_url: "ws://127.0.0.1:8765/ws/upstream"
app_id: "ilink_main"
app_secret: "your-secret"
```

## 使用

### @main 直达路由

微信消息加 `@main` 前缀 → 只由 main 直接处理，不转发下游兜底：

- `@main /files`、`@main /status`、`@main /help` 等内置指令直接回上游
- `@main 未知指令` 或 `@main 随便说说` → main 提示，**不转发**下游 default 兜底
- 不带 `@main` 的消息路由不变（别名 > 会话绑定 > default 兜底）

### 文件暂存与下载

文件发到 bridge-main 暂存（默认 14 天），生成 HTTP 直链：

**HTTP 上传**（token = 任意插件 app_secret）：

```bash
curl -F file=@本地文件 http://host:8765/api/file/upload/<app_secret>
# -> {"ok": true, "file_id": "...", "url": "http://host:8765/api/file/<file_id>", "expire": "..."}
```

**WS 暂存**（下游插件）：

```json
{"type": "file.stage", "request_id": "r1", "file_name": "x.bin", "file_data": "<base64>"}
// -> {"type": "file.stage.ok", "file_id": "...", "url": "...", "expire": "..."}
```

**下游 file.send 指定 `to="@main"`**（语义明确地把文件发给 main 平台本身）：

```json
{"type": "file.send", "to": "@main", "request_id": "r2", "file_name": "x.bin", "file_data": "<base64>"}
// -> {"type": "file.stage.ok", "url": "..."}   回包给发送插件
```

`to` 匹配 `@main`/`main`（大小写、首尾空格不敏感）。发非文件消息给 `to="@main"` 会回 `file.stage.error` 提示只收文件。

**删除**（三路等价）：

```bash
curl http://host:8765/api/file/delete/<app_secret>/<file_id>   # HTTP
{"type": "file.delete", "file_id": "<file_id>"}                # WS -> file.delete.ok
@main /files -del <file_id|序号>                                # 微信
```

**查询**：微信 `@main /files`（或 `/f`）列出暂存文件 + 直链。

上游 `message.received` 若带 `file_data`（非 text）会自动暂存并把直链发给用户（现 WeChat 连接器只转发 text，预留）。

### 构建

```bash
bash build.sh v2.1.0
```

### 运行

```bash
bash run.sh v2.1.0
```

### Docker

```bash
docker run -d \
  --name ilink-bridge \
  --restart unless-stopped \
  -p 8765:8765 \
  -v "./config.yaml:/app/config.yaml:ro" \
  -v "./ilink_config.yaml:/app/ilink_config.yaml:ro" \
  -v "./.ilink-bridge:/app/.ilink-bridge" \
  ilink-bridge:v2.1.0
```

## 依赖

- Python 3.12+
- aiohttp
- aiosqlite
- pydantic
- pyyaml
- qrcode
- watchdog
- cryptography

## API

### WebSocket 端点

- 上游: `ws://host:8765/ws/upstream`
- 下游: `ws://host:8765/ws/downstream`

### HTTP API

- `POST /api/messages` - 发送消息
- `GET /api/files/{filename}` - 获取文件
- `POST /api/file/upload/{token}` - 上传暂存文件（multipart，token=插件 app_secret），返回直链
- `GET /api/file/{file_id}` - 下载暂存文件（直链）
- `GET /api/file/{file_id}/info` - 暂存文件元数据
- `GET /api/file/delete/{token}/{file_id}` - 删除暂存文件

### WebSocket 消息类型（文件相关）

- 下游→Bridge：`file.stage`（base64 暂存）、`file.delete`（删除）
- Bridge→下游：`file.stage.ok` / `file.stage.error`、`file.delete.ok` / `file.delete.error`

## 插件开发

插件通过 WebSocket 连接到主平台：

1. **上游插件** (如 ilink): 连接到 `/ws/upstream`，负责与外部平台通信
2. **下游插件** (如 opencode): 连接到 `/ws/downstream`，负责与内部系统通信

消息格式:

```json
{
  "type": "message",
  "message_id": "xxx",
  "from": "user@im.wechat",
  "to": "plugin_id",
  "content": "Hello"
}
```
