# Read World Sync

为 [Read World Desktop](https://github.com/ikakaxi/ReadWorldDesktop) 提供跨设备同步的轻量服务端。

仅同步订阅源列表（分组 / 订阅源 / 排序 / 开关）与已读、收藏状态；应用设置、文章正文、图标、广告规则等仍由各设备本地维护。

- 实现：Python 3 标准库（`http.server` + `sqlite3`），零第三方依赖
- 默认监听：`0.0.0.0:8787`
- 数据：`data/sync.db`（SQLite WAL）
- 令牌：`data/token.txt`（首次启动自动生成；也可用环境变量 `READWORLD_SYNC_TOKEN` 指定）

## 快速开始

需要 Python 3（仅使用标准库，已在 Python 3.11 验证）。

```bash
python3 app.py
```

启动后日志会输出监听地址、数据文件与令牌文件位置。首次启动会自动创建 `data/` 目录并生成同步令牌：

```bash
cat data/token.txt
```

### 环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `READWORLD_SYNC_HOST` | `0.0.0.0` | 监听地址 |
| `READWORLD_SYNC_PORT` | `8787` | 监听端口 |
| `READWORLD_SYNC_DATA` | `<本目录>/data` | 数据目录（`sync.db`、`token.txt`） |
| `READWORLD_SYNC_TOKEN` | 空 | 直接指定同步令牌；为空时读取或自动生成 `data/token.txt` |

## 后台运行（systemd 用户服务）

把下面的 `/path/to/readworld-sync` 换成实际目录，保存为 `~/.config/systemd/user/readworld-sync.service`：

```ini
[Unit]
Description=Read World sync service
After=network.target

[Service]
Type=simple
WorkingDirectory=/path/to/readworld-sync
ExecStart=/usr/bin/python3 app.py
Restart=on-failure
RestartSec=5
Environment=READWORLD_SYNC_HOST=0.0.0.0
Environment=READWORLD_SYNC_PORT=8787

[Install]
WantedBy=default.target
```

```bash
systemctl --user daemon-reload
systemctl --user enable --now readworld-sync.service
systemctl --user status readworld-sync.service
journalctl --user -u readworld-sync.service -f
```

如果希望服务开机即启动（无需用户登录），可再执行 `loginctl enable-linger $USER`。

> 服务零依赖，直接源码运行即可。如果习惯使用容器，用任意 Python 3 基础镜像打包 `app.py`，挂载 `data/` 目录并映射 `8787` 端口即可，无需额外依赖。

## 客户端配置

在 Read World Desktop 的设置页「跨设备同步」中填写：

- 服务地址：`http://<服务器地址>:8787`
- 同步令牌：`data/token.txt` 的内容（或 `READWORLD_SYNC_TOKEN` 的值）

## API

除 `/health` 外均需请求头 `Authorization: Bearer <token>`（或 `X-Sync-Token`）。

- `GET /health` → `{"ok":true,"service":"readworld-sync","rev":N}`
- `POST /api/sync/push`
  请求体：`{"changes":[...]}`，按顺序应用，每条变更分配一个全局递增的 `rev`（服务端到达顺序即冲突裁决顺序）
  - 分组：`{"kind":"group","uuid":"...","name":"...","sort_order":0,"is_default":0,"pinned":0,"use_proxy":0,"deleted":false}`
  - 订阅源：`{"kind":"feed","url":"...","group_key":"分组 uuid 或 null","title":"...","site_url":"...","description":"...","notify":1,"use_proxy":0,"sort_order":0,"deleted":false}`
  - 已读 / 收藏：`{"kind":"read"|"star","feed_url":"...","guid":"...","value":0|1}`
  - 删除订阅源时，服务端会同时清空该订阅源的已读 / 收藏状态
- `POST /api/sync/pull`
  请求体：`{"since":游标,"limit":2000}` → `{"ok":true,"rev":N,"items":[...],"next_since":M,"has_more":false}`

## 客户端同步模型

- 订阅源以 `url` 为稳定键，分组以 `uuid`（默认分组固定为 `default`）为稳定键，文章状态以 `(订阅源 url, guid)` 为稳定键，与各端本地自增 id 无关。
- 状态字段独立记录 `rev`（已读与收藏互不覆盖）。冲突按服务端到达顺序，最后写入生效。
- 客户端对尚未抓到的文章会把状态缓存在本地镜像表，之后刷新 / 导入抓到同一 `guid` 时自动套用。
- 新设备首次同步只拉取；已有本地数据的设备首次同步会先上传本地快照（分组 / 订阅源 / 已读收藏）。

## 数据与备份

- 数据全部位于 `data/` 目录，备份时直接备份该目录即可。
- 建议先用 `sqlite3 data/sync.db ".backup backup.db"`，或停止服务后再拷贝。
- `data/` 与日志文件已加入 `.gitignore`，不会进入仓库。

## 安全提示

服务本身使用 Bearer 令牌鉴权，通信为明文 HTTP，建议仅在内网或 Tailscale 等私有网络中使用。如需公网访问，请在前面加一层 HTTPS 反向代理。
