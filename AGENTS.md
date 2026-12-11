# AGENTS.md

`trader-bot` 是币安 U 本位永续合约的实时信号机器人（Go 1.26+，PostgreSQL / TimescaleDB）。当前处于 P1 阶段：**仅做行情接入、指标计算、规则评估、多渠道推送与数据落库，不下单、无 Web 后台**（Telegram 仅提供监控币种管理面板）。

在修改核心行为或配置语义前，先对照阅读：
- [README.md](README.md) — 完整功能说明、配置项与部署手册
- [docs/superpowers/decisions/2026-10-30-p1-rulings.md](docs/superpowers/decisions/2026-10-30-p1-rulings.md) — P1 关键设计取舍（R1–R23、D1–D9）
- [internal/storage/README.md](internal/storage/README.md) — 存储层与 TimescaleDB 集成测试说明

---

## 常用命令

```sh
# 静态检查与单元测试（含离线 E2E，不访问外网；务必带 -race）
go vet ./...
go test -race ./...

# 编译二进制（distroless 容器使用静态编译）
go build ./cmd/traderbot
CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o bin/traderbot ./cmd/traderbot

# 本地冒烟运行（-no-db 为隐藏参数，丢弃全部落库数据）
go run ./cmd/traderbot -config configs/config.yaml -http :8080 -no-db

# 预览自动选币排名（仅调用币安公开 REST，不启动机器人）
go run ./cmd/traderbot -config configs/config.yaml -rank

# 容器健康检查探针（GET /healthz 返回 200 时退出码 0）
go run ./cmd/traderbot -healthcheck -http :8080
```

### 存储层集成测试（`//go:build integration`）

未设置 `TEST_DATABASE_URL` 时自动跳过。修改 SQL 迁移或 `internal/storage` 后，需用真实 TimescaleDB（镜像固定为 `timescale/timescaledb:2.17.2-pg16`）验证，**不要**设置 `TB_SKIP_TIMESCALE`：

```sh
TEST_DATABASE_URL='postgres://postgres:pg@localhost:5433/postgres?sslmode=disable' \
  go test -race -count=1 -tags integration ./internal/storage/...
```

仅在无 Timescale 扩展的普通 PostgreSQL 上调试时，可加 `TB_SKIP_TIMESCALE=1`（仅 `internal/storage/testmain_integration_test.go` 读取，生产代码永远执行完整迁移）。

---

## 架构与数据流

### 主行情与信号链路

```text
binance.Stream (kline_1m, markPrice@1s, forceOrder)
binance.PollContract (5m 轮询 OI, global/top L/S ratio)
        │
        ▼ events (chan market.Event)
     fanOut (cmd/traderbot/main.go)
     ├──▶ health.Monitor.OnEvent
     ├──▶ engine.Router (永不丢数据，背压计数)
     │       └── per-symbol engine.Worker (单 goroutine 独占状态)
     │             ├── market.Aggregator (1m → 5m/15m/1h/4h/1d)
     │             ├── indicator.Indicator (共享实例，仅消费已收盘 K 线)
     │             ├── rule.Eval (Kleene 三值逻辑) + sequence (setup 两阶段)
     │             └── signal.Gate (边沿触发 + 冷却)
     │                     │
     │                     ▼ signals (含 suppressed=cooldown|stale)
     │               signal.Batcher (免打扰 quiet / 合并窗口 / 同规则同币种折叠 ×N / 令牌桶 rate)
     │                     ├── record(every signal) ──▶ storage.Writer
     │                     └── notify.Dispatcher (每渠道独立 goroutine、重试3次、单跳 fallback、渠道自检)
     └──▶ storage.Writer (异步批量落库，永不阻塞行情；缓冲 1 万条满丢最旧)
```

### 控制面与配置热加载链路

- **双配置存储（`cmd/traderbot/main.go`）**：`raw`（磁盘原配置，`config.Watch` 写入）与 `store`（运行期配置，经 `reloadLoop` 与币安 `exchangeInfo` 校验并合并 `auto_symbols`）。
- **自动选币**：`autoLoop`（`cmd/traderbot/auto.go`）定时或随配置变更调用 `universe.Select`，通过 `autoCh` 交给 `reloadLoop` 合并发布，不会修改 `config.yaml`，也不会移除手动币种。
- **Telegram 币种管理**：`tgadmin.Bot` → `symbolAdmin`（`cmd/traderbot/admin.go`）→ `config.EditSymbols` 原子回写 `config.yaml` 的 `symbols` 行 → 走正常 `config.Watch` 热加载闭环，**配置文件始终是唯一事实来源**。
- **HTTP 观测端点**：`/healthz`、`/metrics`（`internal/health` 独立 Prometheus Registry）、`/status`（`cmd/traderbot/status.go` 只读 JSON）。

---

## 包职责速查

| 包 | 职责与边界 |
|---|---|
| `cmd/traderbot` | 进程编排与依赖注入（`main.go`）、`auto_symbols` 调度与 `-rank`（`auto.go`）、Telegram 管理后端（`admin.go`）、`/status` 接口（`status.go`）、离线 E2E/热加载/预热测试 |
| `internal/clock` | `Clock` 接口（`Real`、`Fake`），统一封装时间获取与定时器 |
| `internal/market` | 行情领域类型（`Interval`、`Kline`、5 种 `Event`）及 1m→高周期 `Aggregator` |
| `internal/exchange/binance` | 权重令牌桶 `REST` 客户端（默认 1200/min、429/418 全局暂停、`X-MBX-USED-WEIGHT-1M` 同步，含 `OpenInterestHist` 5m 历史拉取）与分片组合流 `Stream`（23h 主动轮换、REST 缺口补数与 `Seed`） |
| `internal/indicator` | 增量技术指标（遵循 TradingView/Wilder 初始化约定，SMA 作 EMA 种子），`Update` 忽略未收盘 K 线，注册表在 `indicator.go` |
| `internal/rule` | YAML 条件树解析（`all`/`any`/`not`、比较符、`cross_up`/`cross_down`、`@周期`、合约时长窗口 `5m`..`30d`）、Kleene 三值求值 `Eval`、`Describe`、`Format` |
| `internal/config` | 严格 YAML 加载（`KnownFields(true)`）、`${VAR}` 展开、唯一配置校验入口 `Validate`、`Store` 快照与订阅、`Watch`（目录级 fsnotify + 300ms 防抖）、保注释行级改写 `EditSymbols` |
| `internal/engine` | `Router`（按币种管理 `Worker` 生命周期，预热在 worker goroutine 内执行）与 `Worker`（独占聚合器/指标/最近 500 根历史/合约数据/两阶段 `seqState`/ATR `targets`/重载冷周期处理） |
| `internal/signal` | `Gate`（线程安全边沿与冷却状态机、`Prime`、`ResetEdge`、`ForgetRuleSymbol`）与 `Batcher`（合并窗口、折叠、限速、免打扰、全量记录） |
| `internal/notify` | 7 种渠道实现（telegram/discord/webhook/wecom/dingtalk/feishu/email）、消息格式化 `FormatIn`、`Dispatcher`、敏感信息脱敏（`httpsend.go`） |
| `internal/storage` | `//go:embed` SQL 迁移、`pgxpool` `Store`、非阻塞异步批量 `Writer`（10k 上限、`FailingSince` 追踪） |
| `internal/health` | 与业务完全解耦的健康监控，仅接收 `OnEvent`/`OnConn`/`SetSymbols`；提供按标题 10m 限频的 `Alert`、`/healthz` 与 `/metrics` |
| `internal/universe` | `auto_symbols` 候选过滤（仅 `COIN` 标的，排除稳定币/黄金代币/手动币种/`exclude`）、24h 粗筛、日线打分与 `keep_rank` 防抖 |
| `internal/tgadmin` | Telegram `getUpdates` 长轮询管理面板与命令解析，通过 `Backend` 接口与配置/运行态解耦 |

---

## 关键不变量与防踩坑指南

修改代码时必须遵守以下约束：

### 1. 时间与确定性测试
- 业务逻辑一律通过注入的 `clock.Clock` 获取时间与定时（`Now()` / `After()`），禁止直接使用 `time.Now()` / `time.After()`。
- 例外仅限真实网络/进程保护超时（如 `notify.sendTimeout`、`notify.drainTimeout`、`retryStartup`、`adminApplyWait`、`tgadmin` 轮询）。
- `internal/config/validate.go` 通过 `_ "time/tzdata"` 内嵌时区库，以保证 `gcr.io/distroless/static:nonroot` 镜像无系统 tzdata 时仍能解析 `notify.tz` 和 `quiet_hours.tz`，勿删。

### 2. 背压、丢弃与全量落库语义
- **行情主链路不丢数据**：`fanOut` → `engine.Router` → `engine.Worker` 阻塞等待并累加背压指标，绝不静默丢弃行情。
- **落库与通知永不阻塞行情**：`storage.Writer`（上限 `maxBuffered = 10000`）和 `notify.Dispatcher`（每渠道队列默认 100）满时均**丢弃最旧消息**并计入 dropped 指标。
- **被抑制的信号必须落库**：`cooldown`、`stale`、`quiet`、`rate` 压下的信号都必须经 `Batcher.record` 写入 `signals` 表，仅不推送。

### 3. 指标、跨周期 `@` 与新增规则函数
- **长周期先更新**：`Worker.handle` 按 `slices.Backward(w.targets)` 从长周期到短周期聚合评估，保证同一分钟收盘（如 1h + 4h）时，短周期规则通过 `@4h` 读到刚收盘的高周期值。
- **不重绘约束**：`indicator.Indicator.Update` 必须忽略 `Closed == false`；带 `@周期` 的操作数即使在 `realtime` 规则中也只读该周期最近已收盘 K 线。
- **新增 K 线指标必须同步检查**：
  1. 在 `internal/indicator` 实现并在 `internal/indicator/indicator.go` 的 `registry` 注册。
  2. 若支持 `trigger: realtime` 未收盘估值（R3），还须同时加入 `internal/config/validate.go` 的 `realtimeFuncs` 并在 `internal/engine/metrics_ctx.go` 的 `values.provisional` 实现。
- **新增合约数据函数必须同步检查**：
  1. 在 `internal/rule/ast.go` 的 `contractSpec` 注册参数类型（`argNone` / `argCount` / `argWindow` / `argCountOrWindow`）；OI 时间窗口函数（如 `oi_ratio`、`oi_change_pct(窗口)`）使用 `Operand.Window` 而非 `Operand.Interval`，绝不污染 K 线 `Intervals`。
  2. 在 `internal/engine/metrics_ctx.go` 的 `contractSource`、`contract.apply`、`contract.get` 中接入数据源与求值；若需历史 OI 预热，同步更新 `Worker.setConfig` 与 `cmd/traderbot/main.go` 的 `oiWarmupBars`（经 `binance.REST.OpenInterestHist` 预热）。

### 4. 配置加载、校验与热加载边界
- `config.Parse` 开启 `KnownFields(true)`，拼错键名直接拒绝；所有配置合法性检查统一放在 `config.Validate`（或 `rawConfig.build`）。
- `${VAR}` 环境变量展开仅作用于 `database.dsn`、`channels.*.params`、`telegram_admin.allow`；**引用未设置的变量必须报错且只打印变量名，绝不打印值**。
- **热加载生效范围**：`symbols`、`auto_symbols`、`intervals`、`rules`（含 `enabled`）、`notify.*`。
- **需重启才生效**：`channels`、`database`、`binance`、`telegram_admin`。`reloadLoop` 校验新规则引用的渠道必须存在于启动时的 `running` 渠道集合中，否则拒绝整份配置。
- **热加载状态重置规则**：
  - 规则移除：调用 `gate.ForgetRuleSymbol(ruleID, symbol)`，严禁在单币种 worker 中调用跨币种的 `gate.Forget`（R14）。
  - 规则 `Interval` / `When` / `Setup` 变更：调用 `gate.ResetEdge`（**保留冷却**，防止改阈值绕过冷却）并清空 `seq` 待触发状态。
  - 新增周期：标记为 `cold`，异步拉历史预热；未拉到前丢弃首个不完整的聚合桶。
- `config.Watch` 监听配置文件**所在目录**并只响应 `Write|Create`（忽略 `Remove|Rename`），以兼容编辑器原子保存与 Docker 目录挂载（`deploy/docker-compose.yml` 亦刻意挂载 `configs/` 目录而非单文件）。

### 5. 币安接口与存储细节
- 币安 WS 默认地址必须包含 `/market` 路径（`wss://fstream.binance.com/market`）；组合流分片严格满足单 URL ≤ 4000 字节且单连接 ≤ 1024 streams。
- REST K 线权重按币安文档阶梯计算（`<100`→1、`<500`→2、`<=1000`→5、`>1000`→10）；收到 429/418 必须全局暂停该 `REST` 实例的所有调用方。
- SQL 迁移中 TimescaleDB 专用 DDL 必须包裹在 `-- timescale:begin` / `-- timescale:end` 注释块内。
- `WriteKlines` 批量 upsert 前必须先按 `(symbol, interval, open_time)` 去重（最后一条胜出），防止 PostgreSQL 单条 `ON CONFLICT DO UPDATE` 重复修改同一行报错。
- 重启预热仅通过 `unstored` 落库比 `LastKlineTime` 更新的已收盘 K 线，避免淹没写入队列或反复改写 TimescaleDB 已压缩块。

### 6. 安全与密钥卫生
- 禁止在错误、日志、系统告警中泄露 Token、Webhook URL、SMTP 密码或数据库 DSN：HTTP 通知统一走 `internal/notify/httpsend.go` 的 `postJSON` / `redactURLError` / `validateURL` / `requireParams`。
- `email` 渠道强制 SMTP 认证，且非 `465` 端口在服务端不支持 STARTTLS 时默认拒绝发送（除非本机回环地址或显式 `insecure: "true"`）。
- `configs/config.yaml` 与 `deploy/.env` 已在 `.gitignore` 中，绝不提交敏感凭据。

---

## 编码与提交规范

- **格式与行尾**：使用标准 `gofmt`；`.gitattributes` 强制 LF 行尾；日志统一使用 `log/slog`。
- **依赖克制**：优先使用 Go 标准库，新增第三方依赖前先核对 `go.mod` 与静态编译兼容性。
- **测试要求**：
  - 单元测试和 `cmd/traderbot` E2E 测试必须完全离线、可重复，通过 `clock.Fake`、`httptest.Server`、内存 `storage.Sink` 和录制数据（`testdata/`）驱动。
  - 新功能或 Bug 修复须补充对应测试并确保 `go test -race ./...` 通过。
- **提交信息**：采用英文 Conventional Commits，格式 `<type>(<scope>): <summary>`（如 `feat(rule): ...`、`fix(storage): ...`、`docs: ...`），scope 与包名或功能模块一致。
- **文档同步**：改动配置项、规则语法、HTTP 接口或运行行为时，同步更新 `README.md` 和 `configs/config.example.yaml`；若引入新的重要设计取舍，同步记录到 `docs/superpowers/decisions/`。
