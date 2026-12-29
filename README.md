# LLM API Pool 说明

把多个 LLM API 来源（DeepSeek 网页账号池 / DeepSeek 官方 API / MobileWork 本地代理 /
任意第三方 OpenAI 兼容端点）聚合成**一个** OpenAI 兼容本地接口，支持按优先级排序、
故障自动熔断降级（auto 模式）与指定通道（manual 模式）。

## 快速开始

```bash
# 安装依赖
pip install -r requirements.txt

# 准备配置（默认放用户目录，删掉/重新 clone 项目目录不会丢）
# Windows: %APPDATA%\llm-api-pool\config.json
# Linux/Mac: ~/.config/llm-api-pool/config.json
if not exist "%APPDATA%\llm-api-pool" mkdir "%APPDATA%\llm-api-pool"
copy config.example.json "%APPDATA%\llm-api-pool\config.json"
# 编辑这个文件：
#   - channels[0]（web）：填 DeepSeek 账号（mobile/password/device_id/token）
#   - channels[1]（official）：填官方 API key
#   - channels[2]（mobilework）：确认 MobileWork 端口文件路径
# 按需增删通道、调整 priority（1 最高）

# 启动
start.bat          # Windows 后台启动
python app.py      # 前台启动
```

## 配置文件位置

配置默认放在用户目录，不在项目里，因此 `git pull`、删目录重新 clone 都不会冲掉密钥和模型配置：

- Windows：`%APPDATA%\llm-api-pool\config.json`
- Linux/Mac：`$XDG_CONFIG_HOME/llm-api-pool/config.json`（未设则 `~/.config/llm-api-pool/config.json`）
- 便携部署：设 `LLM_POOL_CONFIG_HOME` 改整个目录，或设 `LLM_POOL_CONFIG` 直接指定单个文件（优先级最高）

老版本放在项目根目录的 `config.json` 会在首次启动时**复制**到用户目录，原文件保留不删；
用户目录已有配置时绝不覆盖。管理页保存、网关封禁回写都写用户目录那份。

运行时日志也在同一个用户目录：`%APPDATA%\llm-api-pool\logs`（Linux/Mac 对应
`~/.config/llm-api-pool/logs`），`LLM_POOL_LOGS_DIR` 可单独覆盖。token 账本、
请求历史、诊断日志都放这里，**软件更新、删掉项目目录重建都不会丢统计**。
旧项目 `logs/` 首次启动时复制过去、之后按时间戳补齐增量，确认无误后可手动删。

访问日志默认关闭（`--no-access-log`）：旧的 `pool.log` 只有轮询噪音，业务请求明细看
管理页「请求历史」即可；应用日志写 `pool.err.log`。旧 `pool.log` 会在托盘下次重启时自动清理。

## 客户端接入

| 配置项 | 值 |
|---|---|
| Base URL | `http://127.0.0.1:8090/v1` |
| API Key | config.json 里的任意一个 `keys` |
| Model | `auto-router`（虚拟自动）/`deepseek-chat@web` 等资源池模型/mobilework 的 `auto` 等 |

### Claude Code（Anthropic Messages 协议）

中转也提供 `/v1/messages` 兼容入口：把 Anthropic 请求翻译成 OpenAI 格式后走**同一套**
通道池/资源池/虚拟模型（auto-router）/熔断/统计，所以资源池里的模型、额度、请求历史都在管理页可见。

```bash
# Windows PowerShell / cmd
set ANTHROPIC_BASE_URL=http://127.0.0.1:8090
set ANTHROPIC_API_KEY=<config.json 里的任意一个 keys>
claude
```

```bash
# macOS / Linux
export ANTHROPIC_BASE_URL=http://127.0.0.1:8090
export ANTHROPIC_API_KEY=<config.json 里的任意一个 keys>
claude
```

注意：
- `ANTHROPIC_BASE_URL` 填**根地址**，不要带 `/v1`（Claude Code 自己拼 `/v1/messages`）。
- 模型名不用改：`claude-sonnet-4-5` 这类名字会按管理页「基础设置 → Anthropic 兼容」里的
  映射落到本池模型；没配映射时默认落到 `auto-router`（资源池第一个可用模型）。
  想固定某个模型可以 `set ANTHROPIC_MODEL=auto-router`（或资源池模型名）。
- 支持 `stream: true`（Claude Code 固定用）、`tools` / `tool_use` / `tool_result` 多轮工具调用、
  图片输入、`count_tokens`（本地粗估）。响应头 `X-Bridge-Resolved-Model` 会标明实际落点。

**auto 模式**（默认）：请求里的 model 会被路由到「支持该模型的通道里优先级最高的可用通道」；
连续失败达 `fail_threshold` 次自动熔断，冷却期过后自动恢复并参与路由。

**手动指定通道**：在请求体里加 `"pool_channel": "official"`（通道 id）即可强制走某通道，
常用于验证某个上游。**指定通道绕过了熔断判断**（与 auto 模式不同）：即使该通道当前
处于熔断 OPEN 状态也会直连尝试，便于运维在冷却期内主动探测通道是否恢复。

**模型 = 模型名 + 供应商**：同一模型名由不同供应商提供时视为各自独立的模型，
`/v1/models` 列出 `模型名@供应商` 形式的 ID（如 `deepseek-chat@web`、`deepseek-chat@official`），
每条都带 `channel` 字段标明来源。资源池非空时是严格白名单——**只有登记过的模型才对外服务**，
池外模型返回 400 `unavailable_model`；接入客户端用到的模型（如 work_agent 的 `auto`）
都要在管理页加入资源池。`@供应商` 后缀与 `pool_channel` 同语义：绕过熔断、直达指定
供应商、失败不降级；写错或未登记会返回 400 而非静默走错通道。

**虚拟自动模型 `auto-router`**：不属于任何供应商，是服务端提供的逻辑模型。选中它后，
服务端按 `auto_router.strategy` 从资源池挑真实模型，候选失败自动熔断轮换到下一个。
策略可配：`priority`（默认，按池内顺序）、`round_robin`（轮流选）、`best`（成功率/延迟优先）、
`random`（随机起点）、`dynamic`（动态分层选路）。候选模型可留空（=资源池全部模型），也可在管理页显式配置。

**动态排序**：基础设置里开启后，选路不再固定按池内顺序，而是按「硬门槛 → 请求模态匹配 →
优先模型 → 健康度档 → 响应耗时档」分层挑候选，同档保持手工顺序。指标取最近 30 分钟滚动样本，
领先不足 20% 不换位，重排有冷却，安静时段冻结；没样本的新模型进「观察档」轮流获得机会。
顺序只在内存里算、不改写手工配置，关掉立即回到手工顺序。管理页资源池选「动态调整（运行时）」
即可看到同一算法算出的顺序与档位。

**优先模型**：在动态排序配置卡里填 `模型` 或 `模型@供应商`（逗号分隔，例如
`MiniMax-M3@minimax`）。只要供应商在线、模型在架、能力满足，命中名单的模型直接排最前，
不再比健康度和响应速度——适合买了套餐想优先用完的模型。名单独立于动态开关，关闭动态排序也生效；
同一会话钉住的不是优先模型时会让位给优先模型。最近请求里会写明是否触发了优先置顶。
`/v1/models` 中它带 `virtual: true`、`channel: null`；应答头 `X-Bridge-Resolved-Model`
标明实际使用的 `真实模型@供应商`。虚拟模型不能和真实模型重名，也不能同时指定
`pool_channel`（要固定供应商请直接用 `模型@供应商`）。

资源池条目用 `capabilities` 标能力：`text`（文本）/ `image`（图形）/ `audio`（音频）/
`video`（视频），可有多个；管理页以「文本 / 图形 / 音频 / 视频」小标签展示。
`auto-router` 会按请求里实际出现的模态跳过不具备该能力的模型；显式请求缺少能力的
模型会直接返回 `modality_not_supported`，不再把上游英文报错透给用户。

能力标签的**依据**是极小实测请求，且不只看 HTTP 200：先发一条纯文本基线取
`prompt_tokens`，再发带该模态的请求；只有 token 用量明显增加才算「真处理了」。
这能识破 MiniMax 那种「静默忽略 `input_audio` 却返回 200」的假阳性。
图片先试内联 data URI，被拒再试公开 PNG URL；样本必须是合法有内容的图片
（1x1 透明图会被 MiniMax 以 400 拒绝，不能当成「不支持内联」的证据）。只有
两种形态都试过且仅 URL 成功才记 `image_data_uri:false`，之后带 data URI 图片的
请求不会再派给这种模型。上游不给 usage
时才退化为「接受即算」。`/models` 清单没有能力字段，所以未实测的能力不标。
这个请求**只在模型首次加入资源池时发一次**，结果按「模型 + 供应商」缓存；
「重测能力」才重发，`立即检测模型` 不会发。探测结果立即写回配置，刷新不丢。
web 通道有风控，跳过探测只标文本；视频暂无可靠最小样本，仍由 `config.json`
显式声明。旧 `multimodal:true/false` 配置会自动迁移成 `["text","image"]` / `["text"]`。

**供应商不可达 = 其下模型同步停用**：除被动熔断外，后台还会按 `health_check.interval`
定时对每个供应商做轻量可达性探测（TCP / 本地端口，不打对话接口、不产生费用）。
连续失败 `fail_threshold` 次判定不可达，其下模型立刻从 `/v1/models` 和路由白名单中移除；
连续成功 `ok_threshold` 次自动恢复（并清掉旧熔断）。配置里停用的供应商同样处理。
管理页总览有「立即检测供应商」按钮可手工触发。供应商同样显示**健康度**（可达性探测
存活 / 总次数）和**响应时长**（真实调用平均耗时，无样本时用连接探测耗时），口径与模型侧一致。
显式请求 `模型@不可达供应商` 返回 503 `channel_unavailable`。`auto_disable: false`
可改为只记录不拦截。

**模型级可用性**：供应商可达 ≠ 模型还在。后台按 `model_health.interval` 定期复用
上游 `/models` 清单核对池内模型是否仍存在，并按 (模型, 供应商) 累计真实调用成功率。
权威清单（`source=upstream`）确认下架的模型默认从 `/v1/models` 和路由中移除；
成功率低于阈值默认只告警（样本不足不判定）。清单核对与统计都不产生 token 费用。
极小探测（真发 `max_tokens=1` 的 chat）默认关闭，且永不探测 web 风控通道。
开启极小探测后，**即使模型在权威清单里，只要没有真实调用样本也会真探一次**；
探失败判为「探测失败」并拦掉，避免「清单在、上游无可用提供商」时显示正常却调不通。
真实调用返回 `This model is not ready.` / 「模型未就绪」时判为「模型未就绪」，**硬拦截**
（含动态选路沉底），失败不进健康度与成功率分母；模型加载完成后下一次成功调用或探测成功
即自动解除。真实调用样本超过 10 分钟后不再屏蔽极小探测，避免「之前能用、后来离线」被
历史成功率钉死。管理页「基础设置」和「资源池」都有「立即检测模型」按钮，手工检测会强制重探。
每个模型显示**健康度**（探测存活次数 / 探测总次数：真实调用、清单核对、极小探测各算一次）
和**响应时长**（真实调用平均耗时，无样本且开启探测时用极小探测耗时）；两个指标都是本进程
累计，重启后从零开始。

**安静时段**：`config.quiet_hours.ranges`（如 `["23:00-07:00"]`，支持跨天、多区间）内，
供应商可达性探测、模型清单核对与极小探测**整轮跳过**——不发请求、不改状态、不累计
健康度与响应时长；真实客户端调用照常计入。在管理页「基础设置」设置，保存后立即生效，
总览卡片会显示当前是否在安静时段。格式非法的时段会拒绝保存。

**一键重置统计**：总览「重置统计」按钮（带确认）清空全部真实调用统计、模型健康度、
供应商探测统计与最近请求记录；熔断、风控冷却、会话亲和、能力标签保留，各有独立入口。

**最近请求**：记录镜像到 `logs/recent_requests.json`，重启服务后自动续上（最多 200 条）。
落盘文件只在重启后生效；之前版本的旧记录没有落过盘，无法找回。

> 关于速度/质量观测：管理页的「平均延迟 / 成功率」来自**真实调用**统计，`best` 策略也用它
> 排序；可达性检测另记录 `探测耗时`（连接响应速度）。本服务**不会主动打对话接口**
> 做模型质量探测（会产生费用并可能触发风控），所以模型回答质量目前只靠真实调用反馈。

> 说明：同一客户端 + 同一模型的后续请求会被「会话亲和」短暂钉在首次成功的通道上。
> 因此当优先级 1 的通道故障时，同一会话的后续请求会直接复用降级到的通道，而不会
> 每轮都先去撞故障通道——这是刻意的，避免重复浪费；故障通道仍会按熔断规则累积失败
> 计数，别的会话/模型仍会触发它的熔断与恢复。

## 通道配置（config.json > channels）

| 字段 | 说明 |
|---|---|
| `id` | 通道唯一 id（pool_channel 指定用） |
| `kind` | `web` / `official` / `mobilework` / `zhanlu_kilo`（本地 Kilo CLI 桥接）/ `zhanlu`（上游标准 API 直连） |
| `priority` | 数字，1 最高优先级 |
| `name` | 展示名 |

- **web**：`account`（mobile/password/device_id/token）+ `guard`（风控节流参数）。
- **official**：`api_key`/`base_url`/`timeout`。标准 OpenAI 格式，支持 function calling。
- **mobilework**：`port_file`（MobileWork 动态端口文件）、`models`（模型映射表，内置
  `auto`/`coding`/`dsv4.1-flash` 默认值）、`timeout`。
- **zhanlu_kilo**（本地 Kilo CLI 桥接，`kind="zhanlu_kilo"`）：`zl_path` / `agent` / `variant` /
  `models`（短名 -> `moma/xxx`）、`long_task_timeout` / `auto_abort_stale` /
  `dedupe_replay` / `silent_keepalive_sec` / `progress_as_content` / `typewriter_cps`。
  对外模型名为 `模型名@zhanlu-kilo`（通道 id 为 `zhanlu-kilo`）；
  `variant=none` 表示不启用模型变体（用默认参数）。
- **zhanlu**（上游标准 API 直连，`kind="zhanlu"`）：用本机登录凭据自签 DPoP 直连
  `aigateway` 的 `/v1/chat/completions`，`gateway` 留空用默认地址、`models`（短名 ->
  `moma/xxx`）。对外模型名为 `模型名@zhanlu`（通道 id 为 `zhanlu`）。
  与官方客户端/`zhanlu-kilo` 互斥（refreshToken 轮换会互踢），只作为主用通道。
  风险：自签 DPoP 可能违反服务条款，有封号风险。
- `web` / `mobilework` / `zhanlu_kilo` / `zhanlu` 是内置通道：可改名、可启停，不可删除或改类型。

## 配置管理页面

浏览器打开 `http://127.0.0.1:8090/admin`（默认账号 `admin` / `admin`，登录后可在配置页修改），五个页签：

- **总览**：统计卡片（总请求 / 成功率 / tokens / 运行时长 / 可用供应商 / 可达性监测）、
  资源池表、供应商状态表（对外可用 / 熔断 / 可达性检测时间与耗时 / 成功率 / 延迟 /
  最近错误）、最近请求表（含「来源程序」列：本机调用显示进程名，外部调用显示 IP；
  `auto-router` 请求另显示「模态」与「跳过原因」，解释实际落到哪个模型），
  操作按钮（清风控冷却 / 复位熔断 / 清会话亲和 / 立即检测供应商）。
- **基础设置**：auto-router、供应商可达性监测、模型级可用性开关，以及「保存全部配置 / 重新载入」。
- **供应商**：可**动态向池子添加 LLM API 接口**——新增 / 删除 / 编辑 / 排序
  `web`（DeepSeek 网页账号）、`official`（OpenAI 兼容 API Key）、`mobilework`
  （本地代理）通道；配置页点「保存全部配置」即校验、写盘并**热生效**（无需重启）。
  敏感字段留空 = 沿用当前值（不改动已存的 api_key / password / token / device_id）；
  短密钥全掩、长密钥保留前 6 后 4。
- **资源池**：登记对外模型与其供应商，显示实测能力标签、健康状态、健康度和响应耗时。
  除拖动 / ▲▼ 手动排序外，还可一键按「图形能力优先」（有 image 能力的在前）或
  「响应快优先」（真实调用平均耗时升序，无数据排末尾）重排；排序会改池内顺序，
  点「保存全部配置」后才生效，手动拖动会切回手动顺序。
  另可选「动态调整（运行时）」查看按健康度/耗时分层算出的顺序（不改写配置，需先开启动态排序）。
  每行「测上下文」或上方「一键实测上下文」会用极小请求触发上游报错，从报错里取真实窗口；
  结果写回配置并在 `/v1/models` 优先上报。MobileWork 已验证能测出 `dsv4.1-flash` 的 389120；
  MiniMax / DeepSeek 等只报 `max_tokens` 上限、不报 `context`，会明确显示「未测出」，
  绝不拿上限或手写表冒充实测值。
- **日志**：彩色实时日志，3 秒自动刷新。

> 注意：`host` / `port` 变更需要重启服务（页面会有提示）；其余配置保存后立即生效。
> 保存配置触发的热重载**不会清零**总览的当次计数、熔断状态与会话亲和——只有服务重启才清零；
> 「历史累计 token」本就落盘、两种情况下都保留。
> 访问范围由 `listen_networks` 控制（默认 `127.0.0.1/32`、`::1/128`、`100.64.0.0/28`，
> 即本机 + Tailscale 网段），白名单外一律 404。管理页所有 API 需要登录；未登录会弹登录框。
> **改 host / 网段必须先停托盘和服务再写 config.json**，否则托盘退出时会用旧配置回滚。

## 熔断与降级策略

- 通道级故障（连接失败/超时/5xx/401/403/风控）→ 计入熔断并切换到下一可用通道。
- 请求本身问题（4xx 非鉴权）→ 直接回给客户端，不浪费通道。
- 模型软失败（空响应、工具格式异常）→ 通道内自动重试，仍失败可切换但不熔断。
- 熔断器：连续失败 `fail_threshold` 次 → open，冷却 `cooldown` 秒 → 半开放行
  `half_open_probes` 个探测请求，成功即恢复。
- 会话亲和：同一客户端 + 同一模型在 `affinity_window` 秒内钉在同一通道（避免多轮
  工具调用弹跳）；通道故障时仍按池子规则降级。
- `auto-router` 的会话亲和单独配置（`auto_router.affinity_window`，默认 10 分钟）：
  钉住的是「真实模型 + 供应商」，同一会话连续对话不会因动态排序换模型；只有该组合
  下架/熔断/模态不匹配，或优先模型可用而钉住的不是它时才换，换成功后重新钉住。
  普通模型的 15 秒亲和不受影响。
- 主动可达性：定时探测不可达的供应商，其下模型同步从 `/v1/models` 与路由中移除，
  恢复后自动上线（带连续成功/失败迟滞，避免抖动）。

## 端点

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/chat/completions` | 对话补全（支持 stream / tools / 图片） |
| POST | `/v1/messages` | Anthropic Messages 兼容入口（Claude Code；同链路走通道池） |
| POST | `/v1/messages/count_tokens` | Claude Code 统计 token（本地粗估，不调上游） |
| GET | `/v1/models` | 模型列表（资源池非空时只列池内启用的模型；带 `anthropic-version` 头返回 Anthropic 形态） |
| GET | `/v1/status` | 通道/熔断/统计（需鉴权） |
| GET | `/healthz` | 健康检查（免鉴权） |
| GET | `/admin` | 管理面板（白名单网段 + 登录） |
| POST | `/admin/api/login` | 管理页登录（admin/admin） |
| POST | `/admin/api/logout` | 退出登录 |
| GET | `/admin/api/session` | 当前登录状态 |
| PUT | `/admin/api/config` | 保存配置（校验 + 密钥合并 + 原子写 + 热生效） |
| GET | `/admin/api/overview` | 总览：统计 / 通道状态 / 熔断 / 最近请求 |
| GET | `/admin/api/status` | 通道实时状态（脱敏） |
| GET | `/admin/api/logs` | 实时日志 |
| POST | `/admin/api/logs/clear` | 清空页面日志缓冲（不动磁盘日志） |
| POST | `/admin/api/channels/{cid}/models/probe` | 探测某通道的模型列表（只读） |
| POST | `/admin/api/health/check` | 手工检测供应商可达性（body 可选 `{"cid": "..."}`） |
| POST | `/admin/api/model-health/check` | 手工检测模型可用性（body 可选 `{"models":[...]}`） |
| POST | `/admin/api/model-pool/capabilities` | 一次性能力探测（body `{"model","cid","force","persist"}`） |
| POST | `/admin/api/guard/clear` | 清除 web 通道风控冷却 |
| POST | `/admin/api/breaker/reset` | 复位熔断器 |
| POST | `/admin/api/affinity/clear` | 清空会话亲和缓存 |

## 目录结构

```
llm-api-pool/
  app/
    app.py            # 装配入口
    base.py           # Adapter 基类 + 错误分类
    common.py         # 日志缓冲/会话亲和/SSE/token 估算
    pool.py           # 通道池：优先级+熔断+降级+亲和
    factory.py        # 按配置构建通道
    routes.py         # OpenAI 兼容路由
    admin_routes.py   # 管理端点
    config_editor.py  # 配置校验/密钥合并/原子写/内置通道保护
    health_monitor.py # 供应商可达性定时/手工检测 + 迟滞判定
    model_health.py   # 模型级可用性：清单核对 + 真实成功率 + 可选极小探测
    dynamic_rank.py   # 动态选路排序（五层分档 + 优先模型，运行时视图不写盘）
    quiet_gate.py     # 安静时段判据（跨天/多区间/坏配置按未启用）
    model_probe.py    # 模型自动探测（按供应商：probe_zhanlu_kilo / probe_zhanlu_direct）
    capability_probe.py # 首次加入资源池时一次性能力探测（带缓存）
    adapters/
      web.py          # DeepSeek 网页桥接（PoW/SSE/工具/风控）
      official.py     # 官方 DeepSeek API
      mobilework.py   # MobileWork 本地代理
      zhanlu.py       # 湛卢上游标准 API 直连（DPoP，kind=zhanlu）
      zhanlu_kilo.py  # 湛卢本地 Kilo CLI 桥接（zl serve，kind=zhanlu_kilo）
    zhanlu_auth.py    # 直连鉴权：本机凭据解密 + DPoP 自签 + refreshToken 轮换
    zhanlu_kilo_sessions.py  # Kilo 活跃会话登记 / 重复请求识别
    zhanlu_kilo_progress.py  # Kilo 长任务进度读取（zhanlu.db 只读）
    web_proto/        # wasm + tokenizer（web 通道依赖）
    ui/admin.html     # 管理面板
  config.example.json
  requirements.txt
  start.bat
```

## 待办 / 已知限制

- 流式中途断流：已记录指标，不自动切换（避免误判）；可手动改成半开切换。
- 公网部署请务必配置强 `keys`，把 `listen_networks` 收紧到实际网段，并修改管理页默认密码；
  `public_prefixes` 现为兼容字段，访问控制以 `listen_networks` 为准。
- 多 agent 并发：同步适配器调用已放进线程池，不会阻塞事件循环；web 节流排队上限由
  `guard.max_queue_wait` 控制（默认 30 秒）。`keys` 支持多个，但权限相同、无独立统计。
