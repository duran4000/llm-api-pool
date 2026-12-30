# LLM API Pool 开发文档

把多个 LLM API 来源（DeepSeek 网页账号池 / DeepSeek 官方 API / MobileWork
本地代理 / 未来任意 OpenAI 兼容端点）聚合成**一个** OpenAI 兼容本地接口，
支持按优先级排序、故障自动熔断降级（auto 模式）与指定通道（manual 模式）。

技术栈：Python 3.14 + FastAPI + uvicorn，无数据库（配置为 JSON 文件）。
面向本机 / 内网部署。

---

## 1. 快速开始

```bash
pip install -r requirements.txt        # fastapi / uvicorn / curl_cffi / wasmtime
copy config.example.json config.json   # 填通道凭据
```

启动方式（任选其一）：

| 方式 | 命令 / 操作 | 说明 |
|---|---|---|
| 托盘 | 双击 `启动托盘.bat` | 推荐。系统托盘字母 L 图标，右键菜单可开关机自启、重启/退出服务 |
| 前台 | `python -m uvicorn app:app --app-dir app --host 127.0.0.1 --port 8090 --no-access-log --no-proxy-headers --loop win_loop:accept_retry_loop` | 调试用 |
| 后台 | `start.bat` | 后台 + pid 防重，应用日志在 `logs\pool.err.log` |

健康检查：`curl http://127.0.0.1:8090/healthz`

---

## 2. 目录结构

```
llm-api-pool/
  app/
    app.py            # 装配入口：读配置->建池子->挂 FastAPI；apply_config() 热重载
    base.py           # Adapter 基类 + UpstreamError 错误分类
    common.py         # 日志缓冲 / token 估算 / 会话亲和 / SSE / 最近请求缓冲
    client_origin.py  # 来源进程识别：回环请求端口->PID->进程名（psutil，带缓存）
    pool.py           # ChannelPool：优先级+熔断+降级+亲和；_Breaker 熔断器
    factory.py        # 按 config.channels 构建 Adapter 实例
    routes.py         # OpenAI 兼容路由（/v1/*，/healthz）+ Anthropic /v1/messages 兼容入口
    anthropic_compat.py  # Anthropic <-> OpenAI 协议翻译（请求/响应/SSE），不碰选路
    win_loop.py       # Windows proactor 补丁：accept 瞬时失败不关监听 socket
    admin_routes.py   # 管理端点（仅本机，/admin*）
    config_editor.py  # 配置校验/密钥合并/原子写/脱敏
    quiet_gate.py     # 安静时段判据（跨天/多区间/坏配置按未启用）
    health_monitor.py # 供应商可达性监测（迟滞 + 探测次数/耗时统计）
    model_health.py   # 模型级可用性（清单核对/真实成功率/可选极小探测 + 滑动窗口样本）
    dynamic_rank.py   # 动态选路五层排序 + 优先模型（运行时视图，不写盘）
    adapters/
      web.py          # DeepSeek 网页桥接（PoW/SSE/工具/风控，依赖 web_proto 的 wasm）
      official.py     # DeepSeek 官方 API（标准 OpenAI 格式）
      mobilework.py   # MobileWork 本地代理（动态端口 + preflight 自适应）
    ui/admin.html     # 管理面板（六 tab：总览/最近请求/基础设置/供应商/资源池/日志）
    web_proto/        # sha3_wasm_bg.7b9ca65ddd.wasm（web 通道 PoW 求解，勿删）
  tests/
    test_pool_logic.py     # 池子逻辑（熔断/降级/亲和/半开）16 项
    test_config_editor.py  # 配置编辑器 22 项
  config.example.json  # 配置样例
  tray.py              # 系统托盘（ctypes Win32 + Pillow 渲染字母 L）
  启动托盘.bat         # 托盘启动脚本
  start.bat            # 无托盘后台启动
  docs/DEVNOTES.md     # 本文档
```

---

## 3. 核心概念

### 3.1 通道（Adapter）

每个通道 = 一个可用的 LLM API 来源，统一继承 `app/base.py::Adapter`：

| 方法 / 属性 | 说明 |
|---|---|
| `cid` | 通道唯一 id（用于熔断统计、亲和、pool_channel 指定） |
| `priority` | 优先级，**1 最高** |
| `kind` | 通道类型：`web` / `official` / `mobilework` |
| `supports_model(model)` | 该通道能否服务某模型（能力过滤） |
| `list_models()` | 该通道可提供的模型描述（供 /v1/models 聚合） |
| `chat(body, stream)` | 执行对话。非流式返回 `(响应dict, model, usage)`；流式返回 `(迭代器, model, usage)`。失败抛 `UpstreamError` |
| `record(ok, ...)` | 记录成功/失败统计 |

**流式 token 统计**：客户端常不发 `stream_options`，OpenAI 兼容上游默认就不返回
usage 帧（trae-cn 就是这种情况）。路由层遇到流式请求且客户端未显式设置
`stream_options` 时，向上游注入 `{"include_usage": true}` 并解析结束帧；上游仍
不给时，用请求 messages/tools 与回复 delta 做本地估算，最近请求里带
`tokens_estimated=true`，管理页 token 数字前显示 `≈` 区分实测与估算。

**「本次」与「历史累计」两套口径（2026-12-04 立，2026-12-13 修口径）**：
adapter 的 `_stats` 纯内存，只看「本进程运行时」。早期 `apply_config` 无条件重建
pool 会把当次计数一起清零，导致每保存一次配置总览数字就归零重算——不符合
「仅冷启动清零」的预期。现由 `ChannelPool.carry_over()` 在重建后按 cid 迁回
adapter 统计、熔断状态、会话亲和（只迁仍存在且启用的通道，被删通道状态丢弃；
阈值/冷却取新配置）。因此：
- **热重载不清零**当次计数（调用数/成功率/延迟/token/最近错误）、熔断、亲和；
- **进程冷启动才清零**这些运行时状态。
回归 `tests/test_hot_reload_carry.py`（17 PASS）。
新增 `app/token_ledger.py`
落盘账本 `logs/token_ledger.json`，只累计 token（不碰成功率/延迟等其他统计）：
- 账本挂在 `app.state.token_ledger`，**不在** `build_channel_pool` 里重建，
  所以热重载不清零；进程重启从文件续上。
- 累加点在 `routes.py:_log_recent()`，仅成功且有 token 时入账；估算 token
  单列 `estimated_*` 便于标注口径，坏文件按 0 起算，写盘失败不影响请求。
- `/admin/api/overview` 返回 `token_history`，前端 Token 卡片同时显示
  「本次 X · 累计 Y」；`POST /admin/api/stats/reset` 同时清账本。
- 回归 `tests/test_token_ledger.py`（13 PASS）；全套 15/15 测试文件通过。
| `health()` | 轻量健康检查（管理页/healthz 用） |

**关键设计：熔断是池级逻辑，适配器只负责请求转换与错误分类。**
适配器抛出的 `UpstreamError` 必须携带 `kind`，池子据此决定降级策略。

### 3.2 错误分类（base.py）

| kind | 含义 | 池子动作 |
|---|---|---|
| `upstream_unavailable` | 连不上/DNS/超时/5xx/401/403 | 熔断 + 切下一通道 |
| `upstream_rejected` | 4xx（除 401/403），请求本身问题 | 不熔断、不切换，直接回客户端 |
| `risk_cooldown` | 账号风控/配额受限 | 熔断 + 冷却通道 + 切下一通道 |
| `soft_error` | 模型软失败（空响应/格式异常） | 不熔断，可切下一通道 |

> 注意：`upstream_rejected`（请求本身问题）切通道无意义，**直接回 400**，
> 不浪费其它通道。`estimated 163712 > safe 161840` 这类 preflight 超限就是
> `upstream_rejected` 的真实案例（见 3.6）。

### 3.3 熔断器（pool.py `_Breaker`）

每通道独立三态熔断器：

```
CLOSED --(连续失败 >= fail_threshold)--> OPEN --(冷却 cooldown 秒)--> HALF_OPEN
   ^                                           |                          |
   +------------(探针成功)-----------------------+                          |
   +--(record_success 复位)------------------------------(探针限额 half_open_probes)
```

- **两种判断分工（2026-12-03 修正熔断死锁）**：
  - `peek()` / `snapshot()` **只读、不消耗探针名额**，用于列候选、管理页展示、
    动态排序。冷却到期的 OPEN 在这里就会翻成 HALF_OPEN（页面不再永远显示「熔断中」）。
  - `allow()` **只在真正发请求时调用**（routes 层 `breaker_allow()`），每次消耗一个
    半开探针名额；`record_success()` 成功即复位 CLOSED。
  - 早期 `available()` 误用 `allow()` 列候选：`half_open_probes=1` 时光是构建链就把
    唯一名额耗光，真实请求永远被拒、熔断再也无法自动恢复——这就是「限流恢复后
    仍显示熔断、路由不调度、永不触发」的死循环。S10 测试覆盖：连列 5 次候选后
    探针仍为 0，真请求才消耗、名额用尽即拒。
- **半开探针必须归还（2026-12-22 MiniMax-M4 卡半开）**：HALF_OPEN 下 `allow()` 每次
  消耗 1 个探针名额（`probes+=1`），但只有 `record_success`（归零）与
  `record_failure` 计熔断（OPEN）会动它。若探针请求是 **4xx UPSTREAM_REJECTED**
  （请求本身问题）/ 软失败 / 客户端断开，熔断器**不计失败**，名额却不回来 →
  `probes` 停在 `half_open_probes`，`peek()` 恒 False，选路永远写「熔断中」，
  通道再没请求能来探活。修法：`_Breaker.release_probe()`（仅 HALF_OPEN 且 probes>0
  时 `probes-=1`，不翻状态）；`_on_failure` 在 `breaker=False` 分支归还，
  `routes` 在 `CancelledError` / kilo SSE 客户端断开时归还。文案区分：half_open
  被占名额 →「半开探测中」，OPEN →「熔断中」（`AutoRouter._breaker_skip_reason()`）。
- 手动复位：`POST /admin/api/breaker/reset`。

### 3.3.1 reasoning_content 400 诊断与补齐（2026-12-03）
- 报错文本 `The `reasoning_content` in the thinking mode must be passed back`：DeepSeek
  官方 thinking 模式要求历史 assistant 消息回传 `reasoning_content`。桥接层纯透传，
  不生成也不改这个字段，问题来自客户端（Trae）拼的历史。
- **已排除的根因**：① 模型切换——两次报错的带 rc 下标（91→96）与长度（458→667）都不同，
  是每轮刷新一条，不是同一条老消息被反复带回；② DeepSeek 有时不返回——实测 thinking
  工具调用第 1 轮与后续 assistant 轮**都返回** rc；③ 桥接层丢失——routes.py 只改 model
  与 stream_options、不碰 messages，official.py 流式 `yield chunk` 原样透传，实测经桥接
  返回 29 帧 rc、一帧不丢。
- **仍不明确的部分**：错误请求的 100 条历史里 45 条 assistant、仅最新一条带 rc，这是既成
  事实；但 rc 具体在哪个环节丢的（客户端历史拼接？会话来源不同？）无法从服务端单方面
  确证。用户反馈 Trae 直连官方未见此问题，但直连与走桥接用的是不同会话，未做同会话
  对照。**不要写成「Trae 丢字段」的断言**。补齐修复不依赖根因归属，照常有效。
- **如何定案**（`app/rc_trace.py` + `logs/rc_trace.jsonl`）：光看报错请求快照断不了案，
  因为缺"我们当初送出去什么"的对照。时序诊断把每一轮**送出的 assistant**用内容指纹
  （content 文本 + 工具调用 id/name 的 sha256 前 16 位，不记正文）记一条 `phase=out`
  + rc 长度；报错时把请求历史里的 assistant 同指纹对照，若"发出时带 rc、发回时缺"
  就在诊断里写 `lost_rc_between_client`，即为客户端存历史时丢字段的铁证。
  判读：`lost_rc_between_client` 非空 → 桥接与上游无责；为空但 `assistant_missing_rc`
  仍非空 → 该消息从未经过本桥接（会话来自别处）或发送时就没 rc。
  回归 `tests/test_rc_trace.py`（13 PASS）。

  **2026-12-03 22:35 实测定案**：补齐关闭（`reasoning_repair.enabled=false`）下复现，
  `lost_rc_between_client` 命中 3 条指纹（`4ce149e7…`/`14e73f8d…`/`8b06b212…`，发出时
  rc 长 4389/427/11542），与 out 记录逐条对应。**证明 rc 在桥接层之外丢失**：桥接层
  把带 rc 的 assistant 完整送出，下一轮客户端发回的同一条内容却缺该字段。桥接层与
  上游无责。具体客户端内部哪一环（存历史/编辑/重试）服务端看不到，不再猜测。
- **修复**：`app/adapters/official.py:ensure_reasoning_content()` 在转发前检测——只要
  会话里出现过任意**非空** rc，就给所有缺该字段的 assistant 补 `reasoning_content: ""`
  （实测 400→200，空串等价于「无思考过程」，不改语义）。纯文本会话零影响；深拷贝
  messages 再补，避免污染路由层原始 body。回归 `tests/test_reasoning_repair.py`（13 PASS）。
- **开关与配置坑**：补齐受 `config.reasoning_repair.enabled` 控制，`official.REASONING_REPAIR_ENABLED`
  由 `app.py:apply_reasoning_repair(cfg)` 在启动装配 + 热重载两处设置。**此字段必须在
  `config_editor.validate_config()` 里显式声明**（第 554 行），否则 PUT `/admin/api/config`
  时会被白名单重建过滤掉——现象是接口返回「已保存、无需重启」但字段凭空消失、开关被
  重置为默认 False。`config.json` / `config.example.json` 均已加该段；2026-12-03 定案后置 true。
  校验器改动是 .py，需重启生效；之后再用管理页改即真热重载。22:43 重启后端到端复验：
  用诊断快照重建的 72 条消息（2 条带 rc、其余 assistant 缺，直连官方此前 400）经桥接层
  落到 `deepseek-flash@deepseek-api` 返回 **HTTP 200**，非降级绕过，补齐确认生效。
- **观测盲区与补齐日志**（22:43 后）：补齐成功走 `pass` 不写日志，`reasoning_diag` 只在
  报错时写，`rc_trace` 只记 out 不记 in——三者相加**无法证明真实流量里补齐发生过**，
  「没再报 400」不等于「补齐触发了」（也可能会话历史本就没混合）。为堵这个盲区，
  `official.py` 新增 `REPAIR_LOG_PATH=logs/reasoning_repair.jsonl` + `_log_repair()`：
  每次真实补齐追加一行 `{time, model, n_repaired, n_messages}`，**绝不记正文/token**；
  写入失败静默吞掉不影响转发。测试把路径改到临时文件，不污染线上日志（回归
  `tests/test_reasoning_repair.py` 19 PASS）。判读：该文件有行 = 补齐确实触发过；
  为空且无新报错 = 会话历史未出现混合，两种都正常。
  **路径坑**：`official.py` 在 `app/adapters/` 下，项目根要 `parent.parent.parent`；
  照抄 `routes.py` 的 `parent.parent` 会写到 `app/logs/` 去（实测踩过，23:15 修正）。
- **23:16 判据漏洞与修复**：补齐跑起来后仍报一次 400，但 `reasoning_repair` 那刻**没记录**
  ——直接原因是旧判据要求"历史里残留至少一条非空 rc 才补"，而这次报错请求的 155 条消息
  里 73 条 assistant **全部缺 rc、一条带 rc 的都没有**，判据不成立漏补。实测这种"全无 rc"
  的历史原样发 → 400、补空串 → 200；非 thinking 会话补空串上游也接受（4 组全 200）。
  **注意因果归属**：曾写「客户端把 rc 全清光」，用户质疑后复核——该说法**无证据，撤销**。
  日志只能证明「报错请求里 73 条 assistant 全缺 rc」这个结果；查 `rc_trace` out 发现
  23:15:48 / 23:16:24 两轮我们发出的 assistant `rc_len=0`（上游本轮没返回 rc），
  但更早 23:15:30 / 23:15:44 返回过（152 / 60）。谁在何时、为何让历史变成全缺，
  服务端单方面查不出。简化复现（曾带 rc + 空轮缺字段）两次均 200，未复现触发条件，
  **不要再写成断言**。修复（force=True）不依赖根因归属，照常有效。
  修法：`ensure_reasoning_content(messages, force=False)` 加 force 参数；`chat()` 里
  `force = "deepseek" in self.cid.lower()`——DeepSeek 通道只要有 assistant 缺 rc 就补，
  不再依赖历史残留；其他 official 兼容通道维持旧判据避免误伤。观测日志同步记真实条数。
  回归 `tests/test_reasoning_repair.py` 24 PASS（R8/R9 锁住全无 rc 与通道边界）。
- `routes._diag_reasoning_content()` 只在报错时触发（正常请求零开销），把每条消息的
  role / `reasoning_content` 有无及长度 / `tool_calls` 数 / content 长度追加写到
  `logs/reasoning_diag.jsonl`，**绝不记正文或 token**。最近请求里 `assistant_missing_rc`
  字段标出漏字段的消息下标。回归 `tests/test_reasoning_diag.py`（7 PASS）。

### 3.4 选路（pool.py `build_chain`）

**manual 模式**（`body["pool_channel"] = "官方"`）：直连指定通道，**绕过熔断判断**
（仅校验存在性与 enabled），用于运维在冷却期主动探测通道恢复。

**auto 模式**（默认）：产出「待尝试通道链」：
1. `available(model)` 过滤出**启用 + 熔断放行 + 支持该模型**的通道，按优先级排序；
2. 会话亲和命中则把首选通道提到链首；
3. 路由层在链上逐个尝试，失败按 3.2 分类决定是否继续切下一个；每个候选先做
   `pool.same_channel_retries`（默认 1）次同通道重试（仅 `UPSTREAM_UNAVAILABLE` 且非
   `no_breaker`），初始链耗尽后再按 `auto_router.ordered_entries` 规则懒加载回退候选
   （见 3.14）。4xx `UPSTREAM_REJECTED` 不重试不轮换，直接 400。

### 3.5 会话亲和（common.py `SessionAffinity`）

同一 `(客户端IP, 逻辑模型名)` 在 `affinity_window`（默认 15s）内钉在首次成功的
通道上——多轮工具调用历史拼接格式不同，弹跳会改变行为。窗口期内命中即续期
（元组不可变，续期需重建）。亲和只影响首选，通道失败仍按池子规则降级；
多会话/多模型各自独立，不阻塞熔断累计。手动清空：`POST /admin/api/affinity/clear`。

虚拟 auto 模型另有一套：`auto_router.affinity_window`（默认 600s，管理页按分钟填），
钉住的是 `(真实模型, 通道 cid)` 而不只是通道——动态排序每请求重排，只钉通道挡不住
同一供应商换成另一个模型。命中即续期；只有该组合下架/熔断/模态不匹配才允许换，
换成功后路由层重新钉住新组合。流水线的 `亲和：m@cid` / `亲和失效：m@cid` 可在
「最近请求」里看到。`SessionAffinity.get(key, window=...)` 支持按调用覆盖窗口，
普通模型的 15s 亲和不受影响。多个虚拟地址池共用一张亲和表，虚拟池的 key 为
`池ID|client_ip`（内置池仍是 `auto-router|client_ip`，老配置兼容），各池互不串模型。

### 3.6 模型路由与「同 id 不同提供商」

- 每个通道用 `supports_model()` 声明能力（web 认 `deepseek-*`、official 认
  `deepseek/ds`、mobilework 查自己的 `model_table`）。
- `/v1/chat/completions` 收到 model 名后 `build_chain` 会把**所有支持它的通道**
  按优先级排队——不同提供商声明相同 id 时按优先级走，不会乱投。
- 响应头 `X-Bridge-Source: <cid>` 标识**实际服务通道**，`X-Bridge-Via` 标识选定通道。

**`model@cid` 消歧语法（2026-12-02 已实现）**：

- `/v1/models` 对多提供商共有的 id，保留裸 id（走 auto）+ 为每个通道生成一个
  `id@cid` 变体（`channel`/`owned_by` 标 cid）；单通道模型不产生变体。
  例：`deepseek-chat`、`deepseek-chat@web`、`deepseek-chat@official`。
- 请求 `model="deepseek-chat@official"` = 强制优先走 official 通道，语义等同
  `pool_channel`：**初始候选绕过熔断、直达目标**；该候选先做同通道重试，重试耗尽后
  按 3.14 的轮换规则回退到其它可用模型（有可用模型时对话继续，全部失败才报错）。
  路由层把 body 的 model 清洗成裸名再交给适配器（上游不认后缀），回退候选改回其真实
  模型名并去掉 `pool_channel`；亲和键用原始带后缀的 model，与裸模型的亲和隔离。
- 解析由 `common.parse_model_ref()` 完成（只切最后一个 `@`）；`@` 后的 cid
  必须命中池内启用通道且支持该裸模型，否则 400（`unknown_channel` /
  `model_not_supported`）；与显式 `pool_channel` 冲突返回 `channel_conflict`。
- 与 `pool_channel` 同时给且一致时允许（幂等）。
- mobilework 通道的 `model_table`：客户端模型名 -> `{upstream_path, upstream_model,
  desc, context}`。`supports_model` 接受表内任意 key，也接受 `upstream_model`/
  `upstream_path` 反查。内置默认：`auto`(196608) / `coding`(196608) /
  `dsv4.1-flash`(389120)。

### 3.7 资源池与内置通道保护（2026-12-02 新增）

**术语**：管理页对客户展示一律叫「供应商」，代码/配置层叫 `channel`（通道）——
一个 channel 就是一个模型接入来源（供应商接入）。web 和 official 同属 DeepSeek
的两条接入线路，故底层用「通道」比「供应商」更细一层，但管理页不再混用两种叫法。

**内置通道**：`kind` 为 `web` / `mobilework` / `zhanlu`（2026-12-15 加入，
与 mobilework 同为本地内置接入）的通道只允许改名（id / name），
不允许删除或改类型，`validate_config(raw, old_cfg=...)` 按 kind 计数拦截。
改名后密钥不丢——`merge_secrets()` 对内置 kind 按 kind 兜底匹配旧通道，
即使 id 变了也保留账号密码 / token。前端列表对内置通道隐藏「删除」按钮、
禁用类型下拉，仍可改名、启停；通道优先级由配置固定，不在列表上排序。

**资源池 `model_pool`**（配置顶层数组，每项 `{id, providers:[cid...], enabled}`）：
- **模型身份 = 模型名 + 供应商**。同一模型名由不同供应商提供时视为各自独立的模型，
  `/v1/models` 中 id 为 `模型名@供应商`，不再有裸 id 走 auto 首选的语义。
- **资源池非空时是严格白名单**：`aggregate_models()` 每个 (模型, 供应商) 组合列一条；
  池内登记但适配器未静态上报的模型（如上游清单已变化）按登记的通道合成条目展示。
  `pool.available()` 也限定在该模型登记的供应商范围内；`chat_completions` 对池外模型
  返回 400 `unavailable_model`，对多供应商裸名返回 400 `ambiguous_model`（要求 `@供应商`）。
  池为空时（老配置 / 未配置）才列全部通道模型，保持向后兼容。
- `/v1/models` 每条模型带 `channel` 字段标明实际来源供应商；管理页「模型检测」表格有
  「供应商」列显示检测通道，原「来源」列改名「数据源」（config / upstream / builtin，
  指探测方式而非供应商）。
- `enabled:false` 的条目完全不参与排序和展示。**接入客户端必须把用到的模型加入资源池**，
  例如 work_agent 的 `llm-api-pool` profile 用 `auto`，就要登记 `{id:"auto",providers:["mobilework"]}`。
- **密钥掩码坑**：`_mask()` 对短值（≤12 字符）全掩成 `•`，长值才用 `…`；
  `_is_empty_or_masked()` 必须两种都识别，否则管理页保存时把掩码串当真实 key 写回磁盘，
  顶层 `keys` 尤其致命（整个 API 鉴权失效）。已修 + 两条测试锁定。
- 管理页「资源池」卡片可拖动 / ▲▼ 排序、勾选启停、移除提供者；
  「模型检测」按供应商探测后单选 / 多选加入。改名时自动同步 provider 引用。
  池内从上到下即 `/v1/models` 对外展示与 auto 选路的候选顺序；拖动 / ▲▼ 只改草稿，
  点「保存全部配置」才落盘，随后手动拖动即切回手工顺序（运行时动态排序不写盘，见 §3.11）。
- 探测实现见 `model_probe.py`：official 走 `{base_url}/models`（真实上游列表）；
  mobilework 读端口文件探本地代理 `/v1/models` → `/models`，404 时回退内置默认模型表；
  web 无发现接口，返回内置清单并注明来源。探测只读、不改配置。

### 3.8 虚拟自动模型 `auto-router`（2026-12-02 新增）

移动端 `auto@mobilework` 是供应商提供的**真实模型**；另需一个不属于任何供应商的
**虚拟模型**，让客户端选它后由服务端从资源池挑最优/轮换真实模型。两者不能混为一谈。

- 配置段 `config.auto_router`：`{enabled, id, strategy, rotation_scope, affinity_window, candidates}`。
  老配置没有这一段时默认 `enabled:false`，不改变既有行为。`candidates:[]` 表示
  自动取资源池全部模型（按池内拖动顺序）；显式候选项形如 `{model, providers:[cid]}`。
- 策略：`priority`（默认，池内顺序 + 熔断轮换）、`round_robin`（每轮起点游标，
  `rotation_scope=client/global`）、`best`（成功率降序、延迟升序）、`random`。
  无论哪种策略，链上都保留全部候选，前一个失败会继续试下一个。
- **模型能力**：`model_pool[]` 用 `capabilities:[text|image|audio|video]`，至少一个
  `text`（chat 模型基线）。旧 `multimodal:true/false` 自动迁移为 text+image / text。
  `request_modalities(messages)` 识别请求实际模态（image_url/image/input_image、
  input_audio/audio、video 等），`auto_router.build_chain(client_ip, body)` 过滤掉
  缺能力的候选；若没有候选覆盖全部所需模态则回退全链，避免直接报无可用。
- **选路可观测**：`build_chain()` 每次返回局部 `routing`（请求模态、是否内联 data URI、
  每个候选的淘汰原因、是否命中会话亲和）；`routes._log_recent()` 把它写进最近请求，
  管理页「模态 / 跳过原因」两列据此解释「同一对话为何换了模型」。trace 是调用局部
  字典（不挂实例），并发请求不会串；淘汰记录最多 12 条。这里曾显示
  「MiniMax-M3@minimax：不收内联图片」，根因是探测样本无效（见「能力依据」节），
  修正后不再出现。
  `ChannelPool.model_capabilities(model)` 供路由层复用；显式 `模型@供应商` 缺能力时
  返回 `modality_not_supported`，不把上游英文报错透给用户。
- **能力依据**：上游 `/models` 清单（jiutian 实测）只有 id/desc/context_length，
  **没有能力字段**，所以能力标签不能从清单推断。依据是 `max_tokens=1` 的极小实测请求，
  但**不能只看 HTTP 200**：MiniMax-M3 实测会静默忽略 `input_audio` 并返回 200
  （回答里明确写 `NO_AUDIO`），早先按「接受即算」把音频误标了。
  现在先发同一段纯文本基线取 `prompt_tokens`，再发带模态部件的请求：
  MiniMax-M3 基线 209、带 PNG 图片 337（+128 → 标图形）、带 WAV 仍 209（+0 → 不标音频）。
  上游不返回 usage 时才退化为「接受即算」。
  图片候选按顺序试：内置 8x8 彩色 PNG data URI → 公开 PNG URL。
  **踩过的坑**：最初用 1x1 透明 PNG，MiniMax 回 `invalid params 400 (2013)`，
  那是「样本本身无效」而不是「不支持内联」；据此误标 `image_data_uri:false`
  后，Trae 直连官方 MiniMax 能读图、经 auto-router 却被跳过去。
  2026-12-03 换成 8x8 彩色图重探，MiniMax-M3 实测 prompt_tokens 212→250，
  `image_data_uri:true` 已写回 `model_pool[]`。样本必须是合法有内容的图片。
  只有两种形态都试过且只有 URL 成功时才记 `image_data_uri:false`；
  `auto_router.has_data_uri_image()` + `ChannelPool.model_supports_data_uri_image()`
  让内联图片跳过这种确证只收 URL 的模型，显式请求则给明确 400。
  `z.ai/glm-5.2@jiutian`、`auto/coding@mobilework` 拒绝 `image_url` → 只标文本；
  `dsv4.1-flash@mobilework`、`deepseek-flash@deepseek-api`、`MiniMax-M3@minimax` 标图形。
  **2026-12-04：只看 token 增量会把「当文本读」误判为「看了图片」**。
  `deepseek-v4-pro` 把 `image_url` 整个 JSON 当文本读：基线 97、带 data URI 102、
  换成短字符串 `abc123` 还是 102、换成 `not-a-url` 仍 102——+5 只是把 JSON 字段名
  计进 token，官方也明确该模型不支持图片，但平台曾标成图形、让带图请求白跑一趟。
  `deepseek-flash` 是真解析：基线 44、带 data URI 228（+184），非法 url 被明确拒绝
  `Unsupported image_url format`。因此探测加了**同结构非法-url 对照组**
  （`capability_probe.control_body()`）：真实样本 token 必须比对照组多 ≥8，
  或对照组被明确拒绝，才算「真消费图片」；两者增量相同即判「当文本读，未消费」。
  `deepseek-v4-pro` 的 `model_pool[].capabilities` 已改回 `["text"]`。
  对照组只用于 image；audio 与无 usage 场景保持原判据。
  **2026-12-17：zhanlu 直连改采信官方元数据**。直连对非法 `image_url`（对照组）
  与 `input_audio` 回 **HTTP 200 + 响应体 `null`**（不是 4xx），`ZhanluAdapter.chat`
  的 `data.get("usage")` 在 `data=None` 上抛 `AttributeError`，能力探测因此报
  「audio 探测无法完成：'NoneType' object has no attribute 'get'」；而且每个模态都要
  走一次模型推理，一轮 4+ 分钟。改法：① `adapters/zhanlu.py` 把 200+空/null
  响应体按 `UPSTREAM_REJECTED` 抛出（不再漏 `AttributeError`，也不触发熔断）；
  ② `capability_probe` 对 `kind == "zhanlu"` 与 `zhanlu_kilo` 一样走 `meta_for()`
  采信 `/gateway/v1/model/info` 的 `modalities.input`，不发极小请求。实测 5 个模型：
  deepseek-v4.1-flash / deepseek-latest-flash / glm-5.3-flash / qwen3.6-35b-a3b =
  text+image，glm-5.3 = text；`image_data_uri=True`；detail 注明「直连 /gateway/v1/model/info」。
  zhanlu_kilo 同源走 `zl serve GET /provider` 的 `capabilities.input`，同样不发极小请求；
  两者只是官方元数据端点不同，判据一致。
- **探测时机**：`app/capability_probe.py` 按 `(模型, 供应商)` 内存缓存，命中不联网。
  只有管理页「加入资源池」（首次加入）和显式「重测能力」(force) 会调用
  `POST /admin/api/model-pool/capabilities`；`check_all` / `model-health/check`
  / 可达性检测都不碰能力探测。只探 image/audio；video 没有可靠最小样本、
  web 有风控，均跳过。网络/鉴权/5xx 视为「没测出来」，不写缓存。
  请求带 `persist:true` 时，服务端以磁盘配置为准改该模型在**auto-router 池及全部
  虚拟池候选**里的 `capabilities` 并原子写回 + 热重载，不覆盖页面其它未保存草稿；
  上下文实测同理。管理页 `syncModelMeta()` 同步修页面草稿，`buildConfigPayload()`
  把元数据随候选一起提交——否则只在虚拟池登记、没进 auto-router 池的模型
  （实测：coding-plan 里的 MiniMax-M4）一点「保存全部配置」就丢图形标签。
  管理页展示为小标签，不再用下拉框编辑。
- 实现在 `app/auto_router.py`；`ChannelPool.__init__` 构造 `pool.auto_router`，
  热重载重建池子时一并重建。`_Breaker.peek()` 只读判断熔断状态，**不消耗半开探针**，
  避免候选筛选提前占用恢复名额。
- `aggregate_models()` 把虚拟条目放在列表首位：`id=auto-router`、`channel=None`、
  `virtual:true`、`owned_by:"llm-api-pool"`。它自身不受 (模型, 供应商) 白名单校验；
  每个候选真实模型都来自池内登记。
- 路由层：`chat_completions()` 先判 `is_virtual()`，用 `auto_router.build_chain()`
  得到 `chain` 与平行的 `chain_models`；调用适配器时按候选把 body.model 换成真实模型。
  每个候选同样享有 `pool.same_channel_retries` 次同通道重试；因链上已包含全部候选，
  虚拟模型不再额外加载回退候选（`_allow_fallback=False`），避免重复整轮。
  应答头 `X-Bridge-Virtual-Model` / `X-Bridge-Resolved-Model` 标明落点；
  管理页「最近请求」也显示 `auto-router → 真实模型@供应商`。
- 虚拟模型不能与池内真实模型重名（配置校验拦截），也不能同时带 `pool_channel`
  （400 `channel_conflict`）；要固定供应商直接用 `模型@供应商`。
- 管理页「虚拟自动模型」卡片可配启用/ID/策略/轮换范围/候选；供应商改名时同步候选引用。
- 自定义虚拟地址池见 §3.8.1（功能相同，可同时配置多个独立对外 ID）。

### 3.8.1 自定义虚拟地址池 auto_pools（2026-12-18 新增）

内置 `auto-router` 只有一个对外虚拟模型 ID。本轮新增 `config.auto_pools`（数组），
可配置**任意多个**自定义虚拟地址池；每个池的功能与 auto-router 完全相同，但有
自己独立的对外模型 ID、策略、轮换范围、亲和窗口与候选模型列表。客户端在
`/v1/models` 看到这些 ID（如 `coding-pool`、`cheap-pool`），选择一个即按该池规则
从池内登记的真实模型中挑选/轮换。目的：把「模型选择策略」按用途分组固化，
Trae 侧只需切换模型 ID，无需改中转配置。

- **配置段**：`auto_pools: [{enabled, id, strategy, rotation_scope, affinity_window,
  candidates:[{model, providers:[cid]}]}, ...]`。全部字段语义与 `auto_router` 一致；
  `candidates` 留空 = 用资源池全部模型（按池内顺序）。`config.example.json` 有示例
  （`coding-pool`，默认停用）。内置 `auto_router` 段保留不变，老配置零改动。
- **校验**（`config_editor._validate_virtual_pool` 公共函数，`_validate_auto_router`
  与 `_validate_auto_pools` 共用）：对外 ID 全局唯一——不能与资源池真实模型重名、
  不能与内置 auto_router 重名、池间不能重名；候选项的 providers 必须是已知通道；
  自定义池必须自带非空 id（不回落默认值）。缺省 `auto_pools` = 空数组。
- **池对象**（`app/auto_router.py` 的 `AutoRouter` 类，未改结构）：`ChannelPool.__init__`
  新增 `auto_pools_config`，构造 `pool.auto_pools: [AutoRouter, ...]`；保留 `pool.auto_router`
  作为内置池。新增两个入口：
  - `pool.virtual_routers()`：返回全部**启用**的池（内置在前，自定义按配置顺序）；
  - `pool.virtual_router(model)`：按对外 ID 找到对应池，非虚拟模型返回 None。
  `AutoRouter.build_chain()` 的会话亲和 key 从硬编码 `auto-router|ip` 改为
  `<池ID>|ip`——多个池共用 `pool._affinity` 表，不加前缀会互相串模型；内置池 ID
  仍是 `auto-router`，旧亲和值继续命中。
- **路由层**（`app/routes.py`）：`chat_completions()` 用 `pool.virtual_router(raw_model)`
  替代 `pool.auto_router.is_virtual()`，选路与 `X-Bridge-Resolved-Model` 等响应头沿用
  既有逻辑（见 §3.8、§3.14）；`_CandidatePlanner` 新增 `router` 字段，回退候选按该池
  的 `ordered_entries` 取（虚拟链已含全部候选，仍 `_allow_fallback=False`，不重复整轮）。
  `aggregate_models()` 用 `_virtual_model_entries(pool)` 一次列出全部启用虚拟池，
  停用的不暴露；兼容没有 `virtual_routers` 方法的老池对象（只列内置池）。
- **管理接口**：`GET /admin/api/overview` 的 `model_pool` 首位插入全部虚拟池行；
  `auto_router` 字段保留（内置池 describe），新增 `auto_pools: [describe, ...]`。
  另加 `pool_views`：内置 auto-router 一组 + 每个自定义虚拟池（含停用池），逐池列出
  候选模型（带能力/上下文/供应商状态）。内置 auto-router 候选留空即取 auto-router 池全部
  模型，**不要再单列一份 `__default__`**——同一批模型会在总览里逐行重复。现在内置那组
  直接标成「auto-router」，既和管理页叫法一致又不重复；候选非空时按候选列。
  总览页「模型资源池」据此多一列「资源池」，**所有池的池内模型都能看见**，不再只列
  内置池；`model_pool` 摘要行口径不变。
  `pool.snapshot()`（`/v1/status`）同样新增 `auto_pools`。
- **管理页**：资源池与虚拟池**已合并为单一「资源池」页**（2026-12-18 五次调整，
  取消独立「虚拟池」分页与 `page-vpool`）。页顶一行池切换条 `renderPoolSwitcher()`：
  第一项「auto-router」不可删，其后是自定义池，末尾「+ 新增池」。
  **命名统一**（2026-12-18）：页面里不再出现「默认资源池」这个叫法，一律叫
  `auto-router` ——切换条第一项、内置池优先模型卡、总览「资源池」列的徽标、
  基础设置里的「全局优先模型」括号说明，全部改成 `auto-router`。
  池切换条第一项显示 `auto-router`，对应 `poolCur = -1`（`modelPoolDraft`），
  它就是内置虚拟池那一档；`>=1` 表示 `autoPoolsDraft[poolCur]`（自定义池）。
  **内置 auto-router 仍留在 `autoPoolsDraft[0]` 作草稿（不出现在切换列表、不在 UI 编辑），
  保存时照常写回 `auto_router`**，避免丢配置。`poolCur = -1` 表示默认池（modelPoolDraft），
  `>=1` 表示 `autoPoolsDraft[poolCur]`（自定义池）。
  `currentPoolItems()/setCurrentPoolItems()` 把「当前池模型数组」抽象成统一结构
  `[{id, providers, ...}]`，因此**默认池与自定义池共用同一套界面与函数**：
  `renderResourcePool()` 列表、拖动 `poolDrop` / ▲▼ `movePool` / `removePoolModel`、
  `sortPoolBy`、`recheckPoolCapabilities`、`measureContextOne`、`probeAllContexts`，
  以及「模型检测（按供应商）→ 勾选 → `addProbedToPool()` 选中的加入当前池」。
  `selectPool(idx)` 切换时**整套重渲**（切换条 + 设置区 + 模型列表）并隐藏上池检测结果，
  修复「选了自定义池下方配置不跟随」；切换前 `collectVPoolSettings()` 回写当前池字段，
  避免未保存字段串池。自定义池设置区 `#vpool-settings [data-vk]`（对外 ID/启用/策略/
  轮换范围/亲和分钟）只在自定义池显示，`renderPoolSettings()/collectVPoolSettings()`
  按当前池读写。`addVPool()/removeVPool()` 增删自定义池，`poolCur <= 0` 拦截删内置。
  载入时内置池与自定义池候选都由 `{model, providers}` 映射为 `{id, providers}`
  （`poolCandidatesFromConfig()`）：**候选自己存的能力/上下文优先，auto-router 池只补
  缺失项**；提交时 `buildConfigPayload()->poolCandidatesToConfig()` 反向映射回
  `{model, providers, ...元数据}`，`allPools[0]` 写回 `auto_router`（去 builtin）、
  `slice(1)` 写回 `auto_pools`。候选元数据字段由 `config_editor._clean_virtual_meta()`
  校验后落盘。这些元数据**同时是模态选路的判据**（见下条「候选能力参与选路」），
  不只是标签。
  供应商改名同步遍历全部池候选。CRLF 格式保持。
- **每池独立优先模型**（2026-12-18）：`auto_router` 与每个 `auto_pools[]` 都可带
  `preferred_models`（数组或逗号串，`dynamic_rank.normalize_preferred()` 归一化去重），
  各自按池名单独设「买了套餐要优先用完的」模型。`AutoRouter._rank_config()` 用池级名单
  覆盖顶层 `dynamic_sort.preferred_models`，两处消费点同一份：五层排序的③优先层
  （`DynamicRanker.rank(config_override=...)`）与 `preferred_pairs_first()`；会话让位、
  路由留痕也跟着走池级名单。**三态口径**：缺省/字段缺失 → `None` = 回退全局名单
  （老配置行为不变）；`[]` = 该池显式不用优先模型；非空数组 = 只用本池名单。
  管理页：默认池 tab 显示「内置 auto-router · 优先模型」框（绑 `autoPoolsDraft[0]`），
  自定义池在「自定义池设置」里有 `data-vk="preferred_models"` 框；两者留空=沿用全局、
  填单个 `-` = 清空（存 `[]`）/填模型名=本池名单，切池与保存都调 `collectBuiltinPreferred()` /
  `collectVPoolSettings()` 收草稿，不丢。auto-router 池（真实模型 `ordered_for_model()`）
  仍直接用顶层名单，不受各池覆盖影响。
- **配置热重载**：`app.build_channel_pool()` 传 `auto_pools_config=config.get("auto_pools")`，
  保存配置即生效，无需重启（与内置池一致）。
- **实网验证口径**（2026-12-18，重启后核对）：池级名单只走 `AutoRouter` 这一条路，
  **auto-router 池（真实模型 `ordered_for_model()`）不吃池级覆盖**，仍读顶层
  `dynamic_sort.preferred_models`；要改 auto-router 池的优先顺序就改「基础设置 → 动态排序」
  那个框。`preferred_models` 允许写成单个字符串（含逗号分隔），
  `config_editor` 用 `dynamic_rank.normalize_preferred()` 归一化，落盘是数组。
  管理页 `PUT /admin/api/config` 保存后热重载即刻生效，实测 `overview.auto_pools[].preferred_models`
  立刻变成新值，**不需要重启进程**。

- **候选能力参与选路**（2026-12-18）：同一模型的模态元数据在 `model_pool` 条目与各
  虚拟池候选项里**各存一份**，管理页保存/探测可能只刷新了其中一份。以前
  `ChannelPool.model_capabilities()` / `model_supports_data_uri_image()` 只读
  `model_pool` 条目，于是 coding-plan 候选 `MiniMax-M4` 实测 `capabilities=[text,image]`
  却被按资源池旧值 `[text]` 判成「缺图形」，带图请求被自动选路整条跳过（在最近请求里显示
  `MiniMax-M4@minimax：缺图形`）。修法：
  - `AutoRouter._normalize_candidates()` 不再丢弃候选的 `capabilities` /
    `image_data_uri`（之前只保留 `{model, providers}`，导致 `pool` 侧根本看不到候选的值）；
  - `ChannelPool._virtual_candidate_meta(model)` 扫内置池 + 全部自定义池的候选，取并集；
    `model_capabilities()` 把资源池条目与该并集**并起来**（任一处测出支持图形就算支持），
    `model_supports_data_uri_image()` 取保守口径（任一处说只收 URL 就不发内联）；
  - 选路/动态排序/显式模型模态校验都走这两个方法，因此一处修好三处跟着对。
  - 反面：不能只改 `AutoRouter._entries()` 里的 `skip_reason`，那样动态排序的模态层
    （`build_entry()`）和显式 `模型@供应商` 的 400 校验仍是旧值，三条路口径会不一致。
  - 回归：`tests/test_auto_pools.py` P11（候选带 `[text,image]` 时带图请求不被跳过、内联
    `image_data_uri=False` 仍跳过、HTTP 端到端落到 `m1@a`，外加「无能力仍判缺图形」反向对照）。

**实测/回归**：`tests/test_auto_pools.py`（91 PASS，P9 已改为**单页合并**断言：
纯 CRLF、vpool 分页清零、`pool-switcher` 切换条、内置池不在切换列表、内置不可删/
自定义可增删、`selectPool` 整套刷新与结果串台防护、字段按池读写、当前池数组抽象、
检测加入作用于当前池、共用拖动/▲▼/移除、候选映射回 `{model, providers}`、
提交拆分两段、字段说明齐全）：配置校验（缺省空数组、
合法多池、与真实模型/内置池/池间重名、未知供应商、缺 id、非数组）、多池持有与
按 ID 查找、`/v1/models` 暴露全部启用池、各池独立候选与 round_robin、亲和隔离
（同 client 不同池钉不同模型）、HTTP 端到端（自定义池 ID 解析为真实模型并带
resolved 头）、`pool_channel` 冲突 400、老池对象兼容、snapshot 含全部池。
全部 43 套测试逐一运行通过（含原 42 套无回归）。

### 3.9 MobileWork preflight 自适应（mobilework.py）

请求被上游 preflight 拒绝（prompt 超 max_tokens）时，解析错误文本
（`estimated N prompt tokens ... maximum safe input of M`），按比例**重算
max_tokens 重试一次**。`clamp_output_tokens` 按 context 比例压 max_tokens
（context/6，下限 2048）。若 prompt 本身超 safe input（如 163712 > 161840），
缩 max_tokens 无法解决——这是客户端会话太长，需缩短历史或换大上下文模型。

#### 3.9.1 官方「消耗明细」的请求ID = x-msg-id（2026-12-08）

MobileWork 引擎插件给本地模型代理写 `x-msg-id`（用户轮锚，`msg_<12hex><14base62>`），
代理原样转发给官方网关，网关按它聚合 token——官方平台消耗明细里的「请求ID」就是它。
经中转调用此前没带这个头，明细那一列为空。现在 `mobilework.new_msg_id()` 按同格式合成，
`_forward()` 以 `x-msg-id` 发出；**一次客户端请求只生成一个 ID，preflight 重试沿用同一个**，
否则一次请求会在明细里变成两条不同请求ID。

`usage["_msg_id"]` 回传给 `routes._log_recent()`，写进请求历史的 `msg_id` 字段，
管理页「请求历史」新增「请求ID」列（显示后 8 位，悬停看全值）——用它和官方明细一一对账。
其他通道没有这个字段，显示 `-`。

注意：`x-msg-id` 是**请求/轮次**单位，不是会话单位；不要为了「连续」去复用同一个 ID。
本地代理还会接受 `x-mw-own-msg-id` / `x-mw-parent-msg-id`，但那是子代理场景的父轮归属，
普通中转调用不需要带。

#### 3.9.2 Zhanlu 本地 Kilo CLI 适配器（zhanlu_kilo.py，2026-12-14 新增）

Zhanlu 是 Kilo Code 系 AI 编辑器（`X:/opengpt/Zhanlu`），内置 `zl.exe` CLI。接入要点：

- **为什么不像 MobileWork 直连网关**：`zl` 的 `zhanlu` provider 上游是
  `https://ecloud.10086.cn/api/query/aigateway`（中移动云 AI 网关），但配置里拿到的 apiKey
  是脱敏值（直连报 `Virtual Key expected ... expected to start with 'sk-'`，补 `sk-` 前缀则
  `token_not_found_in_db`）。鉴权在 zl CLI 内部完成，**没有裸的 OpenAI 代理可供转发**。
  唯一可用本地接口是 `zl serve` 的 Kilo HTTP API。
- **鉴权**：`zl serve --port 0` 随机端口，环境变量 `ZL_SERVER_PASSWORD` 决定口令，
  请求头 `Authorization: Basic base64("zhanlu:<password>")`。适配器**自起并托管**一个
  serve（自生成 password，不依赖 Electron 那份——它随 Zhanlu 重启会变），
  `atexit`/`__del__` 回收子进程，避免留孤儿占端口。
- **调用链**：每次请求 `POST /session`（新建临时 session，不碰用户已有会话）→
  `POST /session/{id}/message`，body 为 `{model:{providerID:"zhanlu",modelID:"moma/xxx"},
  `agent` 由配置决定（当前 `build`），`variant:"none", parts:[{type:"text",text:...}]`。
  build 需配合 `--settings '{"permission":{"*":"allow"}}'` 自动批准权限，否则无人值守的
  serve 会等工具审批挂到超时（详见文末「build 卡死真因」条目）。
  `?stream=true` 实测仍一次性返回完整 JSON，流式由适配器自行切分成 OpenAI SSE。
- **token 口径（重要）**：`info.tokens.input` 是本轮新增输入，`cache.read`（~1.8 万）与
  breakdown 的 system/rules/skills/tools 是 agent 框架固定开销，**不计入中转 token 统计**。
  只回吐 `input`/`output`；`breakdown.messages` 是更纯的用户消息 token，可作对照。
- **模型**：默认 5 个（deepseek-v4.1-flash / deepseek-latest-flash / glm-5.3 /
  glm-5.3-flash / qwen3.6-35b-a3b），Kilo modelID 为 `moma/xxx`。2026-12-15 起
  只报裸模型名，与其他供应商一致由资源池追加 `@zhanlu`（见 3.9.9）。
- **上下文**：无裸端点可做 preflight，context_probe 如实返回「无裸端点可实测」，
  配置沿用 MOMA 系列默认 196608，**不伪造实测值**。
- **配置**：channel `kind="zhanlu"`；model_pool 里条目的 providers 指向 channel id
  `zhanlu`（模型名见 3.9.9）。`config.example.json` 默认 `enabled:false`（新装机需
  确认 zl_path 再启用）。
- **variant**：`POST /session/{sid}/message` 的 `variant` 是 zl/Kilo 的「模型变体」名，
  仅当所选模型声明了 `model.variants[variant]` 时才把该组选项（推理强度/思考预算/
  temperature 等）叠加进调用参数，否则忽略（`zl.exe` 内 `D(W,Y){if(!Y?.variants?.[W])...}`、
  `variant:A.user.variant?A.model.variants?.[A.user.variant]:void 0`）。
  `none` 是「不启用变体、用模型默认参数」的哨兵值，**不是关闭推理/思考**；
  实测 zhanlu.db 的 assistant message 也带 `variant:"none"`。

---

#### 3.9.3 Zhanlu 长任务排障经验总结（2026-12-14）

今天集中打通 Trae → 中转服务 → zhanlu（Kilo / zl.exe）的长任务链路，解决从 4028
超时到正文渲染的一整串问题。逐条变更记录见文末「系统托盘」章节下各条（19:07 起）。
这里提炼可复用的排障经验，按「方法论 → 链路层 → 渲染层 → 协作纪律」归类。

**一、方法论：先证据后动手，多次推翻直觉猜测**
- 每一次「没思考过程」「还是一行」「又出问题」都先查数据再定因，不靠猜。四类主力
  证据：`~/.local/share/zhanlu/zhanlu.db` 的 part 表、SSE 抓包、`rc_trace`、
  进程列表时间戳。
- 被数据推翻的错误假设（记下防重犯）：心跳导致思考丢失（否——是 adapter 从未映射
  reasoning）；`\n` 导致覆盖（否——真因是 ANSI `\r` 光标码）；内容格式导致单行
  （否——真因是每帧 id 不同 + Trae 对 auto-router 固定把 reasoning 压成单行）。
- **区分代码版本流**：用户贴的「又出问题」段落，靠段内进程列表的 PID 启动时间
  （如只有 60172、无 66736）判定它是重启前建立的旧 SSE 流，而非新代码失效。
  排障第一步永远是确认「当前 8090 到底跑的是哪个 PID、哪版代码」——比看现象更可靠。
- 复现手段：用真实 session 数据跑一遍格式化/拼接逻辑，输出「围栏黏行数 / 标记裸露数」
  这类可计数判据，避免靠肉眼在聊天窗口里判断格式对不对。

**二、链路层：超时、API 语义、进度可观测、取消**
- **超时谁先谁说了算**：4028 是 Trae 客户端约 90s 读超时先断，中转 `timeout=600`
  根本没触发。解法是 SSE 注释帧 `: ping` 每 15s 保活（`ZHANLU_HEARTBEAT_*`，仅
  zhanlu + stream），不是调大服务端 timeout。通用经验：长任务报超时先分清「客户端
  读超时」和「服务端总超时」，对策完全不同。
- **代理 HTTP API 必须先实测响应结构**：`POST /session/{sid}/message` 只返回最后一条
  message，多轮 reasoning 全丢；`GET` 才返回完整历史。凭文档或想当然必踩坑。
- **本地 agent 的 SQLite 是进度观测的黄金数据源**：zhanlu.db 的 part 表边执行边写
  （reasoning 每 1~3s 一条、tool 有 `running→completed` 就地更新），WAL 模式只读查询
  不阻塞写入。按 `session_id` 隔离、双游标 `time_created`+`time_updated` 增量读
  （只看 created 会漏掉 tool 的完成态），callID+status 去重。这是「1 小时任务全程
  静默」的正解：无需上游改造即可实时出进度。
- **去重 bug 的教训**：`yield chunk` 写在循环外，跳过逻辑只作用内层，导致实时进度
  推过后结果里同一 reasoning 重复出现。改成纯函数 `_zhanlu_filter_chunks()` 逐帧
  重组 + 测试固化。凡「转发 + 过滤」的流处理，逐帧重组比就地 continue 可靠。
- **断开 ≠ 停止**：`asyncio task.cancel()` 只取消包装，线程池里的 `adapter.chat`
  仍阻塞在 HTTP 上，Kilo 已下发的命令照跑；重试又新建 session → 新旧命令并行。
  从 zl.exe（Nuitka 打包）内嵌 SDK 提取到 `POST /session/{id}/abort`，已在客户端
  断开时自动调用。通用经验：取消链路必须一路贯通到真正的执行体，否则只是「不再听」。
- **手动 abort 的坑**：鉴权密码在 serve 进程环境/内存里（自生成）；session id 必须用
  完整值，截断尾部会让 abort 返回 404。

**三、渲染层：客户端是黑盒，用实验逼近**
- Trae 把 `reasoning_content` 固定渲染成单行状态提示（auto-router 尤其如此），正文区
  `delta.content` 才按 Markdown 多行渲染 → 进度最终改走 content 双通道
  （reasoning 保留、content 多行，`ZHANLU_PROGRESS_AS_CONTENT` 可回退）。
- **回传污染**：content 进度会被当助手正文回传历史、挤掉真实指令并误导 Kilo
  （很可能就是「模型循环」诱因）。用 `<!--zl-progress-->` 标记包裹 + 回传时
  `_strip_progress()` 剥离。双向数据流一定要考虑「发出去的东西会被回传」。
- **Markdown 渲染的三个坑**：① Windows 命令输出是 GBK，按 latin-1 解成乱码，叠加
  ANSI 光标码与 PowerShell CLIXML 噪声 → `_fix_mojibake()` + 清理，命令/输出包进
  code fence；② CommonMark 要求闭合围栏独占行，围栏紧贴 HTML 注释会导致代码块不闭合、
  标记裸露在正文 → 标记帧前后加 `\n`；③ 外层围栏被工具输出自带的 mermaid 代码块
  （同为三反引号）提前闭合 → 围栏长度自适应（`max(3, 最长反引号串+1)`）+ 正则行首
  锚点/反向引用，只按同长度成对围栏切块。
- 正文通道切片无收益（Markdown 把连续 delta 拼接后统一渲染），已从 24 字切片改为
  整段一帧，减少 SSE 帧数与中间态重排。

**四、协作与发布纪律（用户明确要求，长期有效）**
- 所有改动严格隔离：`adapter.kind=="zhanlu"` 且 `stream=True` 路径，其他通道
  （mobilework / official）一行未改；心跳、进度、abort 均是 zhanlu 专属。
- Token 统计**永不重置**；重启需单独授权；提交 / 推送另行授权，不擅自执行。
- 每个修复都补独立测试脚本固化，并逐个跑全量测试脚本确认无回归（当前 34 个）。
- 进度内容**不打码**（IP / 路径 / 命令原文保留），只清编码与包裹格式。

**当前状态**：以上改动最终均已重启加载生效（最后 23:37 重启，PID 69688）；
未提交、未推送。

#### 3.9.4 600s 超时不等于任务结束（2026-12-15）

- **现象**：Trae → auto-router → zhanlu 的超长任务，中转「最近请求」只有
  `Zhanlu serve 超时`（latency≈600s、pt=0），没有成功记录。但 zhanlu.db 显示
  `ses_d8ac166...`、`ses_d8ab8332...` 的 part 一直写到 00:14~00:16（任务从
  23:49 起跑，远超 600s），说明 Kilo 任务并未结束。
- **根因**：心跳已解决客户端 90s 读超时后，`adapter._request()` 对**所有** zl HTTP
  调用都用通道级 `timeout=600`。而 `POST /session/{id}/message` 是长轮询：agent 执行
  期间上游一个字节都不回，`urlopen(timeout=600)` 到点抛 socket timeout；上层按失败
  记 `ok=False`，但 zl.exe 里的 agent 根本没收到取消。代理"放弃听"≠"任务停止"。
  600s 这个数字是中转自己设的，不是 zl.exe 的任务上限。
- **修法（仅 zhanlu）**：给 message POST 单独加 `long_task_timeout`（默认 86400s/24h，
  配置可覆盖）；`_request(..., timeout=...)` 显式透传给 `urlopen`。建连/短请求/GET
  历史仍用普通 `timeout`，不受影响。这样 POST 一直等到 agent 真正收尾，成功记录与
  token 按真实 `info.tokens.input/output` 入账；只有用户在 Trae 停止时才由底层
  `/abort` 结束任务。
- **配置面**：`config_editor` 增加 `long_task_timeout` 校验；管理页 zhanlu 编辑器加
  「长任务等待(秒)」字段（默认 86400），`config.example.json` 同步。普通 `timeout`
  仍保留 600，用于短请求，语义不再混淆。
- **重启插曲**：用 `BridgeService().restart()` 重启时，`_pid_on_port()` 里
  `subprocess.run(..., text=True)` 按 UTF-8 解中文 Windows 的 `netstat` 输出，抛
  `UnicodeDecodeError` 后 `.stdout` 为 None，stop 卡在旧 PID 没杀掉。已加
  `encoding="utf-8", errors="replace"` 和 `or ""` 兜底（ASCII 的端口/PID 不受影响）。
- **断开/abort 诊断日志（2026-12-15 00:58 补）**：给 zhanlu SSE 的 `finally` 与
  `abort_session()` 加了 `pool.routes` / `pool.zhanlu` 日志：建 session 记 sid、
  SSE 生成器被关闭记 `SSE disconnect`、abort 调用记 begin/ok/failed。不触发就说明
  客户端 TCP 没断（Trae「结束对话」不等于关闭 HTTP 连接）；触发会写进 `pool.err.log`
  与管理页内存日志。
- **状态**：代码已改，测试 `tests/test_zhanlu_kilo_long_wait.py` 14 PASS；00:33:51 已重启
  （PID 60476），healthz 200，模型列表正常（auto-router 与两个 zhanlu 模型 @zhanlu）。
  未提交；旧 PID 69688 的两个 zl.exe 已随重启回收，当前只剩新服务自起的一个。

#### 3.9.5 「停止后继续」自动清理同一对话旧任务（2026-12-15）

- **现象与根因**：Trae 点「停止」只是停止 UI 消费，**不关闭 SSE 的 TCP 连接**。
  用 1s 采样跟踪（连接状态 + 会话 part + 中止日志）复现两次：会话
  `ses_d8a7ccb6...`、`ses_d8a4cf4e...` 在点停止后，Trae 连接始终 `ESTABLISHED`
  （`conns=3`），8090 上没有任何 CLOSING/CLOSE_WAIT/新请求，服务日志也没有
  `SSE disconnect` / `abort`；part 与 `progress.log` 继续稳定增长直到 45 步跑完。
  Starlette 1.10 的 `is_disconnected()` 只查 ASGI 队列里的 `http.disconnect`，
  该事件由 uvicorn 读到 socket EOF/RST 才发；连接没断就永远等不到。SSE 又是
  单向协议、客户端不推心跳，服务端写 7 字节 `: ping` 也不会报错。
  **结论：靠中转侧被动检测无法做到「点停止立即停」**，这是客户端行为 + 单向
  协议决定的，不是代码 bug。
- **可行替代**：在下一次请求到达（「继续 / 重试」）时，清理同一对话仍在跑的旧任务。
  中转每次 `chat()` 都 `_new_session()` 新建 Kilo session，不复用；连续性靠
  `_messages_to_parts()` 重放 Trae 的完整 messages 历史。所以「新建会话」正是
  识别并清理旧任务的时机。
- **对话识别**：请求里没有对话 ID（OpenAI 协议不带，Trae 没加自定义头），
  `client_ip` 全是 127.0.0.1、亲和 key 也是 `auto-router|127.0.0.1`，**所有对话
  共用一个 key**。`zhanlu_diag.jsonl` 显示同一对话重发时逐条消息长度序列一致、
  不同对话不同，因此用 messages 逐条规范化 hash 序列作为「对话指纹」。
  规范化：content 为 list[text] 时拼文本；assistant 正文剥离
  `<!--zl-progress-->...<!--/zl-progress-->`（中转注入、回传时可能带/不带）。
  **注**：此处「逐条 hash 序列」的粒度后被实测证伪并改为文本前缀，见 3.9.6。
- **安全硬规则**（用户明确要求：a、b 都有后台任务时，在 a 点停止再继续，
  **绝不能杀掉 b**）：
  - 候选 = 活跃会话中指纹是本次请求的**严格前缀**（候选长度必须小于本次），
    且候选指纹长度 >= 2（排除只有 system 的通用前缀）。
  - 恰好 1 个候选 → abort 它；0 个（历史被改写/首条不同）或 >= 2 个
    （a、b 同提示词并列）→ **一个都不 abort**。
  - 「严格」不能放宽成允许等长：同一对话「继续」必然在历史末尾追加内容
    （被中断的 assistant 半截 / 续接指令），所以新请求一定更长；若允许等长，
    两个用相同提示词先后发起的独立对话会被后到者误判成前者的「继续」而误杀。
  - 失败模式固定为「漏清（旧任务多跑一会）」，绝不变成「杀错会话」。
- **实现**：新增 `app/zhanlu_kilo_sessions.py`（`fingerprint()` + 线程安全的
  `SessionRegistry` + 进程内单例 `ACTIVE_SESSIONS`）。`chat()` 在 `_ensure_server()`
  之后、`_new_session()` 之前按严格前缀匹配并 abort 唯一旧会话（先结束后继续），
  随后 `register(sid, fp, self.abort_session)`；登记时绑定**创建该会话的
  adapter 的 abort 方法**（多通道各有自己的 zl serve 端口/口令）。
  `try/finally` 保证正常、异常、被 abort 三条路径都 `finish(sid)` 注销。
  abort 走既有 5s 短超时尽力而为，失败不阻断本次对话，只记 warning。
- **配置**：`auto_abort_stale`（bool，默认 true），`config_editor` 校验、
  管理页 zhanlu 区复选框、`config.example.json`、实际 `config.json` 均已同步。
  关掉即恢复纯被动等 TCP 断开。其他通道零改动。
- **测试**：`tests/test_zhanlu_kilo_stale_abort.py` 44 项，重点固化 a/b 双活跃只清 a、
  同提示词并列不清、等长平级请求不清、历史改写不清、先 abort 后 new_session、
  异常路径仍注销、开关关闭不清理。全量 36 个测试脚本通过。
- **真实端到端验证（2026-12-15 08:18，PASS）**：重启后直接发两个真实长任务
  （a/b 首条 user 不同，各执行 `Start-Sleep 40`），再发 a 的「继续」请求
  （a 历史 + assistant 半截 + 「继续」）。日志 `stale match chosen` /
  `stale cleanup begin` / `stale cleanup abort ok=True` 全部只指向 a 的 sid；
  a 的 part 为 `tool error`（确被中断），b 的 part 为 `tool completed` +
  `step-finish` + 最终正文（完整跑完 40s，全程无 error、未出现在任何清理日志）。
  验证结束 abort 掉本次全部 session，25s 后 part 无新增，`healthz=200`。
  注意：Kilo 的 tool part 在 `Start-Sleep` 期间不推进 `time_updated`，存活判据
  要用「最终 tool completed」而不是「采样窗口内时间戳推进」，否则会误判。
- **已知副作用 / 边界**：abort 异步生效（返回 true 后 agent 还要收尾，实测多一条
  `tool error`），新旧 session 有几秒重叠；被清理的旧请求 SSE 连接未断，`finally`
  不走「客户端断开」分支，可能记一条内容不完整的记录；同提示词或历史被改写时
  保守不清理。上述验证用的是构造请求，Trae 真实「继续」按钮的历史形态仍建议
  再观察一次日志 `stale match / stale skip` 确认命中。**该实测已于 09:03 完成，
  结论是踩空，修复见 3.9.6。**

---

#### 3.9.6 Trae 真实「继续」形态导致指纹踩空及修复（2026-12-15 09:03~09:10）

- **实测经过**：用户在 Trae 单会话 a 发长任务（09:01:48，`ses_d88c7b044ffe40PUthp10hYB4c`），
  点终止后在同一会话发「继续」（09:03:09，`ses_d88c6763effevEz6GxF3FrTch0`）。
  日志 `stale skip: req_fp_len=2 candidates=0 (need exactly 1)`，两个会话
  都在跑：09:06 时 a 35 parts、继续会话 27 parts，均 `tool running`；
  `progress.log` 交错写入到 `step=10/45`，**新旧并行，自动清理未生效**。
  无 b 会话，与「防误杀保护」无关，纯粹是匹配粒度错。
- **证据（DB 首个 text part 逐字比对）**：a 的文本 37467 字符，继续请求 38281
  字符，**a 全文是继续请求的完全严格前缀**，多出的 814 字符是
  `\n\n[Request interrupted by user]` + `<system-reminder>…` +
  `<user_input>\n继续\n</user_input>`。诊断日志 `zhanlu_diag.jsonl` 也显示
  `n_msg` 前后都是 2，`lens` 由 `[15053, 22405]` 变 `[15053, 23219]`。
  **结论：Trae 的「继续」不追加新 message，而是把中断标记与「继续」塞回
  原来那条 user 消息末尾。** 按「messages 逐条 hash 序列 + 条数严格前缀」的
  旧指纹必然 candidates=0（条数不变、第 2 条 hash 已变）。
- **修复**：`app/zhanlu_kilo_sessions.py` 的 `fingerprint()` 改为返回**规范化文本流**
  （`role\x00content` 用 `\x00` join，**末尾绝不加分隔符**——否则旧文本末尾的
  `\x00` 会破坏同条 user 追加的前缀关系，这是改第一版时又踩到并修掉的坑）。
  `pick_victim()` 用 `cur.startswith(cand)` + 严格更短判定。
- **新增形态判定 `_is_continuation()`**（防误杀的关键补丁）：末尾不加分隔符后，
  「b 的提示词恰好以 a 的提示词为前缀」在纯文本层也会成立。要求追加段满足
  两种形态之一才算续接：① 追加了新消息（`\x00<role>\x00` 边界）；
  ② 含 Trae 中断/续接标记（`[Request interrupted by user]` / `<user_input>`）。
  平级提示词的普通延长一律不算，`MIN_FINGERPRINT_LEN=200` 继续排除健康探测。
  「严格更短 + 唯一候选 + 0/≥2 不清」三条硬规则不变。
- **测试**：`tests/test_zhanlu_kilo_stale_abort.py` 扩到 66 项，新增 [G] 组固化
  09:03 真实形态（同条 user 追加、条数不变）、a/b 双活跃只清 a、同提示词并列、
  等长平级、**前缀式平级延长不误杀**、不同续接指令仍命中，以及 `chat()`
  集成走真实形态的 abort→new_session 顺序。全量 36 个测试脚本通过、
  `py_compile` 通过、实际 `config.json` 校验 0 错误。
- **真实端到端复验（09:20，PASS）**：用**同条 user 追加中断标记**的形态重跑
  a/b 双长任务 + a「继续」。`stale match chosen` / `stale cleanup begin` /
  `stale cleanup abort ok=True` 全部只指向 a 的 sid；a 的 part 为 `tool error`，
  b 为 `tool completed` + `step-finish` + 最终正文（完整跑完 40s、无 error）。
  验证结束 abort 掉本次 3 个 session，25s 后 part 无新增，`healthz=200`。
- **状态**：09:19:12 重启生效（PID 85204），日志字段已从 `fp_len` 变为
  `chars` / `req_chars`，可据此判断是否加载新代码。`auto_abort_stale` 仍为
  true，配置与 Token 未动，未提交、未推送。

#### 3.9.7 Trae 云端定时重放长任务：确诊与 A+B 双重防护（2026-12-15 11:22~11:53）

**现象**：不发任何新指令、不切会话、不动窗口，长任务跑到约 5 分钟时 Trae 突然
多出一个「思考中」，后台出现第二个、第三个同样的任务（progress.log 出现多套
step 序列交替，还被新任务初始化清空）。

**确诊证据（只读探针 `zhanlu_replay_probe.py`，11:08:54~11:48:55）**：
- 三条请求 `lens=[15053,17097]`、`chars=32163` 逐字相同：11:22:18.349 /
  11:27:34.151 / 11:32:50.464，间隔 315.80s / 316.31s；`followup=False`、
  无新增 message。每次都是 Trae CN.exe **新端口**（45304→54215→56773）、
  新 sid、新 stream_id，model 名会变（v4.1-flash → latest-flash，独立重新选路）。
- 两次重放时刻的 `window1/renderer.log` 几乎空白：无 `chat sendMessage`、
  无 `MetadataHandler`、无 `tryResumeSubscription`、无 `sessionChanged`。
  最后一次 metadata 是 11:22:17，重放没产生新 turn —— 同一个 in_progress
  turn 被后端重试，与 UI 层操作、窗口焦点、切会话、「思考当正文」都无关。
- `MetadataHandler` 原始记录：`agent_task_service_strategy:"cloud_agent"`、
  `status:"in_progress"`、`chat_process_version:"v4"`、`base_url` 指向 8090：
  任务由 Trae 云端编排，本地只是代理 LLM 请求与执行工具。
- **~300s 看门狗**：Trae 记 `svr_06_platform_first_token_timing:15099` →
  首个有效帧约 11:22:33.447，到 11:27:34.151 恰好 300.704s；第二次
  11:27:34.151+15.1s 首帧 → 11:32:50.464 恰好 301.214s。所以 316s 周期 =
  300s 静默超时 + ~16s 首帧延迟。交叉验证：10:42 那轮 89s、10:53 那轮约
  257s 都未跨 300s，均未重放。
- **为何静默 5 分钟**：zhanlu 的 `part` 表在 `Start-Sleep` 期间不更新（原会话
  parts 只到 11:22:29 `tool running`），`ZhanluKiloProgress.poll()` 双游标读不到
  新行，`_emit_progress` 不发帧，`gen()` 每 15s 只 yield `: ping`（SSE 注释帧）。
  注释帧能重置 socket 读超时（当初修 4028 靠它），但**不是有效 `data:` 事件**，
  云端看门狗不认。
- **正面反证**：11:32:50 那个会话的模型自发改成「分批 + 分离进程 + 每次约
  5 分钟轮询监控」，parts=56、一直更新到 11:45:50，**最大静默 242.1s**，
  从未跨过 300s，此后到探针结束没有第四次重放。说明「让流不静默」有效。
  （也不能完全排除「重试上限 2 次」，但 300s 阈值与数据更贴合。）

**历史数据佐证**：`zhanlu_diag.jsonl` 里同 `lens` 形态的重复间隔集中在
90.04 / 213~219 / 421.83 / 479.94 / 603.00~603.03 / 1005.74 秒，属分档重试 +
处理开销，不是单一 1000s 阈值。

**方案 A（兜底，`zhanlu_kilo_sessions.py` + `chat()`）**：
`select_duplicate(fp)` 找「指纹完全相等 + 长度 ≥200 + 会话年龄 ≥120s + 恰好
1 个候选」的活跃会话；命中时 `chat()` 直接返回**空终态**（`_duplicate_result`，
空 content + finish_reason=stop、usage 全 0），不建 session、不调 `/message`、
**不 abort 任何已有会话**。年龄门槛与唯一候选是「宁可漏、绝不误拒/误杀」的
保护：用户手动在 a/b 两会话短时间内用同一提示词不会被拦。开关 `dedupe_replay`
（默认 true）。注意去重路径不调 `on_session`，`session_id[0]` 保持 None，
SSE `finally` 不会误 abort 原任务。

**方案 B（治本，`routes.py`）**：
`silent_keepalive_sec`（默认 60s，0 关闭）。`gen()` 记 `last_data`（上次有效
`data:` 帧时刻），进度帧会刷新它；静默超过阈值时补一帧
`_keepalive_content_frame()`，文本包在 `<!--zl-progress-->` 标记块内，走
content 单通道、不设 `pushed_reasoning`。标记被 `fingerprint()` 与
`_strip_progress()` 剥离，不污染对话指纹与 Kilo 上下文；`completion_parts`
只在 usage 全 0 时用于估算，正常 zhanlu 成功路径有真实 tokens，不受影响。
日志关键字 `zhanlu silent keepalive` 可验证生效。

**配置链路**：`config_editor`（`dedupe_replay` bool / `silent_keepalive_sec` float
min=0）、`admin.html` 两个控件 + hint、`config.example.json`、实际 `config.json`
都已补齐；Token 未动，不改记账口径（用户明确要求终止/被拦都不单独开口径）。

**测试**：`tests/test_zhanlu_kilo_stale_abort.py` 加 [H] 组 16 项（82 PASS），
`tests/test_zhanlu_kilo_heartbeat.py` 加 [K] 组（27 PASS）。
止血：11:53:37/38 对两个重放 sid 调 `/abort` 返回 true，part 落
`tool error 'Tool execution aborted'`，原任务未受影响。

#### 3.9.8 A+B 实测、保活降噪与进度双通道开关（2026-12-15 13:02~14:31）

**上线验证**：13:02:15 重启（PID 94168），启动日志出现 `duplicate skip` 即新代码
已加载。13:11:13 真实长任务（40 轮 × 15s）上 B 按 60s 节奏发 9 帧保活
（13:12:28~13:20:28），`REPLAY!!!` 0 条、无新 sid、端口 52813 未变，40/40 正常
收尾；A 的 `duplicate match` 未被触发（B 已把重放掐在源头）。

**保活文本的代价与降噪**：保活帧是中转本地拼的 `data:` 帧，不经过模型、
不进 `completion_parts`，零上游 token；文本包在 `<!--zl-progress-->` 标记块内，
`_strip_progress()` 与 `fingerprint()` 都会剥离。14:13:51 那轮是 B 上线后第一次
带着保活历史回来的真实请求（DIAG 多出 3089/1086 两条消息），实测写进 Kilo 的
parts 共 36062 字符、`[进度]` 0 处、`<!--zl-progress-->` 0 处 —— 剥离链路端到端
生效。真正代价是 Trae 正文区/云端历史多一份显示文本（单帧 83 字符），故
14:09:51 走管理页保存接口把 `silent_keepalive_sec` 60 → 240 热重载（未重启，
密钥与 Token 未动）；14:17:04 那轮 20 轮 × 15s 只发 1 帧
`silent=240.1s elapsed=255.1s`，仍覆盖 300s 看门狗点，无重放。

**「思考能折叠了、又重复出现在正文」**：不是回归，是两处老兼容开关叠加。
`ZHANLU_THINKING_MODEL_NAME="deepseek-reasoner"` 一直伪装推理模型名，早期
Trae 不认、把 `reasoning_content` 压成单行，才加 `ZHANLU_PROGRESS_AS_CONTENT`
把同一段进度再推一路 content 以便多行显示；现在 Trae 认了这个推理名、思考
渲染成可折叠块，正文那份就成了重复。Trae CN.exe 修改时间 12-14 16:24 未变，
更可能是云端渲染开关/缓存生效。

**改法（配置项，可热重载切回）**：新增 zhanlu 通道配置 `progress_as_content`
（默认 **false**）。`ZhanluKiloAdapter.progress_as_content` 承载，
`routes._zhanlu_stream_with_heartbeat` 按当次请求的 adapter 用
`getattr(adapter, "progress_as_content", ZHANLU_PROGRESS_AS_CONTENT)` 读取，
`_emit_progress` 据此决定是否补 content 帧；模块常量作为无该属性时的回退，
也改为 False。因为值挂在 adapter 上、`apply_config` 会整池重建，**管理页保存
即刻生效，之后切换无需重启**。链路：`config_editor`（bool，默认 false）、
`admin.html` 控件 + hint + 填充/保存、`config.example.json`、实际 `config.json`。
关闭后只走 `reasoning_content`；`_keepalive_content_frame()` 是独立路径，240s
保活与 300s 看门狗防护、A 的去重、abort 逻辑、token 口径全不受影响。

**测试**：`test_zhanlu_kilo_progress_slice.py` 32 PASS（F7 改为断回退默认与 adapter
读取）、`test_zhanlu_kilo_heartbeat.py` 加 [P] 组 6 项（33 PASS）、
`test_zhanlu_kilo_stale_abort.py` 加 [I] 组 9 项（91 PASS）；36 个脚本全通过，
`py_compile` OK，实际配置校验 0 错误。代码改动需重启加载，未提交、未推送。

#### 3.9.9 模型名统一为「模型名@通道」+ zhanlu 内置化（2026-12-15）

**问题**：zhanlu 早期把通道名当模型名前缀塞进模型 id，池子再追加 `@通道`，
对外成了「通道名-模型名@通道」；其他供应商都是
`模型名@供应商`（如 `dsv4.1-flash@mobilework`）。模型名重复带来源信息，且和
「模型身份 = 模型名 + 供应商」的口径冲突。

**改法**：彻底删除「模型名前缀」机制，只保留裸模型名。
- `ZhanluKiloAdapter` 去掉 `name_prefix` 参数/属性，`list_models()` 上报裸名，
  `_resolve()` 直接按裸名或 `moma/xxx` 查表；`from_config` 不再读该字段。
- `model_probe.probe_zhanlu_kilo`、`config_editor._validate_channel`（保存时
  `pop` 掉历史残留字段）、`admin.html`（删除输入框/填充/保存/hint）、
  `config.example.json` 同步；运行中配置删掉该字段、model_pool 的 4 个条目去前缀。
- **统计迁移**：磁盘 `token_ledger.json` 的 `by_model` 里 zhanlu 通道的旧明细
  一次性改名并合并（同键只累加明细、总量字段一字未动），
  `scripts/migrate_ledger_names.py` 执行；`TokenLedger._load()` 另有按
  「通道 id + 连字符」动态识别旧名的幂等归一兜底，防运行中的旧进程写盘回写。
  实测 4 条明细改名后总量、明细合计均不变。
- 对外经 `aggregate_models()` 变成 `deepseek-v4.1-flash@zhanlu` 等；请求侧
  `parse_model_ref()` 切出 `base_model` 与 `cid_hint=zhanlu`，`call_body.model`
  仍是裸名，`_resolve()` 命中 `moma/xxx`，链路无变化。

**内置通道**：`config_editor.PROTECTED_KINDS` 与 `admin.html` 的
`PROTECTED_KINDS` 加入 `zhanlu`。与 mobilework 一致：可改名（id/name）、
可启停，不可删除或改类型；前端隐藏删除按钮并禁用类型下拉，后端按 kind
计数兜底拦截。理由：管理页没有新增 zhanlu 通道的入口，删掉后
`zl_path` / `agent` / `variant` 等专属字段无法重建。

**variant=none 与两个防护的关系**：见 3.9.2 的 variant 条目；
`silent_keepalive_sec`（B，预防）与 `dedupe_replay`（A，兜底）**建议同时开**：
保活把「无有效 data 帧」的静默打断在 240s，早于 Trae 云端约 300s 看门狗；
但保活可被关掉/调大、网络重连或其他客户端重试仍可能原样重放，A 的命中条件
极严（指纹完全相同 + 长度≥200 + 年龄≥120s + 恰好 1 候选），误杀风险低，
保留只是多一层保险，正常路径不会触发。实测 B 生效期间 A 全程未命中。

---

#### 3.9.10 管理页供应商身份配色（2026-12-15）

**问题**：多个表格都用 `badge info` / 状态色显示供应商 id，一列里所有供应商同色，
且身份色与「成功/警告/失败」的状态色混用，扫表时分不清哪条属于哪个供应商。

**改法**（仅 `app/ui/admin.html`，后端零改动、刷新页面即生效）：
- `_PROVIDER_COLORS` 12 色板 + `ensureProviderColors(ids)`：按 cid **排序后依次分配**
  稳定色号，不哈希取模（哈希会撞色，与「来源程序配色」同一教训）；新 id 出现时
  全表按排序重排，同一批数据里不同供应商颜色必然不同。前 8 色刻意避开
  `badge.ok/warn/err` 的绿黄红，避免身份色被误读成状态。
- `providerBadge()` 输出「底色/字色 = 供应商身份」，状态信息不丢：概览资源池 badge
  与配置页资源池 chip 的状态小字用 `providerStateFg()` 的状态色，
  chip 的 `st-*` 类保留供样式/调试，底色由 inline style 覆盖。
- `loadOverview()` / `loadConfig()` / `loadRecent()` 先汇总 adapters、model_pool、
  token 明细、recent 的 source/fallback_from 建色表，所有列表共用：
  概览模型资源池 / Token 用量 / 供应商状态、请求历史、配置供应商列表 /
  资源池 chips / 模型检测下拉与结果表、降级自标注。
- `renderTokenByModel()` 保持自包含（可按函数名抽到 node 单跑）：
  第三参数 `colorMap` 传全局色表，未传时函数内用局部色板兜底。

**验证**：`node --check` OK；取真实 `/admin/api/overview` 与 `/admin/api/config`
数据在 node 里桩跑渲染，8 个供应商 8 种底色，7 类列表 + 检测下拉/结果表的
cid→底色与全局色表全部一致；36 个 Python 测试脚本全通过。

---

#### 3.9.11 两日 zhanlu 关键经验总览（2026-12-14~15）

3.9.2~3.9.10 是逐条变更与实测记录。本节只留**可复用的判据、索引与常识校准**，
细节回查对应小节；3.9.3「四、协作与发布纪律」长期有效，这里只列增量。

**一、索引：现象 → 结论 → 出处**

| 现象 | 关键结论 | 详见 |
| --- | --- | --- |
| 4028 / 90s 断开 | 客户端读超时，SSE `: ping` 每 15s 保活即可 | 3.9.3 |
| 600s 报超时但任务还在跑 | 中转自己的 `urlopen` 超时；`POST /message` 单列 86400s | 3.9.4 |
| 点「停止」后后台继续 | TCP 不断、SSE 单向，服务端无法被动检测；只能下次请求时清理 | 3.9.5 |
| 「继续」时新旧任务并行 | Trae 把中断标记塞回同一条 user；改用文本流严格前缀 | 3.9.6 |
| 不动窗口也自动重发长任务 | Trae 云端约 300s 无有效 `data:` 帧的看门狗，~316s 逐字重放 | 3.9.7 |
| 思考折叠后正文重复 | 两处老兼容开关叠加，`progress_as_content` 可热重载关掉 | 3.9.8 |
| 模型名带 `zhanlu-` | 统一裸名 + `@通道`，统计明细跟着改名不重置 | 3.9.9 |
| 各列表供应商同色 | 按 cid 排序分配稳定身份色，状态色留给状态小字 | 3.9.10 |

**二、最容易重犯的判据（记口诀，别再靠直觉）**
1. **三种超时不能混**：客户端读超时（90s）→ 心跳；中转总超时（600s）→ 长任务专用超时；
   Trae 云端看门狗（300s）→ 有效 `data:` 帧。**`: ping` 是注释帧，只保 socket，
   不重置云端看门狗**，这一种曾被误当成万能保活。
2. **断开 ≠ 取消**：`task.cancel()` 只停包装，必须一路贯通到 `POST /session/{id}/abort`；
   同理「代理放弃听」不等于 agent 停了（600s 那次就是）。
3. **判定"同一对话"用文本流严格前缀**，不用 messages 逐条 hash 序列；join 末尾
   绝不加分隔符，否则同条 user 追加会破坏前缀关系。
4. **宁可漏，绝不误杀/误拒**：清理与去重都要求「唯一候选」，0 或 ≥2 一律不动；
   失败模式固定为「旧任务多跑一会」，不变成「杀掉 b 会话」。
5. **双向数据流要考虑回传**：content 进度会被当助手正文回传，必须
   `<!--zl-progress-->` 包裹 + `_strip_progress()` 剥离，指纹计算也要剥离。
6. **先确认进程加载的是哪版代码**：PID 启动时间、启动日志字段
   （`fp_len` → `chars`）、`duplicate skip` 之类标记，比看聊天窗口现象可靠。

**三、安全与统计的三条硬规则**
- 清理旧任务：严格更短 + 唯一候选 + 长度 ≥2（`auto_abort_stale`）。
- 去重重放：指纹完全相等 + ≥200 字符 + 会话年龄 ≥120s + 唯一候选，命中返回
  **空终态**（不建 session、不调 `/message`、不 abort、不调 `on_session`）。
- Token **永不重置**，且 aborted / 被去重拦截都**不单独开口径**：真实消耗照计，
  人为终止算成功；改名只迁移 `by_model` 明细键、总量字段一字不动。

**四、常识校准（聊清了、但不需改代码）**
- **官方 Zhanlu 客户端不必常开**：登录态在磁盘
  （`~/.local/share/zhanlu/` 下 `auth_zhanlu.json`、`.zhanlu-auth.key`、
  `.zhanlu-device.json`、`zhanlu.db` 等），`zl serve` 自己刷新——可见
  `auth_zhanlu.json` 带 `.tmp` 原子写临时文件、`.auth-locks` / `.client-auth-locks`
  持续更新（12-15 16:28 仍在刷新）。GUI 只在首次登录 / 凭据过期重登时需要。
  当前 GUI（10608）、GUI 自起的 serve、pool 自起的 serve 三者并存，
  **尚未做关掉 GUI 的完全对照实验**。
- **Kilo 不是「思考完再执行」**：短思考 → 工具执行 → 再思考交替（抽样会话
  143 parts 中 reasoning 30 / tool 50 / step-start 31 / step-finish 31 / text 1）。
  中转把 reasoning 与 tool 进度**统一推 `delta.reasoning_content`**，正文只留最终
  回答与 240s 保活，所以「执行过程也算思考过程、下面没有其他输出」是映射设计，
  不是丢内容。
- **推理模型标志一直有效**：`deepseek-reasoner` 伪装名 Trae 始终认，进行中把思考
  压成单行且不可折叠、完成后才变可折叠块，是与 zhanlu 通道配合的渲染限制；
  用户明确决定保持这个状态。
- `variant=none` 是「不启用模型变体、用默认参数」的哨兵值，**不是关闭思考**（3.9.2）。
- 保活文本是中转本地拼的帧，**零上游 token**、不入 Kilo parts，但会显示在 Trae
  正文/云端历史，故 `silent_keepalive_sec` 由 60 降到 240 降噪（仍早于 300s 看门狗）。

**五、配置与发布纪律（新增教训）**
- **管理页保存会用「当前进程的代码」整份写盘**：15:46:44 一次保存把刚改好的裸名
  回滚成 `zhanlu-` 前缀，还改了资源池启停，因为服务仍是旧代码（旧 `_validate_channel`
  把空前缀回写成 `zhanlu-`）。与 3.13「改配置先停托盘再写盘」同源。
  **结论：代码改完必须先重启加载新代码，再动管理页保存；直接改磁盘配置前先确认
  运行进程已是新代码**，否则会被回写。16:05:49 重启后 `validate_config` 与磁盘幂等，
  回写路径才根治。
- 区分两种改动：**字段值**（`progress_as_content` / `silent_keepalive_sec` /
  `dedupe_replay` / `auto_abort_stale` 等）走 `apply_config` 整池重建，管理页保存
  即热重载；**代码结构**（`routes.py` / adapter 逻辑）必须重启加载；管理页 HTML
  每次请求读盘，刷新即生效。
- **运行基线（截至 12-15 16:27，易变项）**：`agent=build`、`variant=none`、
  `timeout=600`、`long_task_timeout=86400`、`auto_abort_stale=true`、
  `dedupe_replay=true`、`silent_keepalive_sec=240`、`progress_as_content=true`
  （用户 15:13 显式打开并决定保持，代码默认仍是 false）。4 个 zhanlu 资源池条目
  仍为停用态，故 `/v1/models` 当时只有 `auto-router`；`dsv4.1-flash@mobilework`
  被模型可用性极小探测（上游 HTTP 503）临时过滤，会自动恢复，与命名改动无关。
  账本总量 2058032745 / 30804160 全程未动。

**六、排障速查：证据源与日志关键字**
- **真实日志在 `%APPDATA%\llm-api-pool\logs\`**，不是项目内 `logs/`：项目里的
  `recent_requests.json` 是旧文件，早期据此误判过「请求记录消失」。
  主力证据：`pool.err.log`、`zhanlu_diag.jsonl`、`rc_trace.jsonl`、
  `~/.local/share/zhanlu/zhanlu.db`（WAL 只读）、`X:\Temp\zhanlu_*.log`（探针）、
  Trae `renderer.log`、TCP 端口/连接采样。
- 关键字：`SSE disconnect`（客户端 TCP 真断）、`stale match chosen` / `stale skip`
  （清理旧任务）、`duplicate match` / `duplicate skip`（去重，也是新代码加载标记）、
  `zhanlu silent keepalive`（保活帧）、`REPLAY!!!`（探针复现重放）、
  `配置热重载完成` / `通道已构建`（保存与重载）。
- **探针原则**：只读探针不改链路，用「请求逐字相同 + 新 TCP 端口 + 新 sid +
  renderer.log 空白」把云端重放与 UI 操作区分开；推翻「切会话 / 窗口焦点 /
  思考当正文」等猜测靠的正是这组证据，而不是逐个试 UI。

**七、协作纪律增量**（在 3.9.3「四」之上）
重启、提交、推送各自单独授权；进度原文不打码；尽量不点托盘；
不在被要求时以外罗列产出物；改动一律隔离在 `kind=="zhanlu"` 且 `stream=True`
路径，每个修复补独立测试并跑全量脚本（当前 36 个）。

#### 3.9.12 打字机：本地伪造逐字节奏（2026-12-15 20:xx）

现象：zhanlu 的思考与正文成块出现。三层成因——`POST /session/{id}/message`
一次性返回完整 JSON（`?stream=true` 亦然）；`_sse_chunks` 虽按 24 字切片，但同步
`for` 连续 yield、Starlette 一次 flush；`ZhanluKiloProgress.poll()` 每 15s 只给事件级
整段 part。**上游没有 token 级流**，故只能本地伪造时间分布（方案 A）。

- 通道新增 `typewriter_cps`（字/秒，0 关闭，默认 45），adapter 上
  `typewriter_frame_sec=0.05` 作为单一真相源；`_sse_chunks` 按 `cps*frame_sec`
  细切片，整段超过 `TYPEWRITER_MAX_SEC=12` 自动提速，避免任务结束后再拖几十秒。
- `routes` 结果帧循环里 `await asyncio.sleep(frame_sec)`，且用
  `_is_zhanlu_text_frame()` 只对带非空 content / reasoning_content 的帧延迟；
  role / usage / stop / [DONE] 与进度帧、静默保活帧都不经过，故
  `<!--zl-progress-->` 标记和自适应 Markdown 围栏不会被切碎
  （与历史上「始终一行显示」的 ANSI / 换行坑同类风险）。
- 只改 flush 节奏：`completion_parts` / `reasoning_parts` 拼接结果不变，token
  统计与请求历史口径不动；`dedupe_replay` 按请求指纹 + 会话年龄判定，与响应
  分帧时序无关；持续有效 `data:` 帧对 300s 看门狗反而是正向收益。
- 改动是**代码结构**，按本节「五」的纪律必须重启加载；字段值后续可在管理页
  热重载调整。

未做：B（每个新 part 就地匀速展开，需 1~2s 轮询 + 打字机缓冲队列）、
C（实测 `part` 表 reasoning.text 是否逐 token 增长，唯一不伪造的路径）。

#### 3.9.13 管理页显示并结束未完成的后台会话（2026-12-15 22:xx）

此前只能靠日志 `session registered / finished` 和只读查 `zhanlu.db` 判断
「哪个 zhanlu 任务还没结束」，要停还得手工按完整 sid 调 `/abort`。
现在把进程内 `ACTIVE_SESSIONS` 登记表暴露到总览页：

- `SessionRegistry.describe_active()` 只返回 `sid / chars(指纹长度) / age_sec`，
  **不把请求正文或 abort 回调送出进程**，按已运行时间倒序（最老的排最前）。
  `snapshot()` 旧格式不动，避免影响 `select_stale` 等既有调用与测试。
- `SessionRegistry.abort_sid(sid)` 按**完整 sid 精确匹配**，调用注册时绑定的那个
  `adapter.abort_session`（不同 serve 端口/口令不能混用）；成功后 `discard`，
  失败或异常则保留条目，让管理页还能看到并重试。绝不做前缀/模糊/批量 abort。
- `GET /admin/api/overview` 新增 `zhanlu_sessions` 字段，随总览 3 秒轮询刷新；
  新增 `POST /admin/api/zhanlu/sessions/{sid}/abort`（`_require_admin` 鉴权，
  400 非法 ID / 404 已结束 / 200 `ok=false` 带 error）。同步 `def` 由 FastAPI
  放进线程池，abort 自带 5s 超时，不阻塞事件循环。
- 管理页总览新增「后台任务」区块：会话 ID、供应商标签、已运行、请求规模、
  「结束任务」按钮；空态显示「当前没有未结束的后台任务」。结束前有自绘确认框，
  明确写出「只影响这一个会话，token 统计与请求历史不变」。
- 该接口只是把已有的 `/abort` 能力做成可见入口，**不改 token 口径、请求历史、
  任何配置，也不改变自动 stale 清理/重放拦截逻辑**。

注意：登记表是进程内内存，重启即空；管理页看到的是「本进程仍在等待响应的
zhanlu 会话」，`zl serve` 侧孤儿任务不在其中。改了 `admin_routes.py`，需重启生效。

补（2026-12-16）：为区分多个活跃会话，登记表增加展示用 `meta`。
`OriginResolver` 在请求刚进来时解析出的来源进程（如 `Trae CN.exe`）经
`chat_completions` → zhanlu 分支 → `ZhanluKiloAdapter.chat(origin=...)` →
`ACTIVE_SESSIONS.register(meta=...)` 落到登记表；`describe_request()` 从
messages 只提取 `caller / title / workspace / model`：
title 是**首条 user 消息剥离 `<system-reminder>` 等注入块后截前 80 字的任务摘要**
（OpenAI 兼容接口不传 Trae 官方会话标题），workspace 抓 `Default cwd`，便于按
项目区分。**元信息只用于管理页展示与日志，不参与 fingerprint / pick_victim /
select_duplicate 任何判定**，也不把请求正文送出进程。老式三参数 `register()`
仍兼容；`snapshot()` 格式不变。管理页新增「来源客户端」「会话标题 / 任务摘要」
两列，表头 title 说明摘要口径。夹具（FakeAdapter / SpyRegistry）同步跟上签名。

---

#### 3.9.14 空流判负与进度正文收尾（2026-12-16 15:27~17:21）

一个 2.5 小时的长任务跑完，结果完整落在 `zhanlu.db`（497 part、最终回复 1436 字），
Trae 却一个字都没显示：`errorCode=3003, errorMessage=llm response empty stream`。
时间线对齐后发现两个独立问题叠加：

1. **首次判负来自 Trae 云端**：15:57:37 首次 3003，比我们第一条 `replay dedup`
   日志早 4 秒。它在约 30 分钟处自行把 round 判成空流，随后自动重试
   （`Scheduling automatic retry` → `Setting agent message status to Failed`）。
   触发点在 Trae 侧，客户端日志只给出 empty stream 结论。
2. **重试循环来自我们的空响应**：每次重试的 messages 逐字相同（42811 字符），
   命中 `select_duplicate` → `_duplicate_result()` 返回**空 content + stop**。
   Trae 把「空 content」判成空流 → 自动重试 → 再次命中 → 再次空流。服务端日志
   16:00 后 `replay dedup` 24 次，与客户端 15:57/16:08 两轮 3003 精确对齐。
   **用户点「继续」只是拿到又一次空流**，而原任务一直在跑（17:21:33 才 finished，
   最终回复 1436 字完整落库），所以出现「总览页显示运行中、Trae 却报错」的分裂。

**修复**（`app/adapters/zhanlu_kilo.py`、`app/routes.py`）：
- `_duplicate_result()` 改为返回**非空 content**：一段包在 `<!--zl-progress-->...
  <!--/zl-progress-->` 里的短提示「重复的自动重试请求已跳过」。Trae 收到非空正文
  后 round 正常收尾，不再判 empty stream；标记让提示在下一轮回传时被
  `_strip_progress` 剥离、指纹里只剩空 assistant 段。
  - 这里**不能用**严格「带提示指纹 == 原指纹」：Trae 把提示作为 assistant 消息
    回传后，若指纹仍一致，「用户点继续」也会被判成重放、永远返回提示而卡死。
    留空段正是让「自动重放（逐字相同）命中、用户主动继续（多了 assistant）放行」
    两者分开的关键（测试断言刻意覆盖这两面）。
- 统计口径：`usage` 全 0 附加 `_dedup=True` 内部标记；`routes` 的 token 估算
  见到该标记时**不把提示文本估算成 completion token**（prompt 仍按原逻辑估算，
  与历史一致）。usage 不会发给客户端，只在本进程内传递，不影响上游协议。
- 同时收尾进度双通道：本轮把 `config.json` 的 `progress_as_content` 由 `true`
  改回 `false`（历史默认），
  进度只走 reasoning 通道，正文只留最终结果。之前双通道并行会让带反引号/
  hexdump/`…(截断)` 的进度块挤进正文，叠加打字机小 delta 反复重渲染，出现
  `<!--zl-progress-->` 半截标记和围栏乱入正文（「代码和文字混在一起」）。
  配置已备份为 `config.json.bak_before_progress_off_*`。

回归 `tests/test_zhanlu_kilo_dedup_notice.py` 18 项：非空提示/标记/usage/_dedup、
strip 后为空、逐字重放指纹一致 vs 带提示指纹不同、统计不虚增。

#### 3.9.15 zhanlu 直连通道（原 zhanlu1，2026-12-16）

**来源与当前身份**：方案最初来自外部交接文档 `HANDOFF.md`（用户自行引入，仓库未跟踪），
主张绕开湛卢客户端的 agent 中间层，用本机登录凭据直调上游 `aigateway` 的标准 OpenAI
接口。该文档的可用内容已全部吸收进本节，原文已于 2026-12-16 删除，不再保留。
实现完成后按用户要求做了标识对调：

| 通道 | 对外 id / 模型后缀 | 内部 `kind` | 当前状态 |
| --- | --- | --- | --- |
| 本地 Kilo CLI 桥接 | `zhanlu-kilo` / `模型@zhanlu-kilo` | `zhanlu_kilo` | 停用（冷备份） |
| 上游标准 API 直连 | `zhanlu` / `模型@zhanlu` | `zhanlu` | **启用、已实测** |

`kind` 命名经历了两步：2026-12-16 先只对调对外 id/后缀，内部 `kind` 暂留
`zhanlu`（Kilo）/`zhanlu1`（直连），因为 `routes.py` 的长任务心跳/打字机只认
`kind == "zhanlu"`；2026-12-17 彻底统一，`kind` 同步改为 `zhanlu_kilo`（Kilo）/
`zhanlu`（直连），并用顶层 `kind_schema = 2` + `_LEGACY_KIND` 做旧配置迁移
（见下文「kind 命名彻底统一」）。对外后缀取自 `cid`，所以换 id 就能换后缀，
不需要改核心路由。

---

**关键算法 1：本机凭据解密（`app/zhanlu_auth.py`）**

基目录 `~/.local/share/zhanlu`，另读 `%LOCALAPPDATA%\Zhanlu\computer-id`。
主密钥 `.zhanlu-auth.key` 必须是 **32 字节**，作为 AES-256-GCM key。
统一解密函数 `_dec(iv, data, tag, aad)`：base64 解码 `iv`、`data`、`tag`，
把 `data || tag` 作为 AESGCM 密文，AAD 按字段固定：

- `sessionId`：`auth_zhanlu.json` → `accounts.ecloud.metadata.iv/tag` +
  `accounts.ecloud.key`（密文），无 AAD。
- `profile`：`metadata.profileCipher.{iv,data,tag}`，AAD = `zhanlu-profile-v2`；
  解出的 `cloudSession` 可能是 JSON 字符串，要再 `json.loads`。
  取 `refreshToken`、`cloudBaseUrl`、`gateways`。
- `device`：`.zhanlu-device.json` 的 `{iv,data,tag}`，AAD = `zhanlu-device-v1`；
  解出 EC P-256 JWK（`d/x/y` 均 base64url）。

JWK 转密钥：把 `d/x/y` 解成整数，`(x,y)` 构造公钥，
`EllipticCurvePrivateNumbers(d, pub.public_numbers())` 构造私钥；
给 DPoP 头用的公钥 JWK 只含 `kty/crv/x/y`，**绝不带 `d`**。
解密失败统一抛 `DirectAuthError("凭据解密失败…")`，绝不把密文或异常原文带进消息。

---

**关键算法 2：自签 DPoP proof**

每段都是 `base64url(JSON) + "." + base64url(JSON) + "." + base64url(sig)`。

- header：`{"alg":"ES256","typ":"dpop+jwt","jwk":<公钥JWK>}`。
- payload：`htm` = 方法大写，`htu` = **实际请求 URL 一字不差**，`iat` = 秒级时间戳，
  `jti` = `uuid4().hex`（每次全新，防 `PROOF_REPLAYED`）；
  refresh 请求额外带 `zl_computer_id`；携带 access token 的请求额外带
  `ath = base64url(SHA-256(accessToken))`。
- 签名：`priv.sign(unsigned, ec.ECDSA(SHA256))` 默认给 **DER**；必须
  `decode_dss_signature` 拆出 r、s，各补成 32 字节大端再拼成 **P1363 裸签名（64B）**。
  直接把 DER 塞进去上游会 401 `INVALID_PROOF`——这是打通时最关键的一处。

---

**关键算法 3：refreshToken 换 accessToken 与轮换隔离**

- `POST {cloudBaseUrl}/api/client-auth/refresh`，头带 `DPoP`（含 computer id）、
  `X-Request-Id`，body 为 `{"refreshToken":…,"operationId":uuid4}`。
- 响应给出 `accessToken`、`accessExpiresIn`/`accessExpiresAt`，**并轮换 refreshToken**
  （旧 token 立即失效）。过期时间取 `now + max(60, accessExpiresIn)` 与
  `accessExpiresAt/1000` 的较小值。
- `access_token()` 在整个过程持 `RLock`：凭据只懒加载一次；缓存 token 距过期
  **大于 90s** 才复用，否则提前刷新，避免边界 401。
- 轮换结果原子写 `~/.local/share/zhanlu/.direct-token.json`
  （临时文件 + `os.replace`，best-effort `chmod 0600`），含
  `refreshToken/accessToken/accessExpiresAt/cloudBaseUrl/gateways`。
  **不回写官方 `auth_zhanlu.json`**：官方客户端若还在线，会互踢同一个轮换 token。
  代码保留 `writeback=True` 扩展位，但当前无调用方。
- 模型请求头：`Authorization: DPoP <accessToken>` + `DPoP: <含 ath 的新 proof>` +
  `X-ZL-Credential-ID: official`。网关取 `gateways` 中 official 的 `baseUrl`，
  缺省 `https://ecloud.10086.cn/api/query/aigateway`。

---

**关键算法 4：直连适配器（`app/adapters/zhanlu.py`）**

- `POST {gateway}/v1/chat/completions`，body 为标准 OpenAI 格式；
  短模型名映射到 `moma/xxx`（如 `deepseek-v4.1-flash` → `moma/deepseek-v4.1-flash`），
  同时移除路由层私有字段 `pool_channel`。
- 流式：上游 SSE 按 4096 字节块原样 yield；非流式：解析 JSON 并读 `usage`。
  没有 session、进度块、静默保活、abort、打字机——那些都是 agent 中间层的产物，
  直连响应本身就是标准 OpenAI 流。
- 错误分类：`HTTPError` 保留 status 与 body；401/403/429/5xx → `UPSTREAM_UNAVAILABLE`，
  其他 4xx → `UPSTREAM_REJECTED`；网络异常也归 unavailable，但只带异常类型，
  **headers/token 永不进异常文本**。
- `opener` / `http_post` 可注入：鉴权与适配器两组测试全程不触网、不用真实 token。

---

**脚本/模块命名统一（2026-12-17）**

通道标识与脚本名此前不一致：最早本地 Kilo CLI 桥接占着 `zhanlu` 这个名字，直连
落地时先叫 `zhanlu1`。改名后按内部 `kind` 对齐：

| 通道 | 适配器 | 鉴权/辅助 | 测试 |
| --- | --- | --- | --- |
| `zhanlu-kilo`（kind=`zhanlu_kilo`） | `app/adapters/zhanlu_kilo.py` | `app/zhanlu_kilo_sessions.py`、`app/zhanlu_kilo_progress.py` | `tests/test_zhanlu_kilo_*.py` |
| `zhanlu`（kind=`zhanlu`） | `app/adapters/zhanlu.py` | `app/zhanlu_auth.py`、`scripts/probe_zhanlu_credentials.py` | `tests/test_zhanlu_adapter.py`、`tests/test_zhanlu_auth.py` |

**kind 命名彻底统一（2026-12-17，二阶段）**

对外 id/后缀 12-16 已对调，但内部 `kind` 仍是 Kilo=`zhanlu`、直连=`zhanlu1`，
管理页/文档/测试里两个名字混用。按用户批准的方案把 `kind` 也统一：

- 新 `kind`：Kilo CLI 桥接=`zhanlu_kilo`、上游直连=`zhanlu`；`routes.py` 的心跳/打字机
  专属分支、`config_editor` 的 `CHANNEL_KINDS`/`PROTECTED_KINDS`/`KIND_LABEL`/
  `_validate_channel`/`_DEFAULT_TIMEOUT`、`factory._ADAPTER_KINDS`、`model_probe._PROBES`、
  `context_probe.measure_context`、`capability_probe`（Kilo 采信 `meta_for`）、
  `admin_routes.admin_probe_models`、管理页 `admin.html` 的字段区/文案/默认超时同步改。
- 旧配置兼容：`config_editor._LEGACY_KIND = {"zhanlu": "zhanlu_kilo", "zhanlu1": "zhanlu"}`，
  `normalize_legacy_kinds(cfg)` 只在顶层 `kind_schema != 2` 时迁移并写 `kind_schema = 2`。
  **不能靠推断幂等**：旧 `zhanlu`（Kilo）与新 `zhanlu`（直连）同名，所以必须用版本标记；
  `validate_config` 输出必带 `kind_schema`（否则保存后再加载会把直连误迁成 Kilo）。
- 启动迁移：`app.py::load_config` 做内存迁移并日志；`_migrate_config_file(CONFIG_PATH)`
  在启动时把磁盘旧 `kind` 迁移写回（`save_config` 自带 `.bak` 备份），随后 `load_config_safe()`。
  该项目根 `config.example.json` 已加 `"kind_schema": 2` 并写新 `kind`。
- 保留不改的 `zhanlu` 字符串：`token_ledger.py` 旧账本迁移（历史 key）、
  `zhanlu_kilo.py` 上游协议字段（`providerID=="zhanlu"` 等）、`/admin/api/zhanlu/sessions/...`
  Kilo 专属路由名、DEVNOTES 历史记录。
- `model_probe` 函数：`probe_zhanlu_kilo()` / `probe_zhanlu_direct()`。

---

**当前落地状态（2026-12-16 晚）**

- 已完成启用、真实短对话实测与托盘自愈重启：`deepseek-v4.1-flash@zhanlu` 返回
  HTTP 200、`X-Bridge-Source: zhanlu`、正文 `OK`、usage 36+14=50；
  `/v1/models` 对外暴露 `deepseek-v4.1-flash@zhanlu`，不再有 `@zhanlu1`。
- Token 账本归属随改名迁移：原 `zhanlu` 的 20,221,254 token → `zhanlu-kilo`，
  原 `zhanlu1` 的 55 token → `zhanlu`（总量不变）；迁移后实测 50 token 入到新 `zhanlu`。
- 管理页“检测模型”最初报 `未知通道类型 'zhanlu1'`：根因是 `model_probe._PROBES`
  只登记了 `zhanlu`。已补 `probe_zhanlu_direct()`，从直连通道保存的模型映射生成清单
  （不联网、不消耗 token），两个通道现在各返回 5 个模型且 `error=""`。
- 新增输出速度统计：流式按「请求发出 → 末个有效输出增量」计时（短回复若全落一帧，
  也能算进上游生成时间），非流式按整次请求；最近请求落 `output_tps`，管理页最近请求表
  与资源池模型标签显示 `xx.x token/s`，非流式响应头带 `X-Output-Tps`。token 口径仍用
  `usage.completion_tokens`，没有 usage 时沿用本地估算，不新增账本字段。
- 工厂、`config_editor`、`PROTECTED_KINDS`、管理页字段区、示例配置均已登记直连通道，
  并有红色风险提示。

**令牌生命周期与排障要点**（从外部交接文档吸收，原文已删除）

- accessToken 15 分钟；refreshToken 为滑动 30 天，每次 refresh 顺延 30 天。
  连续 30 天无任何刷新才会过期，需回湛卢客户端重新登录；客户端点退出、改密码或
  账号被强制下线也会立即失效，重新登录后本模块重新读取凭据即可接上。
- 刷新失败 `SESSION_EXPIRED` / `INVALID_REFRESH_TOKEN` 基本都是 refreshToken 被
  别处轮换：本模块不回写官方文件，因此不要同时跑官方客户端或其他直连脚本。
- 上游错误对照：`401 INVALID_PROOF` = `htu` 与实际 URL 不一致或 `ath` 不是当前
  accessToken 的 SHA-256；`401 PROOF_REPLAYED` = 复用了 `jti`，每次请求都要新
  proof；模型返回 400 多为账号未开通该模型；提示「文本长度超出模型最大限制」为
  上下文超限。响应里的 `request_id` / `trace_id` 可用于上游对账。
- 凭据三件套（`auth_zhanlu.json`、`.zhanlu-auth.key`、`.zhanlu-device.json`）等同
  同一账号会话，拷到另一台机器同样可用，但两处同时使用必然争用轮换的 refreshToken。

**风险（已知并接受）**：① 自签 DPoP 模拟官方客户端可能违反服务条款、有封号风险；
② 必须只启用直连通道、停用 `zhanlu-kilo` 与官方客户端作冷备份，否则 refreshToken
互踢、全部掉线。

回归：`tests/test_zhanlu_auth.py` 22 项、`tests/test_zhanlu_adapter.py` 18 项，
以及后台会话、去重提示、打字机、配置编辑等相关脚本共 9 组，全部 0 FAIL。

---

### 3.10 供应商可达性监测（health_monitor.py，2026-12-02 新增）

被动熔断只在真实请求失败后才动作；主动监测补的是「网络已经断了但还没人来请求」的窗口。
`HealthMonitor` 起一条 daemon 线程，启动时先跑一轮，之后每 `health_check.interval` 秒
调用每个适配器的 `health()`（official 只做 TCP+TLS、mobilework 查本地端口、web 查风控冷却），
**不打 chat 接口**。

- **迟滞**：连续 `fail_threshold` 次失败才置 `down=True`，连续 `ok_threshold` 次成功才恢复。
  单次抖动不会把模型从 `/v1/models` 摘掉；`peek` 式只读查询不消耗探针名额。
- **统一判据**：`ChannelPool.is_usable(adapter|cid) = adapter.enabled and is_reachable(cid)`。
  用在 `available()` / `tunnel_model()` 亲和钉住 / `pool_providers_for()` /
  `aggregate_models()` / `AutoRouter._entries()` / `admin_overview` 的资源池展示。
  这样配置停用和主动判定不可达走同一条过滤路径，不会再出现「裸名被已停用供应商误判歧义」。
- **`pool_providers_for` 过滤的意义**：它返回的是**对外可用**的供应商。之前返回原始登记列表，
  导致一个模型同时登记了启用和停用供应商时，裸名请求被误判成 `ambiguous_model`。
- **`factory.py` 必须统一写 `a.enabled = ch.get("enabled", True)`**：三个适配器的
  `from_config()` 签名各异，之前只有 web 的内部 guard 读了 enabled，official /
  mobilework 的基类 `enabled` 永远是 True——配置页勾选「停用」形同虚设，
  `/v1/models` 仍列出它们的模型。修好后配置里的停用才真正同步停掉其下模型。
- **显式 `@cid` 的优先级**：`routes.py` 里先校验目标供应商本身（停用 → 400 `unknown_channel`；
  不可达 → 503 `channel_unavailable`），再做资源池白名单校验。否则不可达供应商会被
  `pool_providers_for` 过滤掉，错误变成笼统的 `unavailable_model`，排障信息丢失。
- **恢复**：`down` 由 True 翻 False 时顺手 `breaker.record_success()` 清掉旧熔断，
  否则刚恢复的供应商还要等 `cooldown` 才能被用。
- **热重载**：monitor 持有 `get_pool` 回调读 `app.state.pool`，`apply_config` 只调
  `update_config()` 和重建池子，线程不重启；`auto_disable` 改动下轮立即生效。
- **避免重复阻塞**：管理页 3 秒轮询 `/admin/api/overview`，`pool.snapshot()` 对非 web
  供应商改用监测器缓存的 health，不再每次都做 TCP 连接；web 的 health() 是纯本地判断仍实时取。
- **手工触发**：`POST /admin/api/health/check`，body 可选 `{"cid": "..."}`，返回
  `{ok, checked, results, down}`；管理页总览「立即检测供应商」按钮走这个接口。
- **质量/速度**：不做主动 chat 探测（费用 + 风控）。速度观测 = `stats().avg_latency`（真实调用）
  与 `reachability.check_latency`（连接探测）；质量 = `stats().success_rate`，`best` 策略按它排序。
- **健康度/响应时长指标**：`check_one()` 每次累计 `probe_ok/probe_total`，快照带
  `health_rate = 存活/总数×100`（从未探测为 `null`）。`provider_runtime()` 与
  `admin_overview.adapters` 同步带出这三字段；`response_latency` 优先真实调用平均耗时，
  没样本退化为 `check_latency`，并用 `latency_source=real|probe` 标明来源，
  管理页供应商配置表与总览表据此显示。进程内累计，重启后从零开始。

### 3.11 模型级可用性（model_health.py，2026-12-02 新增）

供应商层的 `health()` 只证明网络通，不证明模型还在。本模块按成本从低到高分三层：

1. **清单核对**：定时复用 `model_probe.probe_channel()` 拉上游 `/models`，核对池内模型。
   只有 `source=upstream` 算权威；web 内置清单 / mobilework 配置表回退不算权威，
   避免「没有发现接口」被误判成「模型下架」。清单核对不花 token。
2. **真实调用统计**：`routes._log_recent()` 把每次调用结果喂给
   `ModelHealth.record_call(model, cid, ok, ...)`；虚拟模型用 `resolved` 里的真实模型名，
   `source=none` 不计样本。样本数 < `min_calls` 不判定，避免个别抖动打红模型。
3. **极小探测**（默认关闭）：对**没有真实调用样本**的模型发一次 `max_tokens=1` 的 chat。
   **权威清单存在也照样探**——jiutian 的 `/models` 会列出已无后端服务的模型，
   实际 chat 返回「所有指定模型均无可用提供商」，只靠清单会误判正常。
   `kind=web` 一律跳过——绝不为了探测触发网页桥接风控。后台轮询按
   `max(interval, 300)` 秒冷却，手工检测 `force=True` 强制重探。

状态：`ok / missing / failing / unverified / probe_failed / quota_exhausted / offline`。综合顺序为
**模型未就绪 > 额度耗尽 > 权威清单下架 > 成功率不达标 > 有样本即 ok > 探测失败 > 清单存在 > 探测成功 > 未验证**；
权威下架优先于成功调用记录；有新鲜真实成功样本（10 分钟内）时不再用极小探测推翻。

**额度状态卡死（2026-12-09 修正）**：探测报一次 2056 后，真实调用 1316 次全成功，
状态却一直是 `quota_exhausted`——根因是判定里 `quota_probe` 独立生效，
而 `check_all` 见真实调用新鲜就跳过探测，旧探测在 6 小时 TTL 内既压过成功、
又没法被复核。现在 `_judge_locked` 与 `check_all` 同口径：**存在新鲜真实调用时，
此前探测结论一律不参与判定**（额度/离线都适用）；调用过期后旧探测重新生效，
守卫不是无脑放行。另外 `force=True` 现在真的绕过「新鲜调用屏蔽 + 冷却」，
手工「立即检测」不再只是回显缓存。

**模型未就绪（offline）**：本地模型服务（strata 等）权重没加载完会返回
`This model is not ready.`。这是当前不可用，不是网络抖动也不是额度问题：
- 识别为独立状态并**无条件硬拦截**（`is_model_usable` 返回 False，动态选路 `SINK_STATES` 沉底），
  压过历史成功率——4 次成功 + 1 次 not ready 就是不可用，不能显示正常。
- 与额度一样不计入健康度 / 成功率分母，单独记 `offline_fail`；加载完成后下一次成功调用
  或极小探测成功立即解除，不用重置统计；没有新证据时 30 分钟 TTL 自动失效。
- **别把「真实调用样本」当永久免探测金牌**：`last_call_at` 超过 `CALL_FRESH_TTL`（10 分钟）
  后允许探测复核，否则模型在最后一次成功调用之后才离线的话，状态页永远看不见。

- **拦截口径**：`ChannelPool.is_model_usable(model, cid)` 串在 `available()` /
  `pool_providers_for()` / `aggregate_models()` 三处；`missing` 默认拦截，
  `failing` 默认只告警（`auto_disable_failing=false`）；开启极小探测时 `probe_failed`
  也拦截；`offline` 无条件拦截（跟配置开关无关）。整体 `enabled=false` 一律放行。
- **配置热重载**：`apply_config()` 调 `update_config()` 并立即 `judge_all()`，新阈值不用等下一轮。
- **线程**：启动后先在后台线程跑一轮清单核对（不花 token，极小探测默认关闭），
  让健康度指标开箱有数；网络请求不阻塞服务就绪。`judge_all()` 在启动时先把已有统计判一遍，
  页面不会空白。
- **手工触发**：`POST /admin/api/model-health/check`，body 可选 `{"models":[...]}`，
  返回 `{ok, checked, models, describe}`；管理页两个「立即检测模型」按钮都走它，
  且会强制重跑极小探测（不受后台冷却影响）。
- **检测目标含虚拟池**：`check_all()` 不只扫 `model_pool`，还遍历 `pool.virtual_routers()`
  的 `_candidate_specs()`（model+cid 去重）。只在默认池登记时，coding-plan 的 MiniMax-M4
  这类「只在自定义池出现」的模型会永远停在「未检测 / 模型可用 --」。
- **状态展示**：总览 badge 与资源池 table 取自同一份状态；`loadOverview()` 先收
  `model_pool[].model_health`，再遍历 `pool_views[].rows` 补虚拟池候选（后者覆盖同名键），
  否则虚拟池行即使后端有状态也显示未检测。3 秒轮询只在内容变化时重绘，不打断拖动。
- **健康度指标**：状态行带 `health_ok` / `health_total` / `health_rate`（存活次数 / 探测总次数 ×100，
  无探测为 `null`）。真实调用、清单核对、极小探测各算一次；同一模型多供应商在管理页合并分子分母。
  `reset_calls()` 会连同健康度一起清零——它清的是「本进程累计的证据」，不是历史事实。
  进程内累计，重启后从零开始。
- **响应耗时与资源池排序**：状态行带 `latency` / `latency_source`。优先真实调用平均耗时
  （失败样本也计入，超时本来就该算慢）；没有样本且开启极小探测时才退化用探测耗时，
  两者都没有就是 `None`。一个模型挂多个供应商时取最快的一条作代表值。管理页资源池
  的「图形能力优先 / 响应快优先」直接重排草稿列表（同分组内保持原顺序，无耗时数据排末尾），
  点「保存全部配置」才写盘生效；手动拖动或 ▲▼ 会把下拉切回「手动顺序」。
  图形能力判定与标签同口径：旧配置 `multimodal:true` 等同 `text+image`。
- **动态选路（`dynamic_rank.py`）**：`config.dynamic_sort.enabled`（默认关）或
  `auto_router.strategy="dynamic"`（即使总开关关也生效）走五层字典序，不加权求和：
  ①硬门槛（熔断/不可达/清单下架/持续失败）沉底 → ②模态匹配（只在请求真的带图/音/视频
  时才把覆盖该模态的模型提前，含 `image_data_uri=false` 分流）→   ③优先模型（auto-router 池用顶层 `dynamic_sort.preferred_models`；虚拟池用各自
  `auto_router` / `auto_pools[].preferred_models`，见 §3.8.1）→ ④质量档（滑动窗口健康度按 95%/70% 切三档，
  无样本进观察档）→ ⑤速度档（以池内最快为基准，20% 内视为同档）
  → 同档保持手工顺序。观察档按请求数轮转，给冷启动模型机会；阈值附近保留上一档避免抖动。
  **优先模型**：写 `["MiniMax-M3@minimax"]`（或只写模型名覆盖所有供应商），命中后只要过硬
  门槛与模态匹配就直接置顶，健康度/耗时不再参与比较——买了套餐要优先用完的场景。
  名单与动态开关无关：`auto_router.ordered_entries()` 和 `pool.ordered_for_model()`
  都会调 `preferred_pairs_first()`，关掉动态排序仍在手工/轮换顺序内提前；
  `build_chain()` 里旧会话钉住的非优先组合会让位给优先模型（最近请求记「让位优先模型」）。
  **名单有顺序**：钉住的组合位次比「当前可用的最靠前优先组合」靠后也让位——名单第 1 的
  M3 恢复后不能被上一轮钉住的第 4/5 位 auto/coding 挡住（`preferred_rank()` 给位次）；
  位次相同（含钉住的就是最靠前那位）保持粘滞，不来回弹。名单变更会让冷却立即失效并重排，
  不用等 300 秒。
  **「可用」按当前状态算，不是按名单位次**：硬门槛沉底的候选（额度耗尽/下架/探测失败/
  离线，`SINK_STATES`）和熔断通道仍留在候选链里（只是排末尾），不能算进「最靠前可用
  优先组合」——否则 M3 额度耗尽时，位次 1 的 dsv 会被误判成「让位优先模型」反复刷提示。
  钉住的本身不可用时照常换，原因记「原钉住模型不可用」，不扣让位的帽子。
  指标取 `ModelHealth.window_stats()` 最近 30 分钟滚动样本（真实调用/清单核对/极小探测各一次），
  进程内累计的 `health_rate` 指标口径不变。
  `DynamicRanker` 状态按 scope 隔离（auto-router / `model:<name>` / 管理页预览），
  签名用 `frozenset` 而非 `tuple`——重排后的集合仍是同一组候选，tuple 会让冷却永远失效。
  安静时段冻结排序（真实调用照常计入）；`rebalance_cooldown` 内沿用上轮顺序。
  **不写盘**：动态结果只在内存里，管理页 `overview.dynamic_sort.rows` 用同一个
  `preview()` 算出的运行时视图展示，不改 `model_pool` 草稿；关掉开关立刻回到手工顺序。
  会话亲和在 `build_chain` 最后提到队首，动态排序挤不走它（但会让位给可用的优先模型）。
- **验证过的坑**：`aggregate_models()` 必须在最终 `merged` 列表前再过一道
  `is_model_usable`——否则池内登记但适配器未上报的合成条目会绕过模型级过滤。
  `reset_calls()` 要按旧 `_states` 的 key 重判，否则统计清了状态还停在旧结论。

### 3.12 上下文窗口实测（context_probe.py，2026-12-12 新增）

- **方法**：极小 prompt + 超大 `max_tokens`，让上游 preflight / 参数校验自己把
  `context N` 写进报错，再从报错文本解析。解析不到就是「未测出」，不拿
  `model_probe` 的手写表或输出上限冒充。实测请求直连适配器上游，不进统计、
  不进请求历史、不触发熔断。
- **两条通路**：mobilework 直连本地代理（**必须绕过适配器 `_clamp_output_tokens`**，
  否则 max_tokens 被压到 ctx/6，preflight 不触发）；official 走适配器自己的
  session，`stream=True` 读首块立即 `close()`，即便上游接受也只烧 1 个 prompt token。
  web 通道没有 API，直接跳过。
- **已验证**：`dsv4.1-flash` → 上游回 `context 389120`（与旧手写值一致，但这次是实测）。
  MiniMax / DeepSeek 官方端点只回 `max tokens > 524288` / `max_tokens [1, 393216]`，
  `/v1/models` 也没有窗口字段——它们无法在不灌入巨额 prompt 的前提下实测，
  页面标「未测出」。想测这类端点只能靠灌长 prompt 撞上下文上限，那会真实消耗输入
  token，故默认不做。
- **坑**：上游 JSON 把 `>` 转义成 `\u003e`，其中的 `003` 会让纯文本上限正则截断；
  必须先解出 `error.message` 再解析上限。
- **落盘**：结果写入 `model_pool[i].context_probe`（含 source/method/detail/checked_at/cid），
  成功时同时写 `context_length`；`validate_config` 保留这两个字段，
  `aggregate_models` 让实测值优先于适配器内置表，虚拟模型报**本池候选**实测最小值
  （`_router_context_min()`：候选自带 `context_length` 优先，缺了才回退资源池条目；
  不再拿整个 `model_pool` 的最小值，否则不在本池候选里的低窗口模型会把虚拟池拖低）。
  适配器清单自带的 `context_length` 只标「清单值 · 未实测」，不冒充实测；读不到标「未测出」。
- **zhanlu 直连（2026-12-17 补）**：直连网关 `/v1/chat/completions` 对超大 max_tokens 只回
  泛化 400（「请求参数错误」），不披露 context；带 query 的 `/v1/models?detail=1` 还会被
  nginx 401。官方窗口在 `GET {gateway}/gateway/v1/model/info` 的
  `data[].model_info.limit.{context,output}` 与 `modalities.input`（zl.exe 客户端也读它），
  `ZhanluAdapter.provider_meta()` 按 modelID 缓存并降级返回 `{}`；`measure_context`
  走 `kind == "zhanlu"` 分支调 `meta_for`，method/source=provider-meta（前端「官方 N」）。
  zhanlu_kilo 同样不发探测请求：`kind == "zhanlu_kilo"` 直接读 `zl serve GET /provider`
  的官方 `limit.context`（响应同时带 `limit.output`），标「官方 N」；读不到才标「未测出」。
  实测值：deepseek-v4.1-flash / deepseek-latest-flash / glm-5.3 / glm-5.3-flash 均
  context=1048576（glm 的 output=131072，其余 65536），qwen3.6-35b-a3b=262144。
  注意 max_tokens 的接受边界（deepseek 393216、glm 131072、qwen 65536）只是输出上限，
  不随 prompt 长度变化，不能当上下文窗口。

### 3.13 安静时段与统计重置（2026-12-03 新增）

- **判据**：`config.quiet_hours = {enabled, ranges}`，`ranges` 形如 `["23:00-07:00"]`，
  支持跨天与多个区间，只用本机时钟。坏配置（`"22:00"` / `"24:00-07:00"` / 非列表）
  按未启用；保存时进 `errors`，运行时 `describe()` 报 `invalid_ranges`，
  绝不默默把白天当安静时段。
- **语义**：时段内供应商可达性探测与模型清单核对 / 极小探测**整轮跳过**——
  不发请求、不改状态、不累计健康度 / 响应时长 / 成功率。真实客户端调用是业务流量，
  照常计入统计。手工「立即检测」同样跳过，接口返回 `quiet`/`note` 说明原因。
  配置热重载后现读，不用重启线程。
- **注入**：`app.py:_is_quiet()` 作为 `is_quiet` 回调传给 `HealthMonitor` / `ModelHealth`；
  两者的 `check_all()` 在入口短路，返回当前快照但不改任何统计。默认 `is_quiet=lambda: False`，
  测试里可直接注入可控开关。
- **一键重置**：`POST /admin/api/stats/reset` 清 adapter 真实调用统计（成功率/延迟/token）、
  `ModelHealth.reset_all()`（调用样本 + 健康度 + 清单/探测结论全清）、
  `HealthMonitor.reset_stats()`（探测次数与耗时）、`RecentBuffer.clear()`（最近请求，含落盘文件）。
  熔断、风控冷却、会话亲和、能力标签**不动**——它们各有独立入口，混在一起清会让
  「谁把通道放行了」不可追溯。管理页总览「重置统计」按钮带二次确认。
- **最近请求重启续存**：`app.py` 把 `RECENT_BUFFER` 指向 `logs/recent_requests.json`，
  `RecentBuffer(path=...)` 每次 add/clear 原子落盘（`*.tmp` + `os.replace`），启动读回。
  不传 path 的实例仍是纯内存（测试与临时缓冲不受影响）。之前重启即丢是因为只有内存副本，
  已丢的记录找不回（日志不记请求正文）。**改动需重启进程才生效**，配置热重载不重建缓冲。
- **降级留痕**：`via` 是决策链首、`source` 是实际成功通道。链首调用失败切到下一通道时，
  `_log_recent()` 成功路径写 `fallback_from=via`，管理页「供应商」列显示「↳ 降级自 X」。
  否则「跳过原因」（决策阶段）与「模型」（执行阶段）分属两阶段，看着像配置错位。
  降级失败的原始原因此前不写日志，事后再查只能靠失败当时的观察；两次配置保存触发热重载
  还会重建 adapter、清零失败计数。现由 `app/chain_fail_trace.py` 补上：候选调用失败（含
  UpstreamError / 未归类异常 / 熔断跳过）时追加 `logs/chain_fail_trace.jsonl`，记模型、
  通道、错误文本（脱敏截断）、耗时、是否继续切换，**不记正文**。回归
  `tests/test_chain_fail_trace.py`（6 PASS），全套 16/16 测试文件通过。**改动需重启进程才生效**——
  未重启期间服务仍在跑旧代码，日志不会出现新行，不能据此判定「没有失败」。

### 3.14 上游不可用重试 + 跨通道轮换 + 流式慢路径保活（2026-12-17 新增）

**背景**：Trae 报 `模型服务商暂时不可用 (4028) Connection timeout (HTTP Status: 500)`。
旧链路对新候选只调用一次，上游 120s 超时、HTTP 5xx、连接失败都会直接落到下一个通道；
若初始链只有一个通道（如 `deepseek-v4.1-flash@zhanlu` 单通道 `attempted=['zhanlu']`），
一次偶发超时就把错误抛回 Trae，任务中断需要人工「继续」。目标：**只要还有可用模型，
对话自动继续；全部候选都失败才把错误返回客户端**。

**路由编排（`routes.py`）**：

- `_CandidatePlanner` 把「初始链」与「回退候选」统一成候选流：
  - 初始链来自 `pool.build_chain()` 或虚拟 `auto_router.build_chain()`（`chain` + `chain_models`）；
  - 初始链耗尽后**懒加载** `pool.fallback_candidates(exclude_pairs=已试, client_ip, body)`，
    内部调 `auto_router.ordered_entries()`——即按轮换/动态排序/优先模型/资源池/provider
    顺序/熔断/可用性/模态过滤后的完整候选顺序；
  - 已试 `(模型, cid)` 对不重复；虚拟 `auto-router` 的链已含全部候选，`_allow_fallback=False`
    不回退（避免重复整轮）；`@cid` / `pool_channel` 强制候选之后仍可回退到其它可用模型。
- `_attempt_candidates()` 遍历候选，**每个候选先做 `planner.retry_limit` 次同通道重试**：
  - 重试上限来自 `pool.same_channel_retries`（配置 `pool.same_channel_retries`，默认 **1**，
    校验与 `ChannelPool.__init__` 均 clamp 到 0–5；管理页「上游不可用重试次数」可改）；
  - **只有 `_is_retryable_error(exc)`（`kind == UPSTREAM_UNAVAILABLE`）且非 `no_breaker` 才重试**；
  - `UPSTREAM_REJECTED`（4xx / 请求本身非法）不重试、不轮换，直接 400（`type=exc.kind`，
    带 `attempted` 与 `resolved`）；
  - `RISK_COOLDOWN` / `SOFT_ERROR` 不重试，直接按熔断规则走下一个候选；
  - 适配器抛出未归类 `Exception` 包装成 `UPSTREAM_UNAVAILABLE`，可重试；
  - `no_breaker` 瞬态超时（Kilo `zhanlu_kilo` 的超时带 `no_breaker=True`）：不重试、
    不计熔断、写入 `transient_failed`，同通道其余模型候选照旧 `transient_skip`；
  - 每次尝试都 `adapter.record(False, error=..., latency=...)`（成功率会略降，属实记录）；
  - 重试失败写 trace `chain_fail_trace`，`phase="attempt_retry"`、`will_switch=True`；
    只有重试耗尽才 `pool.record_failure(adapter, exc)` **一次**（不计多次熔断）；
  - 成功：`pool.record_success(adapter)`、`pool.pin_key(...)`（虚拟钉 `(模型, cid)`，
    其余钉 `cid`）；回退成功时 `source != via` 自动写 `fallback_from=via`。
- 全部候选耗尽 → 502 `{"error":{"message":"所有可用通道均失败：…","type":"all_upstreams_failed",
  "attempted":[…],"resolved":…}}`。
- 回退候选调用 body：`dict(call_body)` 改 `model` 为候选真实模型并 `pop("pool_channel")`；
  `resolved = "模型@cid"` 写入响应头 `X-Bridge-Resolved-Model` 与最近请求 `resolved`。
- 熔断：初始链里 `@cid`/`pool_channel` 强制候选绕过熔断；**回退候选一律遵守熔断与半开探针**
  （`(not forced or is_fallback) and not pool.breaker_allow(cid)`）。

**流式请求（`stream=true`）的两段式返回**：

- `STREAM_ACQUIRE_GRACE = 20.0` 秒宽限内完成首个成功/失败判定：保持旧语义——非流式结果
  包装成 `StreamingResponse` 转发，4xx 400 / 全失败 502 仍返回 JSON 状态码；命中
  `zhanlu_kilo` 仍走 `_zhanlu_stream_with_heartbeat()`（心跳/abort/进度逻辑未动）。
- 超过宽限仍未拿到可用结果：立即返回 **200 SSE**，先由 `slow_gen()` 每
  `ZHANLU_HEARTBEAT_INTERVAL`（15s）发 `: ping

` 保活（远小于 Trae ~90s 读超时）；
  - 后台任务完成后按 outcome 续流：`ok` → `_relay_stream_chunks()` 逐块转发
    （`iterate_in_threadpool` 读取适配器结果，记忆 usage/输出速度/`adapter.record(True)`/
    最近请求/trace）；`kilo_stream` → 转调 `_zhanlu_stream_with_heartbeat` 并逐帧透传；
    `error` → 发流内 `data: {"error":{message,type,resolved?}}

` + `data: [DONE]

`；
  - **重试/轮换成功后对客户端完全透明**——客户端只看到延迟略增的同一个流；
  - 客户端取消：`CancelledError` 时 `_discard_outcome(task)` 取消未完成任务并关闭未消费的
    上游迭代器（避免线程/连接泄漏）；`slow_gen_guarded` 的 finally 也兜底丢弃。
  - 慢路径响应头在首字节前已发送，`X-Bridge-Source` 固定为 `auto`（真实来源在流内成功
    后写入最近请求 `source`/`resolved`，不再回头改头）。
- 未改动 `_zhanlu_stream_with_heartbeat` 本体；`tests/test_zhanlu_kilo_*.py` 的源码文本
  断言与行为断言全部保留通过。

**直连错误文本可读化（`adapters/zhanlu.py`）**：上游 5xx 可能返回扁平 JSON
`{"errorMessage":"backend  response timeout","errorCode":"M01C005",...}`（无嵌套 `error`）。
新增 `_error_message(err)`：优先 `error.message`（或 `error` 为字符串），其次
`errorMessage`/`message`（有 `errorCode` 时组成 `上游错误 M01C005：…`），兜底 `str(err)[:200]`。
状态判定不变：`status in (401,403,429) or status >= 500` → `UPSTREAM_UNAVAILABLE`，
其余非 200 → `UPSTREAM_REJECTED`。

**配置/界面**：`config_editor.validate_config` 增 `pool.same_channel_retries`
（缺省 1、范围 0–5、非法报错含字段名）；`app.py::build_channel_pool` 传给
`ChannelPool(..., same_channel_retries=…)`；`admin_routes` overview 的 `pool` 返回该值；
管理页「通道配置 → 池子」新增数字输入「上游不可用重试次数（同通道，0 关闭）」，
hint 写明「超时/5xx/连接失败时先在同通道重试；仍失败则按轮换规则换下一个模型继续试，
全部失败才返回错误」；`config.example.json` 的 `pool` 增 `"same_channel_retries": 1`。
实际运行配置在 `%APPDATA%\llm-api-pool\config.json`，缺省该键时校验/构建自动按 1 处理。

**2026-12-18 端到端模拟（真实 uvicorn + 假上游，独立端口 18103）发现并修复**：

1. **非 zhanlu 通道的扁平错误文本**：`official` 适配器 5xx 仍把 dict 原样 str() 写进
   「所有可用通道均失败：{...}」。错误解析抽成 `base.upstream_error_message()` /
   `base.upstream_error_text()`（嵌套 `error.message` → 扁平 `errorMessage`+`errorCode`
   → 截断文本），`official` / `mobilework` / `zhanlu_kilo` / `zhanlu`（保留 `_error_message`
   别名）统一走同一份；模拟里全失败提示从 `{'errorMessage': …}` 变为
   `上游错误 M01C005：backend  response timeout`。
2. **401/403/429 不再同通道重试**：`_is_retryable_error` 排除 `status in (401,403,429)`——
   鉴权失败/限流/额度耗尽重试同一通道无意义，直接换候选（429 仍按 `UPSTREAM_UNAVAILABLE`
   计熔断）。`UPSTREAM_UNAVAILABLE` 且非这些状态码的 5xx/超时/连接失败才重试。
3. **慢路径首帧即 `: ping`**：原实现要等 `STREAM_ACQUIRE_GRACE(20s) + 心跳间隔(15s)` 才发
   第一帧（实测首字节 35.1s）；现在进入 `slow_gen()` 立即 yield 一帧 `: ping`，首字节
   固定为 20s 整，之后每 15s 一帧。
4. **流式中途断流不再吞错误**：`_relay_stream_chunks` 捕获上游迭代器中途异常——
   `adapter.record(False)`、最近请求记失败（不再走 finally 误记成功），并向已打开的流
   补发 `data: {"error":{message,type:"upstream_unavailable",resolved?}}` + `[DONE]`，
   客户端看到明确错误而不是被 ASGI 掐断连接。已转发部分内容保留（中途断流仍不换通道，
   见已知限制）。

**测试**：新增 `tests/test_route_retry_rotation.py`（65 PASS，含 R11 401/403/429 不重试、
A2 公共错误文本解析 + official 假上游扁平 502、R12 流式中途断流 error 帧/失败记账）：
`_CandidatePlanner` 顺序/懒加载/
去重/虚拟不回退；R1 首次 5xx 重试成功 200；R2 两次 5xx 轮换下一模型成功且 `resolved`/
`fallback_from` 正确；R3 全失败 502 `attempted==["a","b"]` 且各只计 1 次熔断；R4 4xx 直接 400
不重试不轮换；R5 `retries=0` 直接轮换；R6 `no_breaker` 不重试不计熔断；R7 `@cid` 失败耗尽后
回退且回退 body 去掉 `pool_channel`；R8 虚拟候选每个仍同通道重试一次；R9 流式慢路径
`STREAM_ACQUIRE_GRACE=0.15` / `ZHANLU_HEARTBEAT_INTERVAL=0.2` 先发 `: ping` 再续流成功；
R10 流式全失败返回 200 + 流内 `error` + `[DONE]`；A1 `zhanlu._error_message` 三种输入；
C1 配置默认值/0 保留/99→5/-1 报错。全套 42 个测试脚本通过。

**已知取舍**：① 慢路径 HTTP 已是 200，全失败错误只在流内（Trae 是否按流内 error 展示
待实网验证）；② `fallback_candidates` 在 `round_robin` 策略下调 `ordered_entries` 会推进
一次游标（可接受）；③ 流式**已开始转发**后中途断流仍不自动切换（见第 9 节）。

---

### 3.15 Anthropic Messages 兼容层 / Claude Code（2026-12-29 新增）

**背景**：中转对外只有 OpenAI 格式（`/v1/chat/completions`），Claude Code 只会说 Anthropic
Messages 协议（`POST /v1/messages`、`x-api-key` 头、`event: message_start` 等 SSE 事件），
于是完全接不上。目标：不改通道/选路，只在协议层加一层翻译。

**结构**（`app/anthropic_compat.py` 纯翻译 + `app/routes.py` 入口）：

- `routes._serve_chat(request, body)`：把原 `chat_completions` 的主体抽出来，body 是 OpenAI
  形态请求体、返回 OpenAI 形态 Response。`/v1/chat/completions` 仍是薄入口调它；
  `/v1/messages` 把 Anthropic 请求翻译成 OpenAI 请求后同样调它，因此**选路/熔断/资源池
  白名单/虚拟 auto-router/会话亲和/token 账本/管理页请求历史全部原样复用**。
- `anthropic_compat.to_openai_request(abody, model=None)`：system（字符串或块）→ system
  message；messages 里的 text/image(base64→data URI 或 url)/tool_use→tool_calls/
  tool_result→role=tool（同条 user 的 tool_result 与文本拆成 tool + user 两条，符合
  OpenAI 要求）；thinking/cache_control/metadata 等 Anthropic 专有字段丢弃；tools→OpenAI
  function（`input_schema` 直传 `parameters`，跳过 web_search 等 Anthropic 服务端工具）；
  tool_choice auto/any/none/tool→auto/required/none/{function}；stop_sequences→stop；
  max_tokens/temperature/top_p/stream 透传。
- 响应非流式：`openai_to_anthropic()` → `{id:"msg_...", type:"message", role:"assistant",
  model, content:[text|tool_use...], stop_reason, stop_sequence:null, usage:{input_tokens,
  output_tokens}}`；finish_reason 映射 stop→end_turn / length→max_tokens / tool_calls→tool_use
  （有 tool_use 时 stop 也判 tool_use）。
- 响应流式：`AnthropicStreamTranslator` 逐块吃 OpenAI SSE（**支持半帧**，按换行缓冲），产出
  Anthropic 事件序列：message_start → content_block_start/delta(TextDelta | InputJsonDelta)/
  stop → message_delta(stop_reason+usage) → message_stop；`: ping` 注释帧 → `ping` 事件；
  OpenAI 流里 `{"error":...}` 帧 → Anthropic `error` 事件；工具调用按 OpenAI `tool_calls[].index`
  聚合，首帧带 name/id 才开 content_block_start，先到的 arguments 片段攒到开块后补发。
- `routes._anthropic_wrap(resp, model, input_tokens)`：把 `_serve_chat` 返回的
  JSONResponse/StreamingResponse 包成 Anthropic 形态；错误（>=400 或 body 含 error）转
  `{type:"error",error:{type,message}}`（400→invalid_request_error、401→authentication_error、
  403→permission_error、404→not_found_error、429→rate_limit_error、503/529→overloaded_error、
  其余 5xx→api_error），并在 message 里附「已尝试：...」。
- 流式包装 **不提前 break**：内层 `_relay_stream_chunks` 必须自然走完 finally，token/最近
  请求统计才落账；translator 收尾后 feed 自行忽略剩余帧。
- `GET /v1/models`：带 `anthropic-version` 头时返回 Anthropic 形态
  `{data:[{type:"model",id,display_name,created_at}],has_more,first_id,last_id}`；
  不带该头仍是 OpenAI `{object:"list",data:[...]}`（既有客户端不变）。
- `POST /v1/messages/count_tokens`：本地粗估 `estimate_input_tokens`（不调上游、不花钱）。
- 鉴权：`_auth_token()` 先看 `Authorization: Bearer`，没有再取 `x-api-key`——Claude Code 用
  `ANTHROPIC_API_KEY` 时走后者；`/v1/chat/completions` 旧路径语义不变。

**模型解析**（`routes._pick_model`）：Claude Code 发来的 `claude-sonnet-4-5` 等在本池不存在。
顺序：① 配置 `anthropic_compat.model_aliases` 精确映射 → ② 请求名本身就是本池可用模型
（虚拟池 id / 资源池登记且可用 / `模型@通道` 且目标通道支持则原样放行）→ ③ `default_model`
→ ④ 空时：若 `auto_router.enabled` 就落到 `auto-router`，否则资源池第一个「唯一可用供应商」
的模型。响应里的 model 回显**请求原名**，实际落点看 `X-Bridge-Resolved-Model` 头。

**配置**（`config_editor._validate_anthropic_compat`）：顶层 `anthropic_compat`
`{enabled, default_model, model_aliases{}}`；缺字段保留旧值（同 reasoning_repair 口径，避免
页面保存丢映射）；`model_aliases` 值必须是字符串、空 key/空 value 丢弃；非对象报错。管理页
「基础设置」新增「Anthropic 兼容（Claude Code）」卡片（默认模型 / 启用开关 / 每行一条
`Claude 名 = 本池名` 的映射 textarea），`config.example.json` 默认 `default_model="auto-router"`
+ 3 个 claude-sonnet/opus/haiku-4-5 别名。`enabled=false` 时 `/v1/messages` 与 count_tokens 返回
403 permission_error（OpenAI 入口不受影响）。

**Claude Code 接法**：`ANTHROPIC_BASE_URL=http://127.0.0.1:8090`（**不带 /v1**；Claude Code
自己会拼 `/v1/messages`），`ANTHROPIC_API_KEY` 填 config.keys 任意一个。模型名不用改（走
别名/默认模型），想固定某个就 `ANTHROPIC_MODEL=auto-router` 或在映射里改。

**测试**（`tests/test_anthropic_compat.py`，100 PASS）：A1 请求映射（system/text/image/
tool_use/tool_result/tools/tool_choice/stop）、A2 非流式响应映射、A3 流式翻译（含半帧逐字节、
工具 partial_json、`: ping`、error 帧）、A4 /v1/messages 端到端（非流式+流式+工具+别名+回退）、
A5 x-api-key/Bearer 鉴权与错误映射、A6 count_tokens、A7 虚拟 auto-router 与统计、
A8 配置校验、A9 OpenAI 入口未被破坏、A10 停用门禁与 Anthropic 模型列表。
实网只读核验（未重启服务）：`/v1/messages` 非流式 1.2s 返回 `type=message`、`stop_reason=
end_turn`、usage 35/28；流式事件序列完整、文本「你好」、最近请求记到 zhanlu 16/21；
工具调用返回 `tool_use` 块 `{name:get_weather,input:{city:北京}}`、`stop_reason=tool_use`。

**坑**：`admin.html` 是纯 CRLF，改它必须 `rb` 读并按 CRLF 写回（`test_auto_pools` 有守卫）；
写入前把 `
` 归一成 `
` 再替换，别在带 CR 的字符串里做多行匹配。

## 4. 配置体系（config_editor.py）

配置路径由 `app/config_paths.py` 统一解析，托盘（`tray.py`）和服务（`app/app.py`）共用：

1. `LLM_POOL_CONFIG` 显式指定的文件（最高优先级，便携部署/测试）；
2. 用户配置目录 `config.json`：Windows `%APPDATA%/llm-api-pool`，其它平台
   `$XDG_CONFIG_HOME/llm-api-pool` 或 `~/.config/llm-api-pool`；`LLM_POOL_CONFIG_HOME` 可覆盖目录；
3. 项目根目录 `config.json`：老布局兼容；仅当用户目录没有配置时，首次运行复制过去（不删原件）。

用户目录已有配置时绝不覆盖；用户目录不可写则退回项目目录并在日志说明原因。
管理页保存、网关封禁回写都走 `app.state.config_path`，因此改的是用户目录那份。
旧项目目录那份副本迁移后不再被读写，**别再手工编辑它**，否则下次重启看不到改动。

日志目录同规则：`config_home()/logs`，`LLM_POOL_LOGS_DIR` 可单独覆盖；首次启动
复制旧 `logs/`，之后每次启动把旧目录里 mtime 更新的文件补过去（覆盖"改完代码、
还没重启"那段时间老进程继续写的统计），用户副本更新时绝不回退。
`app.py`、`tray.py`、`routes.py`、`rc_trace.py`、`chain_fail_trace.py`、
`adapters/official.py` 全部走 `config_paths.logs_dir()`，不再各自拼项目路径。
旧的 `pool.log` 不往用户目录搬，托盘重启时在旧进程已停的前提下清理它。

### 4.1 config.json 结构

```jsonc
{
  "host": "127.0.0.1", "port": 8090,          // host/port 变更需重启
  "keys": ["sk-local-pool"],                   // 客户端 API key（多个可签发多个）
  "require_key": true,                         // false = 关闭鉴权
  "public_prefixes": ["/v1/", "/healthz"],     // 非本机访问白名单；/admin 仅本机
  "pool": {
    "fail_threshold": 3, "cooldown": 300, "half_open_probes": 1,
    "affinity_window": 15, "prefer_official": false,
    "same_channel_retries": 1                   // 上游不可用同通道重试次数，0–5，默认 1
  },
  "health_check": {                            // 供应商可达性监测
    "enabled": true, "interval": 30,
    "fail_threshold": 2, "ok_threshold": 2, "auto_disable": true
  },
  "model_health": {                            // 模型级可用性（清单 + 真实成功率）
    "enabled": true, "interval": 300, "catalog_check": true,
    "min_calls": 5, "min_success_rate": 0.6,
    "auto_disable_missing": true, "auto_disable_failing": false,
    "probe": {"enabled": false, "max_tokens": 1, "timeout": 10}
  },
  "channels": [ /* 见下 */ ]
}
```

`health_check` 缺省时按上面的默认值走（启用拦截）。老配置没有这一段也会生效——
这是刻意选择：用户明确要求网络不可达就停用其下模型。`auto_disable=false` 可退回
「只记录不拦截」。

**web**（DeepSeek 网页桥接）：
```jsonc
{ "id": "web", "kind": "web", "priority": 1, "name": "DeepSeek 网页桥接",
  "account": { "mobile": "", "email": "", "password": "", "device_id": "", "token": "" },
  "guard": { "enabled": true, "min_interval": 10, "upload_interval": 45,
             "jitter_ratio": 0.25, "max_per_hour": 200, "max_per_day": 800,
             "risk_cooldown": 300, "prompt_budget": 28000 },
  "timeout": 180 }
```

**official**（OpenAI 兼容端点）：
```jsonc
{ "id": "official", "kind": "official", "priority": 2,
  "name": "官方 DeepSeek API", "api_key": "sk-...", "base_url": "https://api.deepseek.com/v1",
  "timeout": 120, "headers": {} }
```

**mobilework**（本地代理）：
```jsonc
{ "id": "mobilework", "kind": "mobilework", "priority": 3,
  "port_file": "~/.mobilework/model-proxy-port", "timeout": 600,
  "upstream_api_key": "proxy",
  "models": { "auto": {"upstream_path": "mw-auto", ...} } }
```

### 4.2 保存链路（PUT /admin/api/config）

```
前端 payload -> validate_config()  [结构校验 + 数字 coercion + 按(priority,id)排序]
             -> 从磁盘读旧配置（web 风控现场 _persist_guard 直接写盘，内存非最新）
             -> merge_secrets()    [空/掩码敏感字段用旧值补回，guard muted 现场兜底]
             -> save_config()      [mkstemp + os.replace 原子写，附 config.json.bak]
             -> apply_config(merged, app)  [重建池子 + 回填 app.state.pool/config]
```

**热重载的关键坑**：路由层/管理端点从 `request.app.state.pool` 取池子，
`apply_config` 只改模块级 `POOL` 不生效——**必须同步回填 `app.state.pool` 与
`app.state.config`**（E2E 踩过此 bug）。`host/port` 变更返回
`restart_required=true`，需重启进程。

### 4.3 脱敏（mask_config）

- 短敏感值（≤12 字符，如密码）**全掩**为 `••••`；
- 长值保留前 6 + 后 4（`sk-abc…6789`）；
- 管理页 `GET /admin/api/config` 永远输出脱敏视图；敏感字段留空 =
  「已设置（留空沿用）」，由 merge_secrets 保证不会抹掉磁盘真实值。

---

## 5. API 端点

### 5.1 对外（OpenAI 兼容）

| 方法 | 路径 | 鉴权 | 说明 |
|---|---|---|---|
| POST | `/v1/chat/completions` | 是 | 对话（支持 stream / tools / 图片）；`pool_channel` 指定通道 |
| GET | `/v1/models` | 否 | 聚合模型列表（按 id 去重） |
| GET | `/v1/status` | 是 | 池子/通道/熔断/统计快照 |
| GET | `/healthz` | 否 | 健康检查 |
| GET | `/` | 否 | 服务信息 |

响应头约定：`X-Bridge-Source`（实际通道）、`X-Bridge-Via`（选定通道）、
`X-Bridge-Resolved-Model`（虚拟模型或回退候选的实际落点 `模型@通道`，普通请求仅在
回退成功或虚拟模型时出现）、`X-Bridge-Virtual-Model`（虚拟 auto 请求）、
`X-Output-Tps`（非流式成功时的输出速度）。`stream=true` 超过
`STREAM_ACQUIRE_GRACE`（20s）仍在重试/轮换时，HTTP 先回 200 SSE 并以 `: ping` 保活，
`X-Bridge-Source` 固定为 `auto`。

### 5.2 管理（仅本机，非本机一律 404/403）

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/admin` | 管理面板（HTML，六 tab；最近请求为独立页，走 `loadRecent()` 单独刷新） |
| GET | `/admin/api/overview` | 统计卡片 + 通道状态（含 breaker/guard）+ 最近请求 |
| GET | `/admin/api/status` | 通道快照 |
| GET | `/admin/api/logs?limit=N` | 实时日志（内存环形缓冲） |
| POST | `/admin/api/logs/clear` | 清空内存日志缓冲（不动磁盘日志文件） |
| GET | `/admin/api/config` | 当前配置（脱敏） |
| PUT | `/admin/api/config` | 保存配置（校验→合并→原子写→热重载） |
| POST | `/admin/api/guard/clear` | 手动清除 web 风控冷却 |
| POST | `/admin/api/breaker/reset` | 复位所有熔断器 |
| POST | `/admin/api/affinity/clear` | 清空会话亲和 |
| POST | `/admin/api/stats/reset` | 一键重置所有统计（调用/健康度/探测/最近请求） |
| POST | `/admin/api/health/check` | 手工触发供应商可达性检测 |
| POST | `/admin/api/model-health/check` | 手工触发模型可用性检测 |
| POST | `/admin/api/model-pool/capabilities` | 一次性能力探测（body `{"model","cid","force","persist"}`） |
| POST | `/admin/api/model-pool/context-probe` | 实测上下文窗口并写回配置（body `{"model","cid","force"}`） |

**安全**：`public_prefix_guard` 中间件保证非本机访问只放行 `public_prefixes`
（`/v1/`、`/healthz`），`/admin*` 管理端点 `_require_local` 二次校验。公网部署
务必配置强 `keys` 并保持白名单最小化。

---

## 6. 系统托盘（tray.py）

参考 deepseek2api/tray.py（字母 D）与 mobilework-model-bridge/tray.py（字母 M）
的成熟实现，本项目用字母 L。**不依赖 pystray**——纯 ctypes 调 Win32 API
（`Shell_NotifyIconW` NOTIFYICONDATA + `TrackPopupMenu`），图标优先用 Pillow
渲染状态色圆底 + 粗体白色字母 L，无 Pillow 时回退纯标准库几何绘制
（`_in_letter_l`：左竖笔 + 底横）。

菜单：`状态(只读) | 打开管理面板 | 打开日志目录 | ─ | 开机自启动(勾选) |
重启服务 | 退出`。双击图标 = 打开管理面板。

- **状态轮询**：3 秒探测端口 + `healthz`，切换绿/红/黄；`tray.log` 记录变更。
  端口探测超时 1.5s（`PROBE_TIMEOUT`），`start/stop` 内部快速轮询仍是 0.4s。
- **服务自愈双确认**：端口连续不通不再直接杀进程——先看 `healthz` 还正常就是
  探测假阴性（记「自愈跳过」并清零计数）；进程还活着要连续 6 轮（约 18 秒）不通
  且 healthz 也挂才重启，进程已死仍是 2 轮（约 6 秒）。2026-12-14 13:01 曾有
  一次 0.4s 探测假阴性把活进程 PID 46572 误杀，改后由 `tests/test_tray_selfheal.py`
  守住；真要排障看 `tray.log` 的「状态变更 / 自愈重启 / 自愈跳过」。
- **zl.exe 进程回收**：`zl.exe serve` 由 zhanlu 适配器自起。`atexit` 在
  `TerminateProcess` / `taskkill /F` 下不执行，历史上每次服务重启漏一个 zl.exe
  （12-14 曾累积 18 个占 10.5GB）。根治：适配器给子进程建带
  `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 的 Job Object，服务进程结束（含被强杀、
  崩溃）OS 自动回收；托盘 `stop()` 再用 `_child_pids()` 按父 PID 兜底清理，防
  Job Object 因嵌套 job 限制分配失败。回归测试 `tests/test_zhanlu_kilo_reap.py`。
  2026-12-14 16:21 又发现**运行期泄漏**：401/403 与 `URLError` 分支只把
  `_proc/_port/_auth` 置空、没有终止旧进程，Job Object 只兜底服务退出，所以
  服务不重启就一直累积（实测 15:48/15:53/16:12 遗留 3 个）。新增
  `_discard_server()`：先 `terminate()` + `wait(3)` + 必要时 `kill()` 真回收，
  再清空引用；两个失败分支统一改走它。`tests/test_zhanlu_kilo_reap.py` 增加静态与
  FakeProc 运行时断言。注意此改动是 Python 代码，**需重启服务才生效**。
  2026-12-15 17:10 又发现**热重载换池泄漏**（第三条路径）：`apply_config()`
  整池重建，每次 `build_adapters()` 新建 `ZhanluKiloAdapter`；旧实例被
  `atexit.register(self._cleanup)` 强引用钉住，`__del__` 永不触发，`_cleanup`
  只在进程退出时跑，旧实例名下懒启动的 `zl.exe` 因此活到服务重启（一次服务期
  9 次热重载累积 6~7 个）。Job Object 的前提就是「进程结束才回收」，而热重载
  不结束进程。修法：适配器加 `close()` = `_cleanup()` + `atexit.unregister`；
  `_cleanup()` 末尾清空 `_proc/_port/_password/_auth` 保证幂等；`apply_config()`
  在 `POOL.carry_over(old_pool)` 之后对旧池 adapters 逐个 `close()`。
  `tests/test_zhanlu_kilo_reap.py` 加静态、FakeProc 与弱引用回收断言（23 PASS）。
- **瞬态超时不熔断**：2026-12-14 曾因 Trae 发「继续」把完整历史回放给池，命中
  `deepseek-latest-flash` 后 Kilo `/session/{id}/message` 卡死，适配器旧
  `timeout=600s` 干等 10 分钟后超时并触发通道熔断，冷却 300s 连累后续所有请求；
  且 Trae 客户端先超时断开，服务端写不回导致 `recent_requests` 没记录，只能从
  `chain_fail_trace.jsonl` 看到 attempt_fail。修复两点：①`UpstreamError` 加
  `no_breaker` 标志，`pool._decide()` 对瞬态超时只切换通道、不计入熔断（一次偶发
  卡死不再让整条通道冷却）；②zhanlu 默认与生效配置 `timeout` 600s → 90s，卡死时
  快速失败。问题模型 `latest-flash` 已从模型池移除。
  2026-12-14 16:39 又发现: auto-router 的 chain 里同一 zhanlu 通道挂了多个模型
  候选, 瞬态超时 `should_switch=True` 后换下一个模型在**同一个卡死的 serve** 上
  再等 90s, 三个模型串行合计 270s, Trae 客户端早已 Connection timeout。修复:
  `routes.py` 维护 `transient_failed` 集合, no_breaker 时记下 cid, 循环开头同 cid
  的后续候选直接 `transient_skip`(仅记 trace、不等待、不 break, 保留跨通道降级)。
  回归测试 `tests/test_retry_skip.py`。回归测试
  `tests/test_transient_no_breaker.py`（11 项）。注意：这类瞬态超时是客户端先断开，
  排障要看 `chain_fail_trace.jsonl`，`recent_requests.json` 里没有是正常的。
- **Kilo 续接指令卡死**：承上，深挖发现真正的卡死触发器不是某个模型，而是
  **Kilo 的 build agent 在新建空 session 里遇到孤立的续接指令**（"继续"/"重试"/
  "continue"/"请重新执行一次" 等无实质内容的续接词）会陷入等待循环、永不返回。
  适配器每次请求都新建空 session，Trae 的「继续 / 重试」按钮正发这类短指令，
  于是 100% 卡到超时（二分实测：单独发"继续"必卡，"只回复OK"必正常；build/ask
  都卡、plan 不支持；带具体任务的"继续翻译：xxx"不卡）。修复：`_messages_to_parts`
  在 system 合并**前**判定末条 user 是否为「续接词 + 无实质内容」，命中则补一段
  `[请求说明]` 前缀（明确上下文已在消息内、不要找历史会话），Kilo 随即 2-7 秒
  正常返回并提示"无可延续内容"。正则 `_FOLLOWUP_RE` 只匹配续接空指令，带具体
  宾语的正常请求不误伤；标志在合并前记录，避免 system 拼接后匹配不到。回归
  `tests/test_zhanlu_kilo_followup.py`（27 项，含误伤检查 + system 合并场景）。
  注意：加前缀后模型会答"没有上文内容"——Trae 只发"继续"两字不带历史，池无法
  凭空恢复上文，这是合理降级（不再报错卡死），要真正续接需 Trae 侧带完整历史。
- **Trae「重试」卡 90s 的真凶 = 残缺的超长历史结构（非续接词、非 build agent）**：
  加结构诊断日志 `logs/zhanlu_diag.jsonl`（只记消息条数/角色/字符数/末条前 120 字，
  不记正文）抓到真实请求：**95 条完整编码会话历史**（system 15k + 首 user 38k +
  几十组 assistant(tool_calls)/tool + 末 system-reminder，共 5.7 万字符），
  `followup=False`——根本不是续接短指令。曾误判为 `agent=build` 执行工具，改 ask 后
  老板实测点重试**仍卡 90s**（诊断日志 `agent=ask` 是运行时事实），假设被证伪；
  三个模型同样卡，与模型无关。真正的分水岭来自受控对照：完整 95 条（大量空
  assistant 壳 `[]` + tool 轮次被转换器丢弃导致语义断裂）→卡死；**仅留 3 条但字符
  数相近 → 正常**。根因是 `_messages_to_parts` 把 tool_calls 空壳转成几十个空 text
  part、又丢掉全部 tool 结果，Kilo 独立 chat 接口吃不下这种残缺超长历史。
  修复：转换器过滤空 assistant 壳（`""`/`[]`/`{}`）+ 历史轮数上限 `_MAX_HISTORY_TURNS=16`
  （保留首条带 system + 最近 15 轮），95 条 → 13 个有效 part。端到端实调（还原真实
  形态、新适配器实例）：glm-5.3-flash 12s、v4.1-flash 6.2s 均正常返回，不再卡 90s。
  **agent 最终定为 ask（build 实测仍卡）**：曾以为真凶只是历史结构，把 agent 恢复
  build，结果老板提交「继续」后 16:05/16:07/16:08 连续三次 90s 超时——诊断日志
  显示这几次 `n_msg=97`、`n_part=15`（历史修复已生效）、`agent=build`、末条带
  `<system-reminder> Default cwd: x:\\20261130\\...</system-reminder>`。结论：build
  agent 会把这类 system-reminder + 真实编码 cwd 当成执行工具/命令的指令而卡死，
  与历史是否残缺无关；ask 不执行工具，对同样的真实请求稳定秒回（老板 15:51 确认
  正常回应）。模型回话「Ask 模式无法执行写操作」是能力边界的诚实告知，属预期；
  要真正让 Kilo 执行工具得走 Kilo 原生 IDE 会话，不经本纯文本代理。默认值/生效
  配置/`config.example.json` 全部定 `agent=ask`。诊断日志 `zhanlu_diag.jsonl` 保留。
- **build 卡死真因 = serve 无人批准工具权限（推翻上一条的 ask 结论）**：2026-12-14 17:20
  研究客户端发现 `zl` CLI 有 `acp` / `run --auto` / `serve --settings` 等未用命令。三组
  对照实验（同一模型 `moma/deepseek-v4.1-flash`，同一条带 `<system-reminder> Default
  cwd` 的请求）：`zl run --auto --agent build` 5s 返回；`zl serve --settings
  '{"permission":{"*":"allow"}}'` + build 6.8s / 7.2s 返回；原适配器 serve（无自动批准）
  卡满 90s。结论：build 请求工具权限时 serve 没有 UI 可批准，一直等待至超时——ask 之所以
  稳定是因为它不触发工具审批，不是"没有工具环境"。一度用 `--settings AUTO_APPROVE_SETTINGS`
  修复并经短请求（不触发工具）验证"6.8s 正常"，**但这个结论随后被推翻，见下一条**。
- **build write 工具全挂 = --settings 授权无效，必须用 ZL_PERMISSION（再次推翻上一条的
  --settings 方案）**：2026-12-14 18:xx，Trae 真实请求又超时。查 Kilo 会话库
  `~/.local/share/zhanlu/zhanlu.db`：18:33:22 那次 180 条历史请求在 Kilo 侧跑了 6 轮
  bash/read 工具都成功，最后卡在一个 `write`（写 `k13.vbs`），`state.status=running`
  再不动；统计全库 **44 次 write + 1 次 edit 无一完成**，而 bash/read 大量 completed。
  根因：从 zl.exe 打包代码提取到 ①write/edit/patch 统一映射到 `permission.edit`，
  ②`ZL_PERMISSION` 环境变量才是合并优先级最高的 permission 覆盖层；用户
  `~/.zhanlu/zhanlu.json` 只配了 bash 规则，而 `--settings '{"permission":{"*":"allow"}}'`
  的 `*` 没有放行 edit，且用户配置优先级高于 settings，故 write 永远等授权。
  对照实验：同一条"创建文件写 HELLO"请求——serve + --settings 卡死 50s 超时、文件没落盘；
  `zl run --auto` 7.7s 成功；serve + `ZL_PERMISSION='{"edit":"allow"}'` 3.6~7s 成功落盘。
  修复：`_start_server()` 删掉 `--settings`，改为注入环境变量
  `ZL_PERMISSION='{"edit":"allow","bash":"allow","*":"allow"}'`（常量
  `AUTO_APPROVE_PERMISSION`）。回归测试 `tests/test_zhanlu_kilo_write_permission.py` +
  `test_zhanlu_kilo_reap.py` 静态检查。局限不变：Kilo 在自己环境执行工具，Trae 只拿最终文本；
  全部批准（含写文件/执行命令）有破坏性操作风险。
- **长任务 4028 = Trae 客户端读超时先断，中转 timeout=600 根本没用上；加 SSE 心跳
  保活（仅 zhanlu）**：2026-12-14 19:07 Zap 重试 180 条历史请求，Kilo 侧
  `~/.local/share/zhanlu/zhanlu.db` 显示一路正常执行 20+ bash 工具到 3m44s、全
  `completed`，但池子失败链无 19:07 记录、recent_requests 无失败——中转 timeout
  已从 90 调到 600 根本没触发。判定：Trae 客户端约 90s 读超时先断开报 4028，
  转调到 600 无效（谁先超时谁说了算）。修 write 权限 bug 前是上游卡死，修好后
  变成"上游正常但慢"，暴露出第二个问题。修复：`app/routes.py` 新增
  `_zhanlu_stream_with_heartbeat()`，仅 `stream=True 且 adapter.kind=="zhanlu"` 时
  进入：chat 丢后台 asyncio task，等待期间每 `ZHANLU_HEARTBEAT_INTERVAL=15s` 发一帧
  `ZHANLU_HEARTBEAT_FRAME=b": ping\n\n"`——SSE 注释帧，OpenAI 客户端忽略、不进
  对话历史、不计 token，socket 有字节即重置 Trae 读超时。其他通道（mobilework /
  official）仍走原 `run_in_threadpool(adapter.chat)` 路径，一行未改。
  **局限**：流一旦 begin 无法再降级换通道，chat 失败在流内发 error 帧 + [DONE]；
  chat_task 在 finally 里 cancel 防泄漏（Kilo 侧可能仍继续跑，属既有"断开≠停止"）。
  若 Trae 是墙钟总时长超时（非读超时）则心跳无效，需实测确认。回归测试
  `tests/test_zhanlu_kilo_heartbeat.py` 16 项（静态 6 + 异步集成 10）。
  **实测生效**：19:31 一条 Trae `auto-router`→zhanlu 长任务 latency=110.26s（超过
  90s 门槛）仍 `ok:true`、token 正常入账；chain_fail_trace 停在重启前、无新增。
- **zhanlu 思考过程（reasoning_content）映射：POST 只回最后一条 message，必须走 GET 拿
  完整历史**：2026-12-14。心跳修好后用户反馈"没思考过程"。证据链：`rc_trace` 里
  zhanlu 通道 28 条全 `rc_len=0`（心跳上线前后皆然），而 deepseek-api/strata/minimax
  通道 `rc_len>0` 数千条——排除心跳回归，是 zhanlu 适配器从未产出 reasoning。
  从 `~/.local/share/zhanlu/zhanlu.db` part 表抓到真实结构：assistant 轮次有独立
  `{"type":"reasoning","text":"..."," time":{...}}`，全库 1268 段、近 100 万字。
  关键坑（第二层根因）：独立 serve 探测确认 `POST /session/{sid}/message` **只返回最后
  一条 message**（多轮 agent 任务中间每轮的 reasoning 都不在），而
  `GET /session/{sid}/message` 返回完整消息 list（user + 每个 assistant 轮的
  reasoning/tool/text）——实测同一会话 POST 只有 `text(4)`，GET 有 2 段 reasoning。
  修复 `app/adapters/zhanlu_kilo.py`：`_extract_reasoning()` 兼容 dict/list；新增
  `_fetch_reasoning()` 走 GET 汇总全部轮次 reasoning，失败优雅降级为空；`_sse_chunks()`
  先把 reasoning 切成 `delta.reasoning_content` 分片再发正文（字段格式与 web/official
  通道一致，Trae/Cherry 认这个）；非流式 message 也带 reasoning_content。正文与
  token 口径不变（step-finish 的 reasoning token 不并入 completion）。
  回归 `tests/test_zhanlu_kilo_reasoning.py` 21 项（多轮汇总/GET降级/stream顺序/token口径）。
- **长任务实时进度还原（思考+执行）：轮询 zhanlu.db**：2026-12-14。心跳解决了
  4028 但任务期间 Trae 全程静默（Kilo 一次性返回，无中间字节）。实测 zl.exe 会话库
  `~/.local/share/zhanlu/zhanlu.db` part 表**边执行边写**：reasoning 每 1~3s 一条，
  tool 每轮 step-start→reasoning→tool→step-finish。WAL 模式只读查询不阻塞写入，
  按 session_id 精确隔离（HTTP sid 与 part.session_id 同一格式，已验证），100 次增量
  查询平均 0.21ms。新增 `app/zhanlu_kilo_progress.py::ZhanluKiloProgress`：只读(query_only)按 sid
  增量读 part，双游标 `time_created`+`time_updated`（tool 是单行更新，status 从
  running→completed 就地改、time_updated 变大，只看 created 会漏完成态），callID+status
  去重；reasoning 原文、tool 的 running/completed/error 转成 `[执行]/[完成]/[失败]` 文本
  （含 bash command / write filePath / output 摘要，按用户要求**不脱敏**，输出截断防刷屏）。
  `chat()` 加 `on_session(sid)` 回调（默认 None，不影响其他调用方）把 sid 传给心跳循环；
  `_zhanlu_stream_with_heartbeat()` 每轮心跳前 poll 新进度转 `delta.reasoning_content`
  帧推送，任务完成后最终 poll 补齐；若实时推过 reasoning 则跳过结果里重复的 reasoning
  帧（仍收集统计）。失败全程优雅降级为空、绝不影响主链路，finally 关闭只读连接。
  仅 zhanlu+stream 生效，其他通道不动。回归 `tests/test_zhanlu_kilo_progress.py` 12 项 +
  heartbeat 16 项。注意：这些进度文本走 reasoning_content 通道，会计入对话历史（与
  Trae 思考框渲染口径一致），但 token 统计口径不变（仍取 step-finish 的 input/output）。
  **去重 bug**：首版在转发结果 chunk 时 `yield chunk` 写在循环外、跳过只作用于内层解析，
  导致实时进度推过 reasoning 后结果里的 24 字分片仍重复出现（实测 rc[4][5] 重复 rc[2]）。
  抽成纯函数 `_zhanlu_filter_chunks(result, drop_reasoning, ...)` 逐帧重组：drop 时剔除
  reasoning 帧、保留 content/usage/[DONE]/注释帧，半帧留 buf 跨 chunk 拼接，统计照常累计。
  回归 `tests/test_zhanlu_kilo_filter.py` 12 项。实测（20:21 重启后）多轮工具任务 reasoning
  帧 5 条全为实时进度、无重复分片，正文完整、DONE 正常。
- **Trae 思考始终只显示一行的真因 = 帧 id 不一致（2026-12-14）**：内容侧全试过
  （清 ANSI、`\r`→`\n`、恢复换行、双换行、切 24 字小片、伪装推理模型名
  `deepseek-reasoner`）Trae 仍压成一行。抓包发现 `_progress_frame()` 每条进度帧
  **现生成随机 id**（`uuid.uuid4()`），而结果帧各有自己的 id；Trae 按 id 分组渲染
  思考块，id 不同即被当成不同消息互相覆盖 → 永远只看到最后一片。
  **修复**：`_zhanlu_stream_with_heartbeat()` 入口生成一次 `stream_id`，进度帧复用它，
  `_zhanlu_filter_chunks(..., stream_id=...)` 把结果帧 id 也统一改写——整条流一个 id。
  仅 zhanlu 流式路径，其他通道不动。回归 `test_zhanlu_kilo_filter.py` F7 4 项（24 PASS），
  全量 33 脚本通过。实测（21:25 重启后）72 帧唯一 id=1，但 Trae 仍压成一行 →
  确认是 Trae 对 `auto-router`（非推理模型）把 reasoning_content 固定渲染成单行状态提示。
- **进度追加 content 通道 + 回传剥离（2026-12-14）**：Trae 把 reasoning_content 压成
  一行，正文区才按 Markdown 多行渲染。故进度**同时发两路**：reasoning_content（保留原样）
  + `delta.content`（多行显示，`ZHANLU_PROGRESS_AS_CONTENT` 开关，False 即回退）。
  content 进度用 `<!--zl-progress-->...<!--/zl-progress-->` 包裹；**关键**：Trae 会把
  进度当助手正文回传历史，`ZhanluKiloAdapter._messages_to_parts()` 对 assistant 先
  `_strip_progress()` 剥离标记段——否则上万字进度挤掉真实指令（历史仅留 16 轮）、
  让 Kilo 误以为上轮输出一堆执行日志，污染后续推理（很可能就是"模型循环"诱因）。
  证据：`zhanlu_diag` lens 显示真实 assistant 正文仅 184~476 字，而进度可达上万字。
  仅 zhanlu 流式路径，其他通道不动。回归 `test_zhanlu_kilo_adapter.py` 32 项 +
  `test_zhanlu_kilo_progress_slice.py` 15 项；全量 33 脚本通过。
- **进度渲染格式混乱修复（2026-12-14）**：用户反馈正文区"代码和文字混在一起"。
  根因两条：① tool output 是 grep 原始行（`- **粗体**`、`` ` ``、`>`），被当 Markdown
  正文渲染；② Windows 命令输出是 GBK，按 latin-1 解成 `²»ÊÇ` 乱码。
  **修法**（仅 `zhanlu_kilo_progress.py`）：`_tool_text` 把 command/output/err 包进
  ` ```text ` 代码块（与说明文字视觉分离、不被 Markdown 解析）；`_clip` 加
  `_fix_mojibake()`（逐行：无真 CJK 且 >=3 个 latin-1 字符 → latin-1→gbk，含真中文
  跳过防误伤）+ 去 PowerShell `#< CLIXML…</Objs>` 噪声；`routes._slice_progress`
  保护代码块：块内保持单换行（否则 `\n\n` 在代码块里变空行），块外仍硬换行。
  不打码（IP/路径/命令原文保留），只清编码与包裹。回归 `test_zhanlu_kilo_progress.py`
  22 项（P11 乱码/代码块/CLIXML）+ `test_zhanlu_kilo_progress_slice.py` 19 项；全量 33 通过。
- **进度正文去切片、整段一帧（2026-12-14）**：用户确认正文多行显示已正常后，
  问"都当正文了还需要 24 字切割吗"。结论：切片本来是给 `reasoning_content` 用的
  （连续小 delta 才被 Trae 渲染成可展开多行思考块，单个大 delta 压成一行），
  进度正文走 `delta.content` 后 Trae 按 Markdown 把连续 delta 拼接统一渲染，
  切片无收益、只徒增 SSE 帧数。改法（仅 zhanlu 流式路径）：`routes._slice_progress`
  → `_format_progress`，只保留换行规范化（块外单换行→`\n\n` 硬换行、```text 块内
  保持单换行），返回整段字符串；`_emit_progress` 里 content 直接一帧发完
  （首尾防污染标记仍各发一次）。reasoning 双路、心跳、Kilo 上下文剥离均不变。
  回归 `test_zhanlu_kilo_progress_slice.py` 改为 20 项（F1 整段不切片/F7 双路与标记/
  F8 代码块保护）；全量 33 脚本通过。未重启（等方便时加载）。
- **进度正文格式混乱根因修复：标记帧加换行隔离（2026-12-14）**：用户实测正文区
  "代码和文字混在一起"、标记裸露、段落黏行（"…让我并行执行。 [执行] bash…"）。
  用真实 part 数据复现程序实际发出的正文，定位两处确凿 bug（非渲染器问题）：
  ① `_format_progress` 输出以代码块闭合围栏 ``` 结尾，紧接着发 `<!--/zl-progress-->`
  标记帧，两者间无换行——CommonMark 要求闭合围栏独占行，否则代码块不闭合，
  后续标记/`[完成]`/下一段 ```text 全被吞进代码块；② 段末文字紧贴标记，相邻
  两段黏成一行。**修法**（仅 zhanlu 流式 content 路径）：新增
  `PROGRESS_FRAME_PREFIX="\n<!--zl-progress-->\n\n"`、
  `PROGRESS_FRAME_SUFFIX="\n\n<!--/zl-progress-->\n"`，`_emit_progress` 改发这两个
  常量包裹正文，围栏与 HTML 注释各自独占行。验证：真实会话拼接后闭合围栏黏行 0、
  标记裸露 0。reasoning 通道、防污染标记常量、剥离逻辑不变。回归
  `test_zhanlu_kilo_progress_slice.py` 增至 25 项（F9 围栏独占行/标记独占行/段落分隔）；
  全量 33 脚本通过。未重启（等方便时加载）。
- **嵌套代码块围栏修复（2026-12-14）**：用户反馈"开头不错、后又出问题"，贴出的
  22:40 段实为 22:39 重启前的旧流（该段进程列表只有 60172、无 66736，证据确凿）；
  用新代码对当前 session 复现，标记黏行 0、` ```text ` 围栏黏行 0，代码层面干净。
  但复现中发现真实缺陷：`ZhanluKiloProgress._tool_text()` 固定用 3 反引号包工具输出，
  而输出内容常自带 ` ```mermaid ... ``` `（如读取 progress.md 的拓扑图），
  内层短围栏把外层提前闭合，`_format_progress` 于是把 mermaid 块内单换行改成
  ` \n\n `，破坏图语法。**修法**：① `block()` 围栏长度自适应——取 `max(3, 内容中
  最长反引号串+1)`，保证外层比内层长；② `_format_progress` 正则改用
  `^(`{3,})...^\2` 行首锚点+反向引用，只按同长度成对围栏切块，块内原样、块外
  硬换行，也避免误判 reasoning 行间反引号。端到端验证：真实 session 的 mermaid
  块内双换行 0、标记黏行 0。回归 `test_zhanlu_kilo_progress_slice.py` 30 项
  （F10 嵌套围栏）+ `test_zhanlu_kilo_progress.py` 22 项；全量 33 脚本通过。未重启。
- **客户端断开自动 abort（2026-12-14）**：调研 zl.exe（Nuitka 打包）内嵌 SDK，
  确认暴露 `POST /session/{id}/abort`（Kilo/opencode 标准端点，另有
  `/session/{sessionID}/abort`）。此前 Trae 强制终止对话后，`gen()` 的 finally 只
  做 `chat_task.cancel()`——那仅取消 asyncio 包装，线程池里的 `adapter.chat` 仍在
  等 zl.exe，Kilo 已下发的命令继续跑；重试新建 session → 新旧命令并行。
  **修法**：① `ZhanluKiloAdapter.abort_session(sid)` 复用当前 serve 的 base/auth，
  独立 5s 短超时（主链路 600s，不能在 finally 同步阻塞事件循环），异常全吞、
  不 discard serve；② `_zhanlu_stream_with_heartbeat` 的 `_on_session` 把 sid
  存入 `session_id[0]`，finally 里当 `chat_task` 未完成（客户端提前断开）时先
  cancel 再 `adapter.abort_session(sid)`，正常完成不 abort。用 `hasattr` 防御
  兼容性。实测（独立 session）三个活动会话 abort 均返回 200/true。新增
  `test_zhanlu_kilo_abort.py` 15 项（A 端点/空 sid/异常吞掉、R 断开调 abort/完成不调/
  静态位置）；全量 34 脚本通过。未重启。
- **explorer 自愈**：托盘图标是注册到 explorer 进程的通知（`Shell_NotifyIcon`），
  explorer 一旦重启（崩溃/手动重启/装驱动），图标会消失但托盘进程仍活着——
  刷新循环每 3 秒用 Toolhelp32 快照比对 `explorer.exe` PID，检测到变化即重新
  `NIM_ADD` 注册图标，图标自动回来，无需手动重启托盘。
- **访问日志默认关闭**：所有启动命令都带 `--no-access-log`。旧的 `pool.log` 里
  93% 是 `/healthz` 与管理页 `/admin/api/overview` 轮询；业务请求的模型/供应商/
  状态/错误已在 `logs/recent_requests.json`（固定 200 条），无需重复写。旧文件保留
  不删，但重启后不再增长；要临时看原始 HTTP 行，手动用 `--access-log` 起前台进程。
  另注意 uvicorn 默认 access 行**不带时间戳**，本来也不适合定位"几点几分"的问题；
  真要按时间排障，看带时间戳的 `pool.err.log` 与请求历史的 `time` 字段。
- **X-Forwarded-For 必须禁用**：所有启动命令都得带 `--no-proxy-headers`。uvicorn 默认
  信任来自回环的 XFF，客户端（如 trae-cn 的 AhaNet 加速层）自带一个公网 IPv6 的
  `X-Forwarded-For`，会把 `request.client.host` 改写掉，网段白名单于是把本地请求判成
  外部 → `404 {"detail":"Not Found"}`，且请求进不了路由，管理页日志一片空白。
  白名单只认真实 TCP 对端；不能靠放行 XFF 里的 IP 解决（该头可伪造）。
- **来源程序**：`client_origin.py` 在请求刚进来时用 `request.client.port` 查 psutil
  连接表（客户端 socket 的 laddr，不能用服务端 socket 的 raddr——那个 pid 是自己），
  映射出进程名写进最近请求；「本机」含回环和所有本机网卡地址（LAN/Tailscale/IPv6），
  本机程序用非回环地址访问自己也能查到进程名；真正来自其他机器的连接只记对端 IP。
  连接表 TTL 0.75s、进程名
  按 PID 缓存 10s，失败静默降级为 `-`。**TTL 快照里查不到该端口时要强制重扫一次**
  （2026-12-18 修）：旧逻辑查不到直接判 `unknown`，新起的短连接/连接池刚建的 socket
  不在 0.75s 前的快照里 → 20:09:59 那条记录 caller 显示 `-`，而相邻请求都是
  `Trae CN.exe`。强制重扫仍查不到才算真 unknown，且会把 `_table_at` 推到当前，
  TTL 内不会重复枚举。经过本地代理时显示的是代理进程，不是最终
  客户端进程；远端进程名系统层面无法获取。
- **服务管理**：子进程 `pythonw -u -m uvicorn app:app --app-dir app --host X --port Y --no-access-log --no-proxy-headers --loop win_loop:accept_retry_loop`，
  host/port 每次**重读 config.json**（管理页改端口后托盘也能跟上）。`--loop` 见 §3.16，缺了它线上会莫名自愈重启。
  退出 = 终止子进程 + 若端口仍被占则 `taskkill`（含非自己拉起的旧进程）。
- **开机自启**：HKCU `...\CurrentVersion\Run` 写入
  `"C:\Python314\pythonw.exe" "E:\Opengpt\llm-api-pool\tray.py"`（无管理员权限）。
  解释器解析顺序：`C:\Python314\pythonw.exe` → 当前解释器目录 → `sys.executable`。

---

## 7. 测试

```bash
C:\Python314\python.exe tests\test_pool_logic.py      # 49 PASS（熔断/降级/亲和/半开/熔断死锁回归/名称@供应商身份/严格白名单）
C:\Python314\python.exe tests\test_config_editor.py   # 37 PASS（校验/合并/掩码/原子写/内置保护/资源池/掩码key保护/安静时段）
C:\Python314\python.exe tests\test_dynamic_rank.py    # 27 PASS（四层排序/滞回/观察轮转/冷却冻结/选路集成/滑动窗口）
C:\Python314\python.exe tests\test_auto_router.py     # 48 PASS（虚拟 auto 配置/列表/选路/能力过滤/data URI 分流/熔断轮换/HTTP 端到端/选路可观测）
C:\Python314\python.exe tests\test_health_monitor.py  # 40 PASS（迟滞/白名单过滤/不可达503/恢复清熔断/enabled 落地/健康度/安静时段）
C:\Python314\python.exe tests\test_admin_auth.py      # 48 PASS（登录/会话/改密失效 + 总览多资源池分组）
C:\Python314\python.exe tests\test_launch_flags.py    # 6 PASS（启动参数含 --no-access-log / --no-proxy-headers）
C:\Python314\python.exe tests\test_win_loop.py       # 17 PASS（accept 瞬时失败不关监听：错误表/启动参数/loop 源码/真实 RST 风暴）
C:\Python314\python.exe tests\test_client_origin.py   # 13 PASS（本机进程名/外部 IP 归因/TTL 内新连接强制重扫）
C:\Python314\python.exe tests\test_model_health.py    # 115 PASS（清单核对/成功率/探测默认关/探失败拦截/冷却/对外列表/健康度/响应耗时/安静时段/虚拟池候选纳入检测）
C:\Python314\python.exe tests\test_quiet_gate.py     # 18 PASS（跨天/多区间/边界/坏配置按未启用/describe）
C:\Python314\python.exe tests\test_capability_probe.py # 28 PASS（极小请求/token用量核验/缓存/force/web跳过/URL回退/只收URL标记/失败不误判）
C:\Python314\python.exe tests\test_route_retry_rotation.py # 65 PASS（上游不可用同通道重试/跨通道轮换回退/4xx直达/熔断计数/虚拟与@cid/流式慢路径保活/中途断流/错误文本解析/配置默认值）
C:\Python314\python.exe tests\test_zhanlu_discover.py # 45 PASS（直连元数据发现 moma/* / 配置表优先 / chat 映射 / 失败降级 / Kilo 只读缓存不懒启动 / 探测并入与 source 口径 / 调用点接线）
C:\Python314\python.exe tests\test_anthropic_compat.py # 100 PASS（Anthropic Messages 兼容层：请求/响应/SSE 映射 + /v1/messages 端到端 + 鉴权/停用门禁/统计口径）
```

> 完整清单：`tests/` 现有 **47** 个 `test_*.py`，2026-12-30 全量逐一运行通过；
> 新增回归见 `test_zhanlu_discover.py`（zhanlu 动态模型发现，见文末 2026-12-24 修订）、
> `test_anthropic_compat.py`（3.15 Anthropic 兼容层）、`test_win_loop.py`（3.16 accept 韧性）
> 与 `test_meta_async.py`（3.17 元数据非阻塞刷新）。

> 必须用 `C:\Python314\python.exe`（带 fastapi 等依赖）。

---

## 8. 运维速查

- **换端口**：管理页「通道配置」改 `port` → 保存提示需重启 → 托盘「重启服务」。
- **web 账号被禁言**：总览页显示风控冷却剩余秒数；可「清除风控冷却」或等
  `muted_until` 到期自动解除。禁言期间 auto 自动降级到其它通道（日志有记录）。
- **「最近请求」全红**：先看 `last_error`；`context_length_exceeded` 类错误是
  客户端请求超上下文，不是池子故障。
- **模型突然从 `/v1/models` 消失**：先看供应商状态表的「可达性检测」列。显示「不可达」
  说明后台探测连续失败，修好网络后点「立即检测供应商」，连续两次成功即自动上线。
  若只是想观察不拦截，配置页把 `auto_disable` 关掉。
- **配置被误改坏**：`config.json.bak` 是最近一次保存前的备份（与当前配置同目录，默认在用户配置目录），可手动恢复。
- **服务起不来**：查 `logs/pool.err.log`（托盘/start.bat 的应用日志与启动异常）。
  访问日志默认关闭，旧的 `logs/pool.log` 不再增长，排查请求请查管理页「请求历史」。
- **Zhanlu 通道异常**（超时、停止后继续、长任务自动重发、进度不显示等）：先看
  `3.9.11` 的索引表与「排障速查」，按现象定位到 3.9.2~3.9.10 的具体小节；
  证据源统一在 `%APPDATA%\llm-api-pool\logs\`，不要看项目内的旧 `logs/`。

---

## 9. 已知限制 / 待办

- 流式中途断流：已记录指标，不自动切换（避免误判）；可手动改成半开切换。
  （2026-12-17：**尚未开始转发前**的同通道重试与跨通道轮换已实现，见 3.14；已开始向
  客户端转发后的中途断流仍不切换。流式慢路径在 20s 宽限后先回 200 SSE 保活。
  2026-12-18：中途断流现在会补发流内 error 帧 + `[DONE]` 并按失败记账，见 3.14。）
- ~~`/v1/models` 同 id 多提供商不可见~~ → 已用 `model@cid` 消歧语法解决（见 3.6）。
- `prefer_official` 字段预留，当前选路未实际使用。
- factory.py 预留 `openai` 通道 kind，尚未实现。
- token 估算为启发式（CJK 1 字/token、其余 4 字符/token），非精确分词。
- 配置与 `logs/` 都已迁到用户目录，删项目目录重新 clone 不会丢统计；但**换机器**
  不会自动带过去，迁移到新机器仍需复制 `%APPDATA%\llm-api-pool` 整个目录。

### 3.10 风控冷却必须纵深防御（2026-12-02）
- 现象：web 被上游禁言（`biz_code=5 user is muted`）后，服务一重启 `/v1/models`
  又短暂把 web 模型放出来。原因有两层：
  1. `WebAdapter.chat()` 只靠上层 `pool.is_reachable()` 拦，适配器自身不查冷却，
     绕过池子直连就会打真实上游；
  2. 可达性判定走 `health_monitor` 的「连续失败 2 次 × 间隔 30s」迟滞，
     重启后第一轮检测未完成前 `is_down()` 恒 False，出现 ~30s 暴露窗口。
- 修法：`chat()` 入口硬查 `guard.in_cooldown()` → `RISK_COOLDOWN`；
  `pool.is_reachable()` 先查适配器的 `guard.in_cooldown()`，命中即时不可达，
  不走迟滞（普通网络故障仍走迟滞）。
- 实测：重启后冷却剩 84451s，`/v1/models` 只剩 `auto-router`，不再暴露 web 模型。
- 调试纪律：验证 auto-router/路由一律用 `tests/` 里的 MemAdapter，**不要向真实
  web 上游发端到端 curl**；每次重启都会让 guard 的内存节流计数归零，真实请求
  会直接落到已被风控标记的账号上。

### 3.11 总览资源池的供应商归因不能被可用性过滤
- 配置里 `model_pool[].providers` 是**归因事实**，即使供应商正在风控冷却/停用也
  不能从总览里删掉，否则页面会误显示「未指定供应商」，用户无法判断模型归属。
- `admin_overview` 现在分别返回 `providers`（登记）、`available_providers`（对外可用）、
  `provider_states`（ok/cooling/disabled/unreachable/unknown）；前端 chip 带状态角标。
- 虚拟 auto-router 的候选列表用 `dict.fromkeys` 去重，避免同一供应商重复出现。

### 3.12 供应商运行状态统一出口
- `provider_runtime(pool)` 是管理页状态的唯一判据，优先级：配置停用 > 风控冷却 >
  熔断(open/half_open) > 主动检测不可达 > 正常。熔断来自真实请求失败，可达性来自
  主动探测，两者独立，都要展示。`/admin/api/config` 与 `/admin/api/overview`
  都返回 `provider_runtime`，总览的 `provider_states` 也复用它。
- 配置页资源池 chip 直接带状态角标（正常/已禁用/风控冷却/熔断中/半开探测/不可用），
  鼠标悬停显示详情（如冷却剩余秒数），便于决定资源池里的供应商是否移除。

### 3.13 管理页认证 / 网段白名单 / 并发（2026-12-02）
- **并发**：`chat_completions` 是 async，但适配器全是同步 requests。现在用
  `starlette.concurrency.run_in_threadpool(adapter.chat, ...)` 放进线程池，
  避免一个慢上游把 /admin、/healthz 全部卡住。web 的 `guard.wait_turn` 节流锁
  加 `max_queue_wait`（默认 30s，可配 `guard.max_queue_wait`）排队上限，
  超时抛 `web_budget_exceeded` 让池子切其它供应商，而不是把所有线程堆在锁上。
- **多 API key**：`keys` 本来就是数组，已支持多个 key；权限相同、无独立统计。
  当前瓶颈不在 key 数量，先不做 key 管理界面。
- **管理页认证**：新增 `app/admin_auth.py`，HMAC 签名 cookie（7 天，HttpOnly/Lax），
  会话含用户名+过期+密码指纹，改密码即失效。初始 admin/admin，配置段
  `admin_auth:{username,password}`；密码在 GET /admin/api/config 里掩码，
  留空保存沿用旧密码。所有 /admin/api/* 走 `_require_admin`（登录 + 网段），
  /admin 页面本身只需过网段（前端 401 弹登录框）。
- **网段白名单**：配置 `listen_networks`，默认 `127.0.0.1/32`、`::1/128`、
  `100.64.0.0/28`（Tailscale）。host 改 `0.0.0.0`，app.py 中间件按 CIDR 白名单过滤，
  白名单外 404。注意：托盘重启服务时会从磁盘读配置，**改配置必须先停托盘再写盘**，
  否则旧进程退出前把内存旧配置写回，回滚新值（这次踩过）。
- `tray.py` 健康/管理 URL 用 `_client_host()` 把 `0.0.0.0` 归一到 `127.0.0.1`。
- 测试新增 `tests/test_admin_auth.py` 25 PASS；全套 37+34+22+34+25=152 PASS。

- 2026-12-18：新增自定义虚拟地址池 `auto_pools`；管理页先把虚拟池做成独立分页，
  后按用户要求**合并回单一「资源池」页**：一行池切换条 + 默认池/自定义池共用同一套
  模型管理界面（检测加入、排序、拖动、移除、能力/上下文），切换整套刷新、内置池不可删。
  `tests/test_auto_pools.py` 85 PASS（P9 为单页合并断言），全套 43 套测试逐一运行全部通过
  （`test_auto_router` 75 PASS 无回归）。后续补齐见文末 12-18 两条修订（91 PASS）。
- 2026-12-18：管理页里「默认资源池」这个叫法全部换成 `auto-router`（切换条第一项、
  内置池优先模型卡、总览「资源池」列徽标、基础设置「全局优先模型」括号说明、
  不可删除的 toast 文案），代码注释与本文档同步；`pool_views[].label` 内置池返回
  `auto-router`（原来叫「默认资源池（内置）」）。改名只动展示文案，配置键名
  `auto_router` / `auto_pools` 与 `poolCur=-1` 的语义没变。
- 2026-12-18（续）：虚拟池候选的模态能力以前只落在候选自己身上，`model_capabilities()`
  只读 `model_pool` 条目，导致 coding-plan 的 `MiniMax-M4` 实测 `[text,image]`
  仍被判「缺图形」跳过。现 `AutoRouter._normalize_candidates()` 保留候选的
  `capabilities`/`image_data_uri`，`ChannelPool.model_capabilities()` 与
  `model_supports_data_uri_image()` 合并资源池条目 + 全部虚拟池候选（能力并集、
  `image_data_uri` 取保守）；选路/动态排序/显式模型校验共用这一处。详见 §3.8.1
  「候选能力参与选路」。`tests/test_auto_pools.py` 91 PASS（P11 新增 6 条），全套 43 套回归通过。
- 2026-12-18（续）：来源程序 `caller` 偶发 `-` 修复一并提交：`client_origin.OriginResolver`
  TTL 快照未命中时强制重扫一次（`tests/test_client_origin.py` 13 PASS）。
- 2026-12-18（续）：`/v1/models` 虚拟池窗口一律报 389120 —— 因为
  `_virtual_model_entries()` 取的是整个 `model_pool` 的最小值，而不在 coding-plan 候选里的
  `dsv4.1-flash@mobilework`(389120) 把 1048576 拖低了；同时 `AutoRouter._normalize_candidates()`
  把候选自带的 `context_length` 丢了。现改为 `_router_context_min()` 只看**本池候选**
  （候选自带值优先，缺了回退资源池条目），候选归一化保留 `context_length`。
  `tests/test_auto_pools.py` 97 PASS（P12 新增 6 条，含「不在候选里的低窗口模型不参与」
  与「全无实测值时不报窗口」反向对照）。

- 2026-12-22：**「MiniMax-M4 没熔断，平台却显示熔断」**——根因不是它又失败，而是
  **半开探针被 4xx 探针请求占死后永久卡在 HALF_OPEN**：09:35 前它连续 3 次
  「Token Plan 用量上限 (2056)」把 minimax 熔断器推到 OPEN（冷却 300s，09:40:20 到期）；
  到期后翻 HALF_OPEN，`half_open_probes=1`，唯一探针名额被一条请求用掉（`allow()`
  probes 0→1），但那条请求被 MiniMax 以 **400 `requires adaptive thinking; reasoning
  effort none is not allowed (2013)`** 拒了——`_decide()` 判 `UPSTREAM_REJECTED`
  → 不记熔断 → `record_failure` 不动作，**`probes` 永远停在 1**；
  `peek()` 从此恒返回 False → 选路每次 `_note_skip(..., "熔断中")`、请求历史全显示
  「MiniMax-M4@minimax：熔断中」，管理页 `provider_runtime` 显示 `half_open`；
  而实际熔断器 `fails=7` —— 没有「新失败」，只是名额没归还。
  修法：`_Breaker.release_probe()`（只减 HALF_OPEN 的 probes、不翻状态）+ `_on_failure`
  在 `breaker=False` 分支归还 + `routes` 在 `CancelledError`/kilo SSE 客户端断开时归还
  （`hasattr` 防御 FakePool）。**「半开探测中」与「熔断中」文案分开**：
  `AutoRouter._breaker_skip_reason()` half_open→「半开探测中」、open→「熔断中」
  （OPEN 时 `peek` 因 `_roll_over_locked` 不会翻）。`tests/test_pool_logic.py` 59 PASS
  （S11 新增 10 条，反向对照去掉归还会转红 1 条）；全套 44 套回归通过。
  运维兜底：管理页「复位熔断器」`POST /admin/api/breaker/reset` 或等下一次探针成功。

- 2026-12-23：**管理页去掉 1180px 限宽，铺满浏览器宽度；表格单元格默认不换行**。
  `.wrap` 原 `max-width:1180px; margin:0 auto` 让 1920 屏两边各空 ~370px；改 `width:100%`，
  只留 `padding:24px 20px 60px`。`th, td` 原只给 `th` 加 `white-space:nowrap`，现在
  `td` 也默认 nowrap，长文本列改用 `td.wrapcell`（`white-space:normal; word-break:break-word`）
  配 `max-width`：请求历史跳过原因(300px)/错误(240px)、后台任务标题(520px)、供应商可达性检测(340px)/
  最近错误(420px)、供应商模型清单(420px)、检测模型说明(520px)。原 `word-break:break-all`
  会在窄列里把英文/型号名从中间硬拆，改 `break-word` 只在超宽时整体折行。
  表格外层卡片 `padding:0;overflow:hidden` → `padding:0;overflow-x:auto`：全宽后列更宽，
  窄窗口时横向滚动而不是被 `overflow:hidden` 裁掉。`.fields-2/.fields-3` 从固定 2/3 列改
  `repeat(auto-fit, minmax(320px/280px, 1fr))`，宽屏自动多列、窄屏自动收敛，表单不被挤成细条。
  纯 `admin.html` 改动，每请求现读盘，**不用重启**。已跑 `test_auto_pools` 97 /
  `test_admin_auth` 48 / `test_zhanlu_kilo_typewriter` 32 全过。

- 2026-12-23（续）：**管理页加左侧状态色条**（参照 NetPivot 变更中心事件卡的 4px 实色左边框）。
  CSS：`.tone { --tone:var(--border); border-left:4px solid var(--tone); }` + `.tone-ok/-warn/-err/-info/-muted`
  （绿 #16a34a / 琥珀 #f59e0b / 红 #dc2626 / 蓝 #2563eb / 灰 #94a3b8，与 .badge/.chip 同源）；
  表格行用 `tr.tone-row.tone-*`（`td:first-child { border-left:3px solid var(--tone); }`，不占整行高度）；
  `.okbox`/`.errbox` 各加同色左边框。落点：总览统计卡（成功率≥95 绿、≥80 琥珀、否则红；
  可用供应商 全好/部分/全挂；可达性监测 开启运行/未运行/停用；安静时段 无效红/安静中蓝/启用绿/未启用灰；
  动态排序 关灰/冻结蓝/运行时绿；Token 类固定蓝。请求历史**失败行红、亲和失效琥珀，成功行不加条**
  ——20 行/页全绿会太吵）；资源池总览表行（已上线绿/部分可用琥珀/全不可用红/停用灰/虚拟蓝）；
  供应商状态表行（停用灰 / 熔断或不可用红 / 半开琥珀 / 正常绿）；后台任务行（运行中琥珀）；
  资源池 `.pool-item`（停用灰 / 任一供应商熔断·风控·不可达红 / 半开·未知·禁用琥珀 / 全正常绿）；
  供应商配置表行（停用灰 / 启用绿）。
  改完 `admin.html` 仍纯 CRLF；脚本 `node --check` 通过；实网 GET /admin 含新样式（不用重启）；
  `test_auto_pools` 97 / `test_admin_auth` 48 / `test_zhanlu_kilo_typewriter` 32 全过。

- 2026-12-23（续二）：**基础设置 / 资源池页各子区域卡片也挂左侧状态色条**。
  新增 `.tone-violet { --tone:#7c3aed }`（策略类：动态排序、池优先模型、自定义池设置）。
  HTML 卡片加 `id`：`card-global`(蓝) / `card-hc` / `card-mh`(启用绿、启用但线程没起琥珀、停用灰) /
  `card-dyn`(启用紫、关灰) / `card-quiet`(非法时段红、安静中蓝、启用绿、关灰) /
  `card-rr`(启用绿、关灰) / `card-save`·`card-addr`·`card-probe`(蓝) / `card-pool-list`(按池内行汇总：
  全正常绿、有半开/未知琥珀、有熔断/风控/不可达红、空池灰)；`builtin-preferred` 有本池名单紫 / 留空沿用全局蓝 / `-` 灰；
  `vpool-settings` 启用绿 / 停用灰。运行时状态由 `loadOverview()` 存 `window.moduleLive`
  （hcRunning / mhRunning / quietActive / quietInvalid），`applyCardTones()` 在 loadOverview 与 loadConfig 后统一刷。
  改完 `admin.html` 仍纯 CRLF、`node --check` 通过、实网 GET /admin 已含新 id/类；全套 43 套测试回归通过。

- 2026-12-23（续三）：请求历史表格单元格垂直居中（`#recent-body td { vertical-align:middle; }`）；
  原先继承全局 `th, td { vertical-align:top; }`，多行单元格（模型两行、跳过原因多行）会把
  同一行的单行文本顶到上沿。纯 `admin.html` 改动，刷新即生效。

- 2026-12-24：**虚拟池里取消勾选模型保存无效**（inner-only 取消勾选 glm-5.3-flash）。
  根因是三处都没接 `enabled`：① 前端 `poolCandidatesToConfig()` 只透传 `POOL_META_KEYS`，
  把候选的 `enabled` 丢在保存前；② 后端 `_validate_virtual_pool()` 不认候选 `enabled`（也未写入配置）；
  ③ `AutoRouter._normalize_candidates()` 没保留它、`_candidate_specs()` 也不按它过滤。
  修法：候选 `enabled` 全链路透传（前端两处映射、配置校验、归一化），`_candidate_specs()` 跳过
  `enabled=false` 的候选 → 选路/对外窗口最小/健康检测/`candidate_count` 都不再算它；
  `describe()` 输出保留候选 `enabled`；总览 `pool_views` 虚拟池行按候选 `enabled` 上报（停用行标灰）。
  `tests/test_auto_pools.py` 新增 P13（8 条，含前端映射与总览上报断言）→ 106 PASS；
  反向对照去掉 `_candidate_specs()` 过滤会转红 3 条。

- 2026-12-24（续）：**zhanlu 通道检测不到新上线模型（Kimi-k3.1-pro）**。
  现象：网关 `/gateway/v1/model/info` 已返回 `moma/kimi-k3.1-pro`（context 1048576、
  output 65536、input text+image），但管理页「检测模型」只列 5 个静态模型。
  根因：整条链路只认静态模型表 —— `model_probe.probe_zhanlu_direct` 取
  `DEFAULT_MODELS + ch.models`、`probe_zhanlu_kilo` 取 `DEFAULT_MODELS + ch.model_table`；
  两个适配器的 `_resolve()`/`list_models()` 也直接遍历 `self.model_table`。元数据早已
  拉到了（`provider_meta()`），只是没拿来「发现新模型」。
  修法：
  ① `adapters/zhanlu.py` 新增 `discovered_models(fetch=True)`（从 `provider_meta()` 取
     `moma/*`，排除 `moma/auto`，只认 `moma/` 命名空间）与 `full_model_table(fetch)`；
     `_resolve()` 先命中静态表（零成本），未命中才拉元数据；`list_models()` 遍历
     `full_model_table(fetch=False)`；未知模型报错文案用全表。
  ② `adapters/zhanlu_kilo.py` 同形方法，但 `discovered_models(fetch=False)` 默认**只读
     已缓存 `_meta`**：`supports_model()` 被探测/选路调用时不能为停用通道懒启动
     `zl.exe serve`；`list_models()` 先 `provider_meta()` 落缓存再取全表。
  ③ `model_probe`：`probe_zhanlu_direct(ch, adapter=None, fetch_meta=True)` /
     `probe_zhanlu_kilo(ch, adapter=None)` 有适配器时并入发现条目（`source=provider-meta`、
     `discovered=True`、窗口取官方 limit.context）；`probe_channel(ch, adapter=None,
     fetch_meta=True)` 透传；Kilo 路径仅在 `_proc_alive()` 或已有 `_meta` 时读取，
     不触网不拉进程。直连静态条目也带官方窗口（`admin_probe_models` 还会再用
     `meta_for` 统一覆盖）。
  ④ `admin_routes.admin_probe_models`：把 `pool.by_id(cid)` 的适配器传给 `probe_channel`，
     note 里标注「含 N 个新发现模型」。
  ⑤ `model_health._check_catalog_one`：清单核对传适配器且 `fetch_meta=False`（只读缓存，
     不刷 token/不等网络），兼容单参探测函数（`TypeError` 回退 `probe_channel(ch)`，
     测试替身只收 ch）。发现条目 `source=provider-meta` 非 `upstream`，`authoritative=False`，
     不会被误判下架。
  ⑥ 新模型只是「可被发现、可解析、可直连」；是否对外暴露仍由资源池白名单决定 —— 检测
     勾选「加入当前池」后保存生效（`/v1/models` 是严格白名单，不会自动多出模型）。
  实网只读核验（未重启服务、token 缓存有效期内）：`provider_meta()` 6 个模型，发现
  `kimi-k3.1-pro`，`meta_for` 窗口 1048576/text+image，`list_models` 6 个，`probe_channel`
  返回 6 条（1 条 discovered）。`tests/test_zhanlu_discover.py` 45 PASS；反向对照：去掉
  `moma/` 命名空间过滤会多出 `qwen-x` 转红；全量 43 套测试通过（`test_model_health` 115）。


### 3.16 accept 瞬时失败不得关监听 socket（win_loop.py，2026-12-29 新增）

**现象**：中转服务一天内「无故自动重启」两次（21:48 / 22:49）。`tray.log` 两次都是
`自愈重启：True`，不是人为重启；`pool.err.log` 两次重启前都有同一对错误：

```
[ERROR] asyncio: Accept failed on a socket
socket: <asyncio.TransportSocket fd=1104, laddr=('0.0.0.0', 8090)>
OSError: [WinError 64] 指定的网络名不再可用。
```

**根因**：CPython 3.14 的 `BaseProactorEventLoop._start_serving` 里，AcceptEx 抛
**任何** OSError 就 `sock.close()` 把监听 socket 关掉并退出 accept 循环。
Windows 上客户端连上后立刻 RST（常见于连接池探测/客户端超时断开）时 AcceptEx 完成
可能报 `WinError 64 ERROR_NETNAME_DELETED`。结果：进程还活着、8090 端口监听已死，
`/healthz` 全部超时 → 托盘连续探测端口不通且 healthz 失败 → `should_heal` 触发
自愈重启。已在 `E:/Temp` 用「阻塞事件循环 2s + 并发 connect 后 SO_LINGER RST」
稳定复现同一对报错（CPU 忙时 IOCP 完成包积压，RST 落在取消/完成竞态里）。

**修复**：`app/win_loop.py` 的 `ResilientProactorEventLoop`（uvicorn `--loop`
`win_loop:accept_retry_loop` 加载）：
- 瞬时 accept 错误（winerror ∈ {64, 121, 232, 1236, 10054}）只打一条 warning +
  指数退避（2ms 起，上限 50ms）后 `call_later` 重挂 `self._proactor.accept(sock)`，
  **不关监听 socket**；连续失败每 20 次再打一条，避免 RST 风暴刷日志。
- 非瞬时错误保持原行为（`call_exception_handler` + `sock.close()`）。
- `accept_coro` 后台 task 会以 `Task exception was never retrieved` 再报一次同样的
  异常，自定义 exception handler 把它降级成 debug。

**必须带 `--loop win_loop:accept_retry_loop`**：`tray.py`、`start.bat`、DEVNOTES
启动示例三处都已加。漏了这参数就退回 CPython 默认行为（下次客户端 RST 仍会打掉监听）。

**验证**：`E:/Temp/repro_accept*.py` 三次对照：默认 loop 风暴后端口 connect_ex
10035（端口占着但不 accept）、healthz 全超时；带 win_loop 后风暴中/风暴后 healthz
均 200、connect_ex 0、日志只有 `accept 瞬时失败…后重挂监听`。
`tests/test_win_loop.py` 17 PASS（含真实 proactor loop 的 RST 风暴重挂用例）。

### 3.17 元数据缓存过期不得阻塞 /healthz 与请求主链（2026-12-30 新增）

**现象**：3.16 的 `--loop` 生效后（`Accept failed` 停在历史 2 条，`winerror=64`
重挂日志正常），01:02 / 01:08 仍各自愈重启两次，之后托盘持续「运行中（异常）/已停止」
抖动。日志对应时刻有 `zl /provider meta failed: UpstreamError("Zhanlu serve 超时")`
以及 `供应商 jiutian / strata 可达性变化：不可达（timed out）`。

**根因**：`zhanlu` / `zhanlu_kilo` 的 `provider_meta()` 缓存 `max_age=3600`（1 小时），
过期后在 `_meta_lock` 内同步发 HTTP（`_META_TIMEOUT=20s`；`/provider` 约 9MB）。
这条路径被两处高频调用踩中：
- `/healthz` → `pool.snapshot()` → `a.list_models()` → `provider_meta()`；
- 请求主链 → `auto_router.build_chain` / `routes._pick_model` → `a.supports_model()` →
  `zhanlu._resolve()` → `full_model_table(fetch=True)` → `provider_meta()`。
缓存每小时到期时，一次 20s 同步 HTTP 就把 healthz 卡到超时，托盘 `should_heal`
连续 6 轮判「已停止」→ 自愈重启。这就是「一小时两次」的来源（3.16 只治了 accept，
没治这条同步阻塞）。

**修复**：
- 两个适配器各加 `_meta_refresh_lock` / `_meta_refreshing`，把拉取逻辑抽成 `_fetch_meta()`：
  **只在刷新锁内做网络 I/O，完成后短暂持 `_meta_lock` 写缓存**；缓存读取永不堵在 HTTP 上。
- `provider_meta(max_age=3600.0, async_refresh=False)`：默认同步（管理页/探测显式调用
  语义不变）；`async_refresh=True` 时缓存过期立即返回旧缓存/`{}` 并起守护线程刷新，
  去重由 `_meta_refreshing` 保证，失败仍只缓存 60s 便于自愈。
- `list_models()` 与 `zhanlu._resolve()` 走 `async_refresh=True`，所以 `/healthz`
  与请求主链永不同步联网。
- `app.py` `@app.on_event("startup")` 后台预热一次 `provider_meta()`，让新模型在启动后
  即进入发现缓存；缓存过期后由后台刷新自动更新（动态发现语义保留）。
- `/healthz` 改为**纯内存轻量探针**：不再调 `pool.snapshot()` 遍历适配器做
  `list_models()`/`health()`，只按 `health_monitor.describe()` 的 `down` 集合算
  `channels`/`channels_ok`。托盘判活链路从此与任何适配器 I/O 彻底解耦。
- 托盘 `status_text()` 与 `_refresh_loop` 改**以 healthz 为第一判据**：端口探测只作辅助。
  `port_listening` 是「连上即断」的 TCP 短连接，本身就是 WinError 64 的来源之一，
  事件循环繁忙或 accept 重挂退避窗口里 1.5s 内可能不完成；原先端口探测优先会让图标
  频繁抖成「已停止」/「运行中（异常）」。healthz 正常一律「运行中」且清零
  `down_streak`；healthz 失败但端口通则「运行中（异常）」；两者都不通才进入自愈观察。
  `tests/test_tray_selfheal.py` 20 PASS（含新守卫「判活以 healthz 为准」）。

**验证**：`tests/test_meta_async.py` 13 PASS（慢 HTTP 夹具下 `list_models()` /
`supports_model()` 均在 0.1s 内返回，刷新期间 `_meta_lock` 不争用，后台完成后新模型可见，
且只刷新一次）；`test_zhanlu_discover.py` 45 PASS。

**2026-12-30 追加：healthz 偶发超时的最后一类来源**
- `/healthz` 原来是 `sync def`，FastAPI 会丢进 anyio 默认线程池（40 线程）。上游慢/重试链
  一旦把线程池占满，healthz 即使已纯内存也会排队超过托盘 2.5s 超时；对照实验
  （`E:/Temp/test_pool_queue.py`，40 个 5s 慢请求占满线程池）：`/sync_hz` 3s 超时失败，
  `/async_hz` 200 / 13ms。现改为 `async def healthz`，直接绕过线程池。
- `app.py` 增加 `_loop_lag_watch()`：每 0.25s 检查事件循环延迟，超过 0.5s 把当前线程栈
  打进 `pool.err.log`（`事件循环卡顿 X.XXs`）。若以后仍有 healthz 超时，日志可直接归因
  是线程池排队（已免疫）还是事件循环同步阻塞（按栈定位）。
- `tests/test_health_monitor.py` 加 3 条守卫（healthz 为 async、不调 `pool.snapshot()`、
  有卡顿探针），43 PASS。

### 3.18 mobilework 通道模型表是静态映射，不是自动检测（2026-12-30 修订）

**现象**：管理页/通道模型列表里 mobilework 显示 3 个模型（auto / coding / dsv4.1-flash），
但官方现在只剩 `auto`。

**根因**：`app/adapters/mobilework.py` 的 `from_config()` 里 `defaults` 写死了 3 条映射，
`config.json` 的 mobilework 通道未配置 `models` 覆盖，因此 `list_models()` 原样列出 3 条，
**没有任何自动检测**。上游本地代理（端口文件 `~/.mobilework/model-proxy-port`，当时 11911）
也没有 `/v1/models` 之类的动态模型列表端点（均 404），所以本通道无法自动发现模型，
只能维护映射表或由 `config.json` 覆盖。

**实测上游路径**（空 messages 的 POST，不触发模型调用）：
- `/p/mw-auto/chat/completions` → 400 参数校验失败（路径存在，auto 可用）；
- `/p/moma-coding-auto/chat/completions` → 404（已移除）；
- `/p/moma-dsv4-1-flash/chat/completions` → 502 `model provider ... not registered in signing proxy`。

**修复**：`defaults` 只保留 `auto`，`_resolve()` 空模型名默认也从 `dsv4.1-flash` 改为 `auto`；
`config.json` 的 `model_pool` 里 `dsv4.1-flash@mobilework` 条目未擅自删除（用户配置），
但适配器不再支持它，`/v1/models` 与路由自然过滤。官方以后上线新模型时，需在
`config.json` 通道 `models` 或本文件 `defaults` 补映射。
**管理页「模型检测」的第二份写死表**：`app/model_probe.py` 里另有一份 `_MW_DEFAULTS`
（与适配器表三条相同、desc 文字略不同），`probe_mobilework()` 在代理无 `/models` 时回退到它，
所以只改 `mobilework.py` 后页面上仍显示 3 个。现将 `mobilework.py` 的 defaults 提为模块级
`DEFAULT_MODELS`，`model_probe.py` 改为 `from adapters.mobilework import DEFAULT_MODELS as _MW_DEFAULTS`，
两处共用单一数据源。`tests/test_mobilework_msgid.py` 16 PASS（含「默认只列出 auto」「空模型名
回退 auto」「管理页探测复用同一份表」「模型检测只列出 auto」守卫）。
