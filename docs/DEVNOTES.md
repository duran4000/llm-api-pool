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
  `routes` 在 `CancelledError` / SSE 客户端断开时归还。文案区分：half_open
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
  ② `capability_probe` 对 `kind == "zhanlu"` 走 `meta_for()`
  采信 `/gateway/v1/model/info` 的 `modalities.input`，不发极小请求。实测 5 个模型：
  deepseek-v4.1-flash / deepseek-latest-flash / glm-5.3-flash / qwen3.6-35b-a3b =
  text+image，glm-5.3 = text；`image_data_uri=True`；detail 注明「直连 /gateway/v1/model/info」。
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

#### 3.9.2 模型名去掉通道前缀 + zhanlu 内置化（2026-12-15）

**改法**：彻底删除「模型名前缀」机制，只保留裸模型名；`config_editor` 保存时
`pop` 掉历史残留字段 `name_prefix`，`admin.html` 删除对应输入框，
`config.example.json` 与运行配置同步清理。

- **统计迁移**：磁盘 `token_ledger.json` 的 `by_model` 里 zhanlu 通道旧明细
  一次性改名并合并（同键只累加明细、总量字段一字未动），
  `scripts/migrate_ledger_names.py` 执行；`TokenLedger._load()` 另有按
  「通道 id + 连字符」动态识别旧名的幂等归一兜底，防运行中的旧进程写盘回写。
- **内置通道**：`config_editor.PROTECTED_KINDS` 与 `admin.html` 的
  `PROTECTED_KINDS` 加入 `zhanlu`。与 mobilework 一致：可改名（id/name）、
  可启停，不可删除或改类型。

---

#### 3.9.3 管理页供应商身份配色（2026-12-15）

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

#### 3.9.4 zhanlu 直连通道（原 zhanlu1，2026-12-16）

**来源与当前身份**：方案最初来自外部交接文档 `HANDOFF.md`（用户自行引入，仓库未跟踪），
主张绕开湛卢客户端的 agent 中间层，用本机登录凭据直调上游 `aigateway` 的标准 OpenAI
接口。该文档的可用内容已全部吸收进本节，原文已于 2026-12-16 删除，不再保留。
实现完成后按用户要求做了标识对调：

| 通道 | 对外 id / 模型后缀 | 内部 `kind` | 当前状态 |
| --- | --- | --- | --- |
| 上游标准 API 直连 | `zhanlu` / `模型@zhanlu` | `zhanlu` | **启用、已实测** |

`kind` 命名经历了两步：2026-12-16 直连落地时先叫 `zhanlu1`，
2026-12-17 统一为 `zhanlu`，并用顶层 `kind_schema = 2` + `_LEGACY_KIND`
把旧 `zhanlu1` 配置迁移到 `zhanlu`（见下文）。对外后缀取自 `cid`，
所以换 id 就能换后缀，不需要改核心路由。2026-12-30 历史本地桥接通道（含其代码、测试与专属文档）已彻底移除，
只保留本直连通道。

---

**关键算法 1：本机凭据解密（`app/zhanlu_auth.py`）**

基目录 `~/.local/share/zhanlu`，另读 `%LOCALAPPDATA%\Zhanlu\computer-id`。
主密钥 `.zhanlu-auth.key` 必须是 **32 字节**，作为 AES-256-GCM key。
统一解密函数 `_dec(iv, data, tag, aad)`：base64 解码 `iv`、`data`、`tag`，
把 `data || tag` 作为 AESGCM 密文，AAD 按字段固定：

- `sessionId`：`auth_zhanlu.json` → **active 账户**（`accounts.lingji` 或 `accounts.ecloud`，
  按 `metadata.loginType/loginEnv` 判定）的 `metadata.iv/tag` + `key`（密文），无 AAD。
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

通道标识与脚本名按内部 `kind` 对齐：

| 通道 | 适配器 | 鉴权/辅助 | 测试 |
| --- | --- | --- | --- |
| `zhanlu`（kind=`zhanlu`） | `app/adapters/zhanlu.py` | `app/zhanlu_auth.py`、`scripts/probe_zhanlu_credentials.py` | `tests/test_zhanlu_adapter.py`、`tests/test_zhanlu_auth.py` |

**kind 命名彻底统一（2026-12-17，二阶段）**

直连通道落地时对外 id/内部 kind 先叫 `zhanlu1`，随后统一为 `zhanlu`：

- `config_editor` 的 `CHANNEL_KINDS`/`PROTECTED_KINDS`/`KIND_LABEL`/
  `_validate_channel`/`_DEFAULT_TIMEOUT`、`factory._ADAPTER_KINDS`、`model_probe._PROBES`、
  `context_probe.measure_context`、`capability_probe`、
  `admin_routes.admin_probe_models`、管理页 `admin.html` 的字段区/文案/默认超时同步改。
- 旧配置兼容：`config_editor._LEGACY_KIND = {"zhanlu1": "zhanlu"}`，
  `normalize_legacy_kinds(cfg)` 只在顶层 `kind_schema != 2` 时迁移并写 `kind_schema = 2`；
  `validate_config` 输出必带 `kind_schema`。
- 启动迁移：`app.py::load_config` 做内存迁移并日志；`_migrate_config_file(CONFIG_PATH)`
  在启动时把磁盘旧 `kind` 迁移写回（`save_config` 自带 `.bak` 备份），随后 `load_config_safe()`。
  该项目根 `config.example.json` 已加 `"kind_schema": 2` 并写新 `kind`。
- 保留不改的 `zhanlu` 字符串：`token_ledger.py` 旧账本迁移（历史 key）。
- `model_probe` 函数：`probe_zhanlu_direct()`。

---

**当前落地状态（2026-12-16 晚）**

- 已完成启用、真实短对话实测与托盘自愈重启：`deepseek-v4.1-flash@zhanlu` 返回
  HTTP 200、`X-Bridge-Source: zhanlu`、正文 `OK`、usage 36+14=50；
  `/v1/models` 对外暴露 `deepseek-v4.1-flash@zhanlu`，不再有 `@zhanlu1`。
- Token 账本归属随改名迁移：原 `zhanlu1` 的 55 token → `zhanlu`（总量不变）；
  迁移后实测 50 token 入到新 `zhanlu`。
- 管理页“检测模型”最初报 `未知通道类型 'zhanlu1'`：根因是 `model_probe._PROBES`
  只登记了 `zhanlu`。已补 `probe_zhanlu_direct()`，从直连通道保存的模型映射生成清单
  （不联网、不消耗 token），`error=""`。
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
② 必须只启用直连通道、停用官方客户端作冷备份，否则 refreshToken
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
- 超过宽限仍未拿到可用结果：立即返回 **200 SSE**，先由 `slow_gen()` 每
  `ZHANLU_HEARTBEAT_INTERVAL`（15s）发 `: ping

` 保活（远小于 Trae ~90s 读超时）；
  - 后台任务完成后按 outcome 续流：`ok` → `_relay_stream_chunks()` 逐块转发
    （`iterate_in_threadpool` 读取适配器结果，记忆 usage/输出速度/`adapter.record(True)`/
    最近请求/trace）；
    `error` → 发流内 `data: {"error":{message,type,resolved?}}

` + `data: [DONE]

`；
  - **重试/轮换成功后对客户端完全透明**——客户端只看到延迟略增的同一个流；
  - 客户端取消：`CancelledError` 时 `_discard_outcome(task)` 取消未完成任务并关闭未消费的
    上游迭代器（避免线程/连接泄漏）；`slow_gen_guarded` 的 finally 也兜底丢弃。
  - 慢路径响应头在首字节前已发送，`X-Bridge-Source` 固定为 `auto`（真实来源在流内成功
    后写入最近请求 `source`/`resolved`，不再回头改头）。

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
   → 截断文本），`official` / `mobilework` / `zhanlu`（保留 `_error_message`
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
  Job Object 因嵌套 job 限制分配失败。
  2026-12-14 16:21 又发现**运行期泄漏**：401/403 与 `URLError` 分支只把
  `_proc/_port/_auth` 置空、没有终止旧进程，Job Object 只兜底服务退出，所以
  服务不重启就一直累积（实测 15:48/15:53/16:12 遗留 3 个）。新增
  `_discard_server()`：先 `terminate()` + `wait(3)` + 必要时 `kill()` 真回收，
  再清空引用；两个失败分支统一改走它。适配器测试增加静态与
  FakeProc 运行时断言。注意此改动是 Python 代码，**需重启服务才生效**。
  2026-12-15 17:10 又发现**热重载换池泄漏**（第三条路径）：`apply_config()`
  整池重建，每次 `build_adapters()` 新建适配器实例；旧实例被
  `atexit.register(self._cleanup)` 强引用钉住，`__del__` 永不触发，`_cleanup`
  只在进程退出时跑，旧实例名下懒启动的 `zl.exe` 因此活到服务重启（一次服务期
  9 次热重载累积 6~7 个）。Job Object 的前提就是「进程结束才回收」，而热重载
  不结束进程。修法：适配器加 `close()` = `_cleanup()` + `atexit.unregister`；
  `_cleanup()` 末尾清空 `_proc/_port/_password/_auth` 保证幂等；`apply_config()`
  在 `POOL.carry_over(old_pool)` 之后对旧池 adapters 逐个 `close()`。
  
- **瞬态超时不熔断**：2026-12-14 曾因 Trae 发「继续」把完整历史回放给池，命中
  `deepseek-latest-flash` 后上游卡死，适配器旧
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
C:\Python314\python.exe tests\test_zhanlu_discover.py # 35 PASS（直连元数据发现 moma/* / 配置表优先 / chat 映射 / 失败降级 / 探测并入与 source 口径 / 调用点接线）
C:\Python314\python.exe tests\test_anthropic_compat.py # 100 PASS（Anthropic Messages 兼容层：请求/响应/SSE 映射 + /v1/messages 端到端 + 鉴权/停用门禁/统计口径）
```

> 完整清单：`tests/` 现有 **32** 个 `test_*.py`，2026-12-30 全量逐一运行通过；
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
  在 `breaker=False` 分支归还 + `routes` 在 `CancelledError`/SSE 客户端断开时归还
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
  `test_admin_auth` 48 全过。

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
  `test_auto_pools` 97 / `test_admin_auth` 48 全过。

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
  `DEFAULT_MODELS + ch.models`；适配器的 `_resolve()`/`list_models()` 也直接遍历
  `self.model_table`。元数据早已拉到了（`provider_meta()`），只是没拿来「发现新模型」。
  修法：
  ① `adapters/zhanlu.py` 新增 `discovered_models(fetch=True)`（从 `provider_meta()` 取
     `moma/*`，排除 `moma/auto`，只认 `moma/` 命名空间）与 `full_model_table(fetch)`；
     `_resolve()` 先命中静态表（零成本），未命中才拉元数据；`list_models()` 遍历
     `full_model_table(fetch=False)`；未知模型报错文案用全表。
  ② `model_probe`：`probe_zhanlu_direct(ch, adapter=None, fetch_meta=True)`
     有适配器时并入发现条目（`source=provider-meta`、`discovered=True`、
     窗口取官方 limit.context）；`probe_channel(ch, adapter=None,
     fetch_meta=True)` 透传。直连静态条目也带官方窗口（`admin_probe_models`
     还会再用 `meta_for` 统一覆盖）。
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

**根因**：`zhanlu` 的 `provider_meta()` 缓存 `max_age=3600`（1 小时），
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

### 3.19 zhanlu 通道跟随官方 active 账号（移动云 / 灵畿，2026-12-30）

**现象**：用户在湛卢客户端从「移动云」切到「灵畿」后，客户端额度正常，但中转的
`zhanlu` 通道一直报 `401 SESSION_EXPIRED` / 「预算已超限」，熔断打不开。

**根因**：`app/zhanlu_auth.py` 写死读 `accounts.ecloud` 与 ecloud 网关；官方已把
`accounts.lingji` 置 `active=true`（`loginType=lingji_sso`、`loginEnv=lingji`），
旧 ecloud 凭据失效。两通道其实是**同一套 DPoP 协议**，差异只在地址：
- 灵畿鉴权根：`cloudSession.cloudBaseUrl` = `https://rdcloud.4c.hq.cmcc/cmdevops-aiplus-agent-gateway/zhanlu-cloud`；
  移动云为 `https://ecloud.10086.cn/api/query/zhanlu-cloud`。
- 灵畿模型网关：`cloudSession.gateways[0].baseUrl` = `https://rdcloud.4c.hq.cmcc/cmdevops-aiplus-agent-gateway/aigateway`。
- 刷新路径相同：`POST {cloudBaseUrl}/api/client-auth/refresh`，ES256 DPoP proof（htm/htu/iat/jti/
  `zl_computer_id`），返回 `accessToken` 与**轮换后的** `refreshToken`。
- 网关请求头相同：`Authorization: DPoP <accessToken>`、`DPoP: <proof(ath)>`、`X-ZL-Credential-ID: official`。
- `lingjiAccessToken`（Moss-Token JWT）是给 Moss Web API 的，**不是** aigateway 的 Bearer key；
  拿它直接调 `/gateway/v1/model/info` 会得到 LiteLLM `Virtual Key expected (must start with sk-)`。

**TLS 坑**：官方客户端随包带内网 CA `cmcc-internal-ca-bundle.pem`（CMCA Internal Root/Server CA），
两张 CA 的 BasicConstraints 都是非 critical。Python 3.14 `ssl.create_default_context()` 默认带
`VERIFY_X509_STRICT`，会报 `Basic Constraints of CA cert not marked critical`。`ssl_context()`
只清 `VERIFY_X509_STRICT`，保留链校验与主机名校验；CA 路径支持 `ZHANLU_CA_BUNDLE` 环境变量、
`ZHANLU_EXTENSION_PATH/resources/...` 与本机客户端安装目录探测，适配器也支持通道 `ca_bundle`。

**refreshToken 严格轮换**：服务端每次 refresh 都作废旧 token，新旧进程各刷一次必互踢。
`zhanlu_auth.py` 在灵畿通道刷新成功后做 CAS 写回 `auth_zhanlu.json`（核对 sessionId 与刷新前
token 未变，重加密 `profileCipher`），并把轮换 token 存进 `.direct-token.json`；若 401
`INVALID_REFRESH_TOKEN` 则重读磁盘凭据（客户端可能刚轮换过）再试一次。缓存按 `sessionId` +
`channel` 双重校验，切账号不会复用旧 token。

**回写必须保留 `cipherVersion`**（2026-12-31 实机事故）：客户端 `decryptProfile` 强制校验
`profileCipher.cipherVersion === "zhanlu-credential-v1"`，否则报 `Unable to decrypt credential
(invalid ciphertext or unsupported version)` 且无法登录；Python 侧解密不看该字段，所以中转
照常跑、只有客户端坏掉。回写时务必以原 `profileCipher` 为底 dict 只替换 `iv/data/tag`，
并显式写 `"cipherVersion": PROFILE_CIPHER_VERSION`。事故修复：补回字段 + 重启服务，
客户端随后启动的新进程无解密报错，中转真实请求 200。

**排障警告**：手动探测协议时若调了一次真 refresh 却没把轮换 token 写回官方文件，客户端的
refreshToken 会立即失效（`INVALID_REFRESH_TOKEN`），需在客户端重新登录一次恢复会话。

回归：`tests/test_zhanlu_auth.py` 38 PASS（含 active 切换、灵畿网关、缓存隔离、CAS 回写、TLS 上下文守卫）。
