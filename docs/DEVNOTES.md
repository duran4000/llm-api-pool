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
| 前台 | `python -m uvicorn app:app --app-dir app --host 127.0.0.1 --port 8090 --no-access-log --no-proxy-headers` | 调试用 |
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
    routes.py         # OpenAI 兼容路由（/v1/*，/healthz）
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
3. 路由层在链上逐个尝试，失败按 3.2 分类决定是否继续切下一个。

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
普通模型的 15s 亲和不受影响。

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
- 请求 `model="deepseek-chat@official"` = 强制走 official 通道，语义等同
  `pool_channel`：**绕过熔断、直达目标、失败不降级**。路由层把 body 的 model
  清洗成裸名再交给适配器（上游不认后缀）；亲和键用原始带后缀的 model，
  与裸模型的亲和隔离。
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

**内置通道**：`kind` 为 `web` / `mobilework` 的通道只允许改名（id / name），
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
- **探测时机**：`app/capability_probe.py` 按 `(模型, 供应商)` 内存缓存，命中不联网。
  只有管理页「加入资源池」（首次加入）和显式「重测能力」(force) 会调用
  `POST /admin/api/model-pool/capabilities`；`check_all` / `model-health/check`
  / 可达性检测都不碰能力探测。只探 image/audio；video 没有可靠最小样本、
  web 有风控，均跳过。网络/鉴权/5xx 视为「没测出来」，不写缓存。
  请求带 `persist:true` 时，服务端以磁盘配置为准只改该模型的 `capabilities`
  并原子写回 + 热重载，不覆盖页面其它未保存草稿；所以「重测能力」刷新后仍在。
  管理页展示为小标签，不再用下拉框编辑。
- 实现在 `app/auto_router.py`；`ChannelPool.__init__` 构造 `pool.auto_router`，
  热重载重建池子时一并重建。`_Breaker.peek()` 只读判断熔断状态，**不消耗半开探针**，
  避免候选筛选提前占用恢复名额。
- `aggregate_models()` 把虚拟条目放在列表首位：`id=auto-router`、`channel=None`、
  `virtual:true`、`owned_by:"llm-api-pool"`。它自身不受 (模型, 供应商) 白名单校验；
  每个候选真实模型都来自池内登记。
- 路由层：`chat_completions()` 先判 `is_virtual()`，用 `auto_router.build_chain()`
  得到 `chain` 与平行的 `chain_models`；调用适配器时按候选把 body.model 换成真实模型。
  应答头 `X-Bridge-Virtual-Model` / `X-Bridge-Resolved-Model` 标明落点；
  管理页「最近请求」也显示 `auto-router → 真实模型@供应商`。
- 虚拟模型不能与池内真实模型重名（配置校验拦截），也不能同时带 `pool_channel`
  （400 `channel_conflict`）；要固定供应商直接用 `模型@供应商`。
- 管理页「虚拟自动模型」卡片可配启用/ID/策略/轮换范围/候选；供应商改名时同步候选引用。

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

#### 3.9.2 Zhanlu 本地 CLI 适配器（zhanlu.py，2026-12-14 新增）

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
  agent:"build", variant:"none", parts:[{type:"text",text:...}]}`。
  `?stream=true` 实测仍一次性返回完整 JSON，流式由适配器自行切分成 OpenAI SSE。
- **token 口径（重要）**：`info.tokens.input` 是本轮新增输入，`cache.read`（~1.8 万）与
  breakdown 的 system/rules/skills/tools 是 agent 框架固定开销，**不计入中转 token 统计**。
  只回吐 `input`/`output`；`breakdown.messages` 是更纯的用户消息 token，可作对照。
- **模型**：默认 5 个（deepseek-v4.1-flash / deepseek-latest-flash / glm-5.3 /
  glm-5.3-flash / qwen3.6-35b-a3b），以 `zhanlu-` 前缀暴露，Kilo modelID 为 `moma/xxx`。
- **上下文**：无裸端点可做 preflight，context_probe 如实返回「无裸端点可实测」，
  配置沿用 MOMA 系列默认 196608，**不伪造实测值**。
- **配置**：channel `kind="zhanlu"`；model_pool 里 `zhanlu-*` 条目的 providers 指向 channel id
  `zhanlu`。`config.example.json` 默认 `enabled:false`（新装机需确认 zl_path 再启用）。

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
- **状态展示**：总览 `model_pool[].model_health` 与资源池 table 的 badge 取自同一份状态；
  3 秒轮询只在内容变化时重绘，不打断拖动。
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
  时才把覆盖该模态的模型提前，含 `image_data_uri=false` 分流）→ ③优先模型
  （`dynamic_sort.preferred_models`）→ ④质量档（滑动窗口健康度按 95%/70% 切三档，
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
  `aggregate_models` 让实测值优先于适配器内置表，虚拟模型报池中实测最小值。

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

---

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
    "affinity_window": 15, "prefer_official": false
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

响应头约定：`X-Bridge-Source`（实际通道）、`X-Bridge-Via`（选定通道）。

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
  按 PID 缓存 10s，失败静默降级为 `-`。经过本地代理时显示的是代理进程，不是最终
  客户端进程；远端进程名系统层面无法获取。
- **服务管理**：子进程 `pythonw -u -m uvicorn app:app --app-dir app --host X --port Y --no-access-log --no-proxy-headers`，
  host/port 每次**重读 config.json**（管理页改端口后托盘也能跟上）。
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
C:\Python314\python.exe tests\test_admin_auth.py      # 25 PASS（登录/会话/改密失效）
C:\Python314\python.exe tests\test_launch_flags.py    # 6 PASS（启动参数含 --no-access-log / --no-proxy-headers）
C:\Python314\python.exe tests\test_client_origin.py   # 9 PASS（本机进程名/外部 IP 归因）
C:\Python314\python.exe tests\test_model_health.py    # 63 PASS（清单核对/成功率/探测默认关/探失败拦截/冷却/对外列表/健康度/响应耗时/安静时段）
C:\Python314\python.exe tests\test_quiet_gate.py     # 18 PASS（跨天/多区间/边界/坏配置按未启用/describe）
C:\Python314\python.exe tests\test_capability_probe.py # 28 PASS（极小请求/token用量核验/缓存/force/web跳过/URL回退/只收URL标记/失败不误判）
```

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
