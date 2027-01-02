[English](README.md) | 简体中文

# Factorio 多智能体项目

本项目构建一套可复现的单智能体与多智能体框架，通过 Factorio 2.0 原生 Lua 运行时 API 游玩纯原版基础游戏（`2.1.28`，禁用 Space Age DLC：`DLC_SPACE_AGE=false`），同时提供游戏内原生观战叠加层（Overlay）与基于 TypeScript Vite 的浏览器可观测性控制台。

## 系统架构

外部 AI 智能体与自定义脚本通过单一写入的 Python FastAPI 桥接服务（Broker）接入，避免多个客户端竞争 RCON 套接字。Broker 通过 TCP RCON 串行调度运行在 Docker 无头服务器中的配套 Lua Mod，将所有事件原子写入可回放的 JSONL 日志，并向浏览器控制台推送实时遥测。

```mermaid
flowchart TD
    mcp_client["MCP 客户端 (Claude, Cursor, Gemini)"] -->|"MCP stdio 或 HTTP"| mcp_server["MCP 服务包装层 (FastMCP, 仅 HTTP)"]
    custom_bot["自定义脚本或编排器 (Python SDK)"] -->|"HTTP REST"| broker["FastAPI 桥接服务 (bridge/, 端口 8000)"]
    mcp_server -->|"HTTP REST"| broker

    broker -->|"串行 TCP RCON (127.0.0.1:27025 到 27015)"| factorio["Factorio 2.1.28 无头服务器 (Docker, 仅基础版)"]
    broker -->|"原子写入 JSONL"| runlog["可回放运行日志 (runs/run_id.jsonl)"]
    broker -->|"WebSocket 与分页 REST (/ws/events, /api/runs)"| dashboard["浏览器可观测性面板 (dashboard/, Vite 端口 5173)"]

    subgraph factorio_box["Factorio 2.1.28 运行时 (DLC_SPACE_AGE=false)"]
        factorio --- mod["配套 Lua Mod (mod/agent_bridge/)"]
        mod --- tasks["on_tick 寻路移动、计时开采与 RPC 分发"]
        mod --- overlay["游戏内原生观战叠加层 (LuaRendering 与 LuaGui)"]
    end

    factorio -->|"局域网联机 (UDP 34197)"| desktop["Factorio 2.1.28 桌面客户端 (60 FPS 人类观战)"]
```

### ASCII 架构简图

```text
+-----------------------+    +------------------------+    +-----------------------------------+
| MCP 客户端 (大模型)    |    | 自定义 Bot / 编排循环   |    | 浏览器可观测性控制台               |
+-----------+-----------+    +-----------+------------+    |  dashboard/ (TypeScript Vite)     |
            | MCP (stdio/HTTP)           | HTTP / SDK      |  - 智能体卡片与实时轨迹            |
            v                            |                 |  - 产量与电力实时图表              |
+-----------------------+                |                 |  - 2D 工厂地图与分页 JSONL 回放    |
| MCP 服务包装层         |----------------+                 |  - 暂停与人工指令控制              |
| (仅经 HTTP 调用 Broker)|                                  +-----------------+-----------------+
+-----------+-----------+                                                    ^
            | HTTP REST (单一 Broker, 禁止第二个 RCON 连接)                   | WS /ws/events + REST
            v                                                                |
          +------------------------------------------------------------------+
          |   Python FastAPI 桥接服务 (bridge/, 端口 8000)                    |
          |   - 单连接标准库 asyncio TCP RCON 客户端                          |---> runs/<run_id>.jsonl
          |   - 优先级队列 (control > action > telemetry)                     |
          |   - 暂停状态、指令收件箱、区域占用预约                             |
          +--------------------------------+---------------------------------+
                                           | TCP RCON (127.0.0.1:27025 -> 27015)
                                           v
+------------------------------------------------------------------------------------------------+
| Factorio 2.1.28 无头服务器 (Docker, linux/amd64, DLC_SPACE_AGE=false, auto_pause=false)        |
|   - 通过 server/entrypoint.sh 将只读挂载 /repo/server 与 /repo/mod 复制到 factorio_data 卷      |
|   - 配套 Lua Mod (mod/agent_bridge/): /agent_rpc, on_tick 任务调度, LuaRendering + LuaGui      |
+------------------------------------------+-----------------------------------------------------+
                                           | UDP 34197 (局域网联机)
                                           v
                         +-----------------------------------+
                         | Factorio 2.1.28 桌面客户端         |
                         | - 60 FPS 游戏内世界标注与路径线    |
                         | - 画中画视角 (PiP) 与一键跟随      |
                         +-----------------------------------+
```

## 核心特性

- **可复现的纯基础版 Docker 运行时。** 固定 `factoriotools/factorio:2.1.28` 与 `platform: linux/amd64`，设置 `DLC_SPACE_AGE=false`、`auto_pause: false`、固定地图种子 `424242` 与 `peaceful_mode: true`。通过 `/repo/server:ro` 和 `/repo/mod:ro` 只读挂载并由 `server/entrypoint.sh` 复制到命名卷，避免容器 UID `845` 的 `chown` 破坏宿主机文件权限。
- **单写入标准库 RCON Broker。** 基于 Python 标准库 `asyncio` 实现 TCP RCON 协议帧封装，完整支持超过 4 KB 的分片响应重组、优先级队列（`control > action > telemetry`）、超时即时关闭套接字防止流污染，以及通过 `EmptyDictAsList` 将 Lua 空表 `{}` 统一转换为 JSON 数组 `[]`。
- **混合公平玩法与异步 Tick 契约。** 每个智能体操控独立的 `character` 实体，采用 `LuaSurface.request_path` 逐帧碰撞寻路、按 `mining_time` 计时的公平开采与真实合成建造，同时开放有界全局地图与资源扫描（`scan_resources`、`scan_entities`、`check_placement`）和字符串方向映射（`"north"`、`"east"`、`"south"`、`"west"`）。
- **游戏内与浏览器双观测与运维体系。** 游戏内采用 Factorio 2.0 原生 `LuaRendering`（`LuaRenderObject`、自动淡出对话气泡与 3 秒机器人通讯连线）与 `LuaGui`（`256x192` 画中画视角及 `defines.controllers.remote` 跟随）；浏览器端采用 Factorio 工业暗色主题 TypeScript Vite 控制台，内置全高 `2D Map | DAG Graph | Split` 交互式 SVG 里程碑 DAG 工作区与节点检查抽屉、6 类统一阻塞任务与一键修复队列、右侧栏 `Roster | Comms` 机器人通讯流与指令输入器、顶部任务上下文条与统一任务控制弹窗（CLI 参数、二次确认重置世界与 5 步宏进度条）、Live Logs + LLM 决策检查器，以及严格只读的 `after_seq` 分页回放。
- **多智能体协同。** 支持单服务器并发运行多个智能体，内置按 `unit_number` 归属统计（`storage.entity_owners`）、带 120 秒心跳 TTL 自动释放的建议/严格区域预约，以及单智能体暂停与人工指令确认闭环。

## 快速开始

前置依赖：Docker Engine 或 Docker Desktop（支持 Compose v2）、Python 3.11–3.14 以及 Node.js 20+。

1. 安装桥接包与浏览器控制台依赖：

```sh
python -m pip install -e "./bridge[dev]"
npm --prefix dashboard install
```

2. 一键启动完整本地栈（Docker Factorio `2.1.28` 服务器、FastAPI 桥接服务 `:8000` 与 Vite 控制台 `:5173`）：

```sh
python scripts/dev.py stack
```

3. 打开浏览器控制台 `http://127.0.0.1:5173`（可选使用桌面客户端连接 `127.0.0.1:34197` 观战），并运行单智能体示例、多智能体里程碑 DAG 蜂群（支持零密钥启发式或配置 `GEMINI_API_KEY` 启用 Gemini）或通过 MCP 接入大模型：

```sh
python examples/hello_bot.py
python examples/gemini_swarm.py --mode heuristic --inject-fault
```

4. 运行环境自检、重置确定性存档（`seed: 424242`）或运行无需 Docker 的单元测试：

```sh
python scripts/dev.py doctor
python scripts/reset_world.py
python -m pytest -m unit -v -W error
npm --prefix dashboard test
python scripts/verify_dashboard_browser.py --json
```

完整端到端实战教程（含多智能体协同、区域预约、MCP 接入 [docs/mcp-usage.md](docs/mcp-usage.md)、离线回放模式与桌面观战 [docs/setup-server.md](docs/setup-server.md)）请参阅 [docs/run-agents.md](docs/run-agents.md)。

## 交付路线图

项目拆分为六个可独立验证的交付阶段（`PR-1` 至 `PR-6`），详细设计与验收标准见 [docs/plan.md](docs/plan.md)。当 `PR-2` 冻结 REST 与 WebSocket 契约后，`PR-3` 与 `PR-5` 可并行开发。

| 阶段 | 交付范围 | 依赖 | 状态 |
| :--- | :--- | :--- | :--- |
| `PR-1` | Docker Factorio `2.1.28` 纯基础版服务器、`server/entrypoint.sh`、固定种子、标准库 RCON 探针、重置与开发 CLI、单元测试 | 无 | 已完成 |
| `PR-2` | 配套 Lua Mod 核心（`mod/agent_bridge/`）、原生 `LuaRendering` 与 `LuaGui` 观战叠加层、FastAPI Broker、WebSocket 总线、`RunLogger` JSONL 日志、分页回放接口与样例回放数据 | `PR-1` | 已完成 |
| `PR-3` | 混合公平角色动作（`move_to`、计时 `mine_nearest`、`craft_item`、`place_entity`）、有界地图扫描、单一来源 Pydantic 动作注册表、炼铁验证脚本 | `PR-2` | 已完成 |
| `PR-4` | 异步与同步 Python SDK（`sdk.py`）、仅走 HTTP 的 `FastMCP` 服务（`mcp_server.py`）、`examples/hello_bot.py`、MCP 客户端配置文档、可选真实大模型冒烟测试 | `PR-3` | 已完成 |
| `PR-5` | TypeScript Vite 浏览器可观测性控制台（`dashboard/`）、Factorio 工业暗色界面、`LiveMapCanvas`、`TelemetryCharts`、`AgentRoster`、实时与回放模式严格隔离 | `PR-2` | 已完成 |
| `PR-6` | 多智能体协同（聊天广播、地图标记、带 120 秒 TTL 的区域预约）、多智能体对比面板、双智能体铁铜冶炼验证脚本与完整复现教程 | `PR-4`、`PR-5` | 已完成 |
| `PR-7` | Phase 2 世界事件中断、`AlertCoalescer` 告警聚合、60 Hz 受伤撤退反射、`repair_entity`、`scan_hostiles`、`POST /api/batch` 单 Tick 批处理与可选 SQLite `EventSink` | `PR-6` | 已完成 |
| `PR-8` | 确定性 `MilestoneDagReconciler`、`GET/POST /api/dag`（`dag_update`）、`examples/gemini_swarm.py`（`--mode heuristic\|gemini`、`--inject-fault`）与控制台标签页 3（`Milestone DAG`） | `PR-7` | 已完成 |
| `PR-9` | 长周期控制面（`/api/swarm/control`、`/api/dag/goal`、`/api/swarm/commands`、`/api/telemetry/llm`、`/api/checkpoints`、`/api/drills/*`）、人类实体保护、`scan_water_edges` 与蒸汽发电/自动化预设 | `PR-8` | 已完成 |
| `PR-10` | 机器人点对点通讯 `message_agent` 与游戏内气泡/3 秒连线（`comms` 事件）、Lua `handle_batch` 玩法白名单、控制台任务弹窗、标签页 4 `Live Logs` + LLM 决策检查器与交互式地图/名单控制 | `PR-9` | 已完成 |
| `PR-11` | 运维生命周期宏（`/api/world/reset`、`/api/swarm/launch`、`/api/swarm/stop`、`/api/swarm/runner`、5 步 `/api/macros/reset-and-run`）、Lua `scan_buildable_area` 建城规划与游戏内任务 HUD | `PR-10` | 已完成 |
| `PR-12` | 5 分区前置基地规划与 `green_science` 7 智能体蜂群预设（1.8 MW 蒸汽发电、4 实验室、6+ 组装机、红绿瓶自动化）、`craft_tree` 分片合成与节点级 `RuntimeBlocker` | `PR-11` | 已完成 |
| `PR-13` | 全高 `2D Map \| DAG Graph \| Split` 交互式 SVG DAG 工作区与节点检查抽屉、6 类统一阻塞修复队列、右侧栏机器人通讯流与指令输入器、任务上下文条与统一任务控制弹窗（CLI 参数与 5 步宏进度条）、无头 Chrome CDP 浏览器端到端验证器（`scripts/verify_dashboard_browser.py`） | `PR-12` | 已完成 |

## 文档与架构决策记录（ADR）

### 指南与规格文档

| 文档 | 类型 | 说明 |
| :--- | :--- | :--- |
| [docs/run-agents.md](docs/run-agents.md) | 实战教程 | 从克隆仓库到 `dev.py stack`、浏览器控制台、桌面观战、`examples/hello_bot.py`、MCP、多智能体区域预约与离线回放。 |
| [docs/setup-server.md](docs/setup-server.md) | 操作指南 | 启动无头基础版服务器、探测 RCON、重置存档以及桌面客户端联机观战步骤。 |
| [docs/mcp-usage.md](docs/mcp-usage.md) | 操作指南 | 在 Claude Desktop、Cursor、Gemini CLI 与 Streamable HTTP 中接入 `factorio-mcp` 及 `factorio://guide`。 |
| [docs/reference.md](docs/reference.md) | 接口参考 | FastAPI REST 接口、`WS /ws/events` 契约、MCP 工具目录与结构化错误码。 |
| [docs/investigation.md](docs/investigation.md) | 原理说明 | Factorio 2.0 Lua 通信通道、原生叠加层机制、`LuaFlowStatistics` 遥测与 2.0 引擎差异。 |
| [docs/plan.md](docs/plan.md) | 规格参考 | 锁定技术决策、核心数据结构、REST/WebSocket 契约、UI 设计与 `PR-1` 至 `PR-6` 验收清单。 |
| [docs/test-plan.md](docs/test-plan.md) | 测试参考 | 覆盖所有交付阶段的单元测试、实机测试、性能基线与大模型冒烟测试矩阵。 |
| [TODOS.md](TODOS.md) | 延期清单 | 明确延期处理的事项及其重新纳入范围的触发条件。 |
| [AGENTS.md](AGENTS.md) | 治理规范 | 强制分支策略、Conventional Commits 以及 Dev、Review、Testing 三角色零共享上下文隔离规则。 |
| [CONTRIBUTING.md](CONTRIBUTING.md) | 贡献指南 | 分支命名、Release Please 版本映射、ADR 编写流程与本地测试命令。 |

### 架构决策记录（ADR）

全部已锁定的架构决策索引见 [docs/adr/README.md](docs/adr/README.md)：

| 编号 | 标题 | 状态 |
| :--- | :--- | :--- |
| [0001](docs/adr/0001-lua-rcon-bridge-architecture.md) | Lua 配套 Mod 与单写入 RCON 桥接架构 | 已接受 |
| [0002](docs/adr/0002-base-game-docker-runtime-and-entrypoint.md) | 纯基础版 Docker 运行时与只读入口复制机制 | 已接受 |
| [0003](docs/adr/0003-hybrid-fair-play-and-async-tick-contract.md) | 混合公平角色规则与异步 Tick 执行契约 | 已接受 |
| [0004](docs/adr/0004-native-overlay-and-browser-observability.md) | 游戏内原生叠加层与 TypeScript Vite 浏览器可观测性 | 已接受 |
| [0005](docs/adr/0005-release-please-and-isolated-agent-workflow.md) | Release Please 自动化发布与三智能体隔离工作流 | 已接受 |
| [0006](docs/adr/0006-tiered-control-frequency-and-policy-agnostic-broker.md) | 分层控制频率与策略无关 Broker 边界 | 已接受 |
| [0007](docs/adr/0007-long-horizon-control-plane-and-live-intervention.md) | 长周期控制面、实时人工干预与联机安全原语 | 已接受 |
| [0008](docs/adr/0008-inter-agent-comms-overlay-and-console-control.md) | 智能体间通讯叠加层、批处理白名单与浏览器运维控制台 | 已接受 |

## 开发与发布工作流

本仓库执行自动化语义版本发布与严格隔离的多智能体研发流程：

1. **特性分支与 Conventional Commits。** 所有改动必须在带前缀的特性分支（`feat/<slug>`、`fix/<slug>`、`docs/<slug>`、`ci/<slug>`、`chore/<slug>`）上完成。GitHub Actions（`.github/workflows/ci.yml`）在 PR 阶段校验 Conventional Commit 标题，并在 Python 3.12 上执行 `pytest -m unit -v -W error`。
2. **Release Please 自动发版。** 符合 Conventional Commits 的提交合并至 `main` 后，`.github/workflows/release-please.yml` 会依据 `release-please-config.json` 与 `.release-please-manifest.json` 自动维护版本号、标签与 `CHANGELOG.md`。
3. **三角色零共享上下文隔离。** 每个 PR 依次经过三个对话历史完全隔离的独立会话：**Dev Agent** 负责按规格实现与提交；**Review Agent** 仅基于 `git diff main...HEAD`、仓库代码与 ADR 给出审查结论；**Testing Agent** 独立检出分支执行单元、实机与性能验证并提交原始实测证据。

完整流程与检查项见 [AGENTS.md](AGENTS.md) 与 [CONTRIBUTING.md](CONTRIBUTING.md)。
