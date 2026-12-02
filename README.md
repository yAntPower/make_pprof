# Docker Go 内存暴涨自动 Pprof 监控工具

本工具专门用于监控 **Docker 容器内 Go 程序无规律、不定时的内存暴涨**场景：通过 Docker Socket 高频监测容器真实内存占用（Working Set / RSS），在发现**内存骤增（正在暴涨）**、**持续上涨（暴涨趋势）**或**突破阶梯水位**时，第一时间自动拉取 `heap`、`allocs`、`goroutine` 堆栈与 `memstats` 快照，并在数秒后自动补采一份用于 `pprof -base` diff 分析，帮助你精准定位内存暴涨的代码根源。

## 核心特性

- **Docker 容器真实内存监控**：直接通过 `/var/run/docker.sock` 获取目标容器真实内存（自动按 cgroup v1/v2 扣除可回收 `inactive_file` 缓存，与 `docker stats` 保持一致），能捕获 Go 堆内存、Goroutine 栈暴涨、GC 未归还 OS、CGO 堆外内存等各类 OOM 诱因；未指定 `-container` 时也可降级通过 `/debug/vars` 监控。
- **三种触发机制组合**：
  1. **骤增触发（正在暴涨）**：滑动窗口（默认 `30s`）内内存净增超过 `-spike-delta-mb`（默认 `200MB`），或涨幅超过 `-spike-percent`（默认 `30%` 且净增 `>= 50MB`）。
  2. **趋势触发（暴涨趋势）**：连续 `-trend-count` 次（默认 `6` 次）单调上涨且累计增量达到 `-trend-delta-mb`（默认 `100MB`），在撞上 OOM 线前提前采样。
  3. **阶梯水位（兜底保命）**：按容器内存限制占比（默认 `60%,75%,85%`）或绝对内存（`-level-mb`）分档触发，**更高档位可无视普通冷却立即触发**，确保 OOMKill 前至少留住最后时刻的现场。
- **面向定位根源的采集策略**：
  - 触发瞬间极速抓取低开销核心内存包：`heap.pprof`、`allocs.pprof`、`goroutine.pprof`、`goroutine_full.txt`（`debug=2` 完整可读协程栈）、`memstats.json` 和 `snapshot.json`。
  - **自动二次补采（Diff 利器）**：触发后默认间隔 `5s` 自动补采 `heap_after_5s.pprof` 和 `allocs_after_5s.pprof`，直接对比暴涨期间净增分配。
  - **自动基线快照**：启动连通后自动在 `baseline/` 目录保留一份正常水位快照，用于与暴涨现场做对比。
  - `cpu` 与 `trace` 默认关闭（高内存压力下抓 `trace` 易诱发 OOMKill），按需通过参数开启。
- **长期挂机可靠性**：无外部依赖（纯 Go 标准库）、每次请求严格超时与连接回收、原子写文件防半截损坏、支持 `-max-dumps` 自动清理老目录避免撑爆磁盘、`SIGINT`/`SIGTERM` 优雅退出。

---

## 前提条件

1. 目标 Docker 容器内的 Go 程序已开启 `net/http/pprof`（以及可选的 `expvar`），且监听在 `0.0.0.0:<端口>`（不能仅监听 `127.0.0.1`，除非共享网络命名空间）。
2. 运行本工具的环境能够访问目标 pprof 端口，且具备读取 `/var/run/docker.sock` 的权限（用于获取容器真实内存）。

---

## 编译与运行

### 1. 编译

```bash
go build -o make_pprof .
```

### 2. 推荐运行示例

**场景 A：监控宿主机上的 Docker 容器（已做端口映射 `-p 6060:6060`，容器设置了内存限制）**

```bash
./make_pprof \
  -container my-go-service \
  -target 127.0.0.1:6060 \
  -save-dir ./pprof_dumps \
  -interval 2s \
  -spike-window 30s \
  -spike-delta-mb 200 \
  -spike-percent 30 \
  -trend-count 6 \
  -trend-delta-mb 100 \
  -level-percents 60,75,85 \
  -followup-delay 5s
```

**场景 B：目标容器未设置 `--memory` 限制（使用绝对 MB 水位阶梯）**

```bash
./make_pprof \
  -container my-go-service \
  -target 127.0.0.1:6060 \
  -level-percents "" \
  -level-mb 1024,2048,3072 \
  -spike-delta-mb 256
```

**场景 C：跨机器/无 Docker Socket 权限，仅通过 `/debug/vars` 监控**

```bash
./make_pprof \
  -target 10.0.0.12:6060 \
  -level-percents "" \
  -level-mb 2048,4096 \
  -spike-delta-mb 200
```

---

## 命令行参数一览

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `-container` | `""` | Docker 容器名或 ID（填写后启用 Docker 真实内存监控；留空则用 `/debug/vars`） |
| `-docker-sock` | `/var/run/docker.sock` | Docker Unix Socket 路径 |
| `-target` | `127.0.0.1:6060` | 目标 Go 程序 pprof 地址 (`host:port`) |
| `-save-dir` | `./pprof_dumps` | 快照输出目录 |
| `-interval` | `2s` | 内存检测间隔 |
| `-status-interval` | `30s` | 定期输出当前内存水位日志间隔（`0` 关闭） |
| `-spike-window` | `30s` | 骤增检测滑动窗口时长 |
| `-spike-delta-mb` | `200` | 窗口内绝对增长触发阈值（MB，`0` 禁用） |
| `-spike-percent` | `30` | 窗口内相对涨幅触发阈值（%，`0` 禁用） |
| `-spike-min-pct-mb` | `50` | 触发相对涨幅时的最小绝对增量（MB，防止低基数抖动误报） |
| `-trend-count` | `6` | 连续单调上涨次数阈值（`0` 禁用） |
| `-trend-delta-mb` | `100` | 连续上涨累计最小增量（MB） |
| `-level-percents` | `60,75,85` | 容器内存占比阶梯阈值（逗号分隔，空串禁用） |
| `-level-mb` | `""` | 绝对内存阶梯阈值 MB（逗号分隔，如 `1024,2048`） |
| `-cooldown` | `60s` | 常规骤增/趋势触发后的冷却时间（高阶梯水位可突破冷却） |
| `-followup-delay` | `5s` | 暴涨触发后二次补采间隔（用于 diff，`0` 关闭） |
| `-periodic-interval` | `0` | 定期兜底采集间隔（如 `30m`，默认 `0` 关闭） |
| `-baseline` | `true` | 启动首次连通时自动保存正常基线 `baseline/` |
| `-enable-cpu` | `false` | 触发时是否顺带抓 CPU profile |
| `-enable-trace` | `false` | 触发时是否顺带抓 trace（高内存下慎用） |
| `-profile-seconds` | `5` | CPU / Trace 采样秒数 |
| `-http-timeout` | `15s` | 单个 pprof 请求超时时间 |
| `-max-dumps` | `50` | 最多保留的历史事件目录数（`0` 不清理，`baseline/` 永久保留） |

---

## 抓到现场后如何快速定位根源

每次触发会在 `-save-dir` 下生成一个独立事件目录，例如：

```text
pprof_dumps/
├── baseline/
│   ├── heap.pprof
│   ├── allocs.pprof
│   ├── goroutine.pprof
│   ├── goroutine_full.txt
│   ├── memstats.json
│   └── snapshot.json
└── dump_20261202T120530_spike_plus240MB_now860MB/
    ├── heap.pprof              # 暴涨触发瞬间的存活堆内存
    ├── heap_after_5s.pprof     # 5 秒后补采的存活堆内存
    ├── allocs.pprof            # 触发瞬间的累计分配热点
    ├── allocs_after_5s.pprof   # 5 秒后补采的累计分配热点
    ├── goroutine.pprof         # 协程 profile
    ├── goroutine_full.txt      # 完整文本协程堆栈（直接看暴涨时在跑什么函数）
    ├── memstats.json           # Go runtime 完整 memstats
    └── snapshot.json           # 触发原因、内存增长曲线及推荐分析命令
```

常用定位命令（`snapshot.json` 中也会自动生成对应路径的命令）：

1. **查看暴涨这 5 秒内净增加的堆内存（最直接）**：
   ```bash
   go tool pprof -top -base dump_xxx/heap.pprof dump_xxx/heap_after_5s.pprof
   ```
2. **查看暴涨期间疯狂分配对象的热点函数（短命大对象必看）**：
   ```bash
   go tool pprof -top -alloc_space -base dump_xxx/allocs.pprof dump_xxx/allocs_after_5s.pprof
   ```
3. **对比启动正常基线，看长期泄漏了什么**：
   ```bash
   go tool pprof -http=:8081 -base pprof_dumps/baseline/heap.pprof dump_xxx/heap.pprof
   ```
4. **排查是否为 Goroutine 泄漏或阻塞堆积**：
   ```bash
   go tool pprof -top dump_xxx/goroutine.pprof
   # 或直接查看文本调用栈
   less dump_xxx/goroutine_full.txt
   ```
