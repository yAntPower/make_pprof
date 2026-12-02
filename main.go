package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)

	var (
		container        string
		dockerSock       string
		targetAddr       string
		saveDir          string
		checkInterval    time.Duration
		statusInterval   time.Duration
		spikeWindow      time.Duration
		spikeDeltaMB     float64
		spikePercent     float64
		spikeMinPctMB    float64
		trendCount       int
		trendDeltaMB     float64
		levelPercentsStr string
		levelMBsStr      string
		cooldown         time.Duration
		followupDelay    time.Duration
		periodicInterval time.Duration
		enableCPU        bool
		enableTrace      bool
		profileSecs      int
		httpTimeout      time.Duration
		maxDumps         int
		captureBaseline  bool
	)

	flag.StringVar(&container, "container", "", "要监控的 Docker 容器名或容器 ID（填写后通过 Docker Socket 监控容器真实内存；留空则通过 /debug/vars 监控）")
	flag.StringVar(&dockerSock, "docker-sock", "/var/run/docker.sock", "Docker Engine Unix Socket 路径")
	flag.StringVar(&targetAddr, "target", "127.0.0.1:6060", "目标 Go 程序的 pprof HTTP 地址 (host:port)")
	flag.StringVar(&saveDir, "save-dir", "./pprof_dumps", "pprof 文件保存目录")

	flag.DurationVar(&checkInterval, "interval", 2*time.Second, "内存检测轮询间隔（建议 1s~2s 以捕获突发暴涨）")
	flag.DurationVar(&statusInterval, "status-interval", 30*time.Second, "定期输出当前内存状态日志的间隔（0 表示关闭）")

	flag.DurationVar(&spikeWindow, "spike-window", 30*time.Second, "骤增检测滑动窗口时长")
	flag.Float64Var(&spikeDeltaMB, "spike-delta-mb", 200, "窗口内内存绝对增长触发阈值（MB，0 表示禁用）")
	flag.Float64Var(&spikePercent, "spike-percent", 30, "窗口内内存相对涨幅触发阈值（%，0 表示禁用）")
	flag.Float64Var(&spikeMinPctMB, "spike-min-pct-mb", 50, "触发相对涨幅时的最小绝对增量（MB），避免低基数抖动误报")

	flag.IntVar(&trendCount, "trend-count", 6, "连续单调上涨采样次数阈值（用于提前捕获暴涨趋势，0 表示禁用）")
	flag.Float64Var(&trendDeltaMB, "trend-delta-mb", 100, "连续上涨期间累计最小增量（MB）")

	flag.StringVar(&levelPercentsStr, "level-percents", "60,75,85", "Docker 容器内存占比阶梯阈值（逗号分隔，空串禁用；突破高档位可无视冷却）")
	flag.StringVar(&levelMBsStr, "level-mb", "", "绝对内存阶梯阈值 MB（逗号分隔，例如 1024,2048,4096；无 memory limit 时推荐配置）")
	flag.DurationVar(&cooldown, "cooldown", 60*time.Second, "常规暴涨/趋势触发后的冷却时间")

	flag.DurationVar(&followupDelay, "followup-delay", 5*time.Second, "暴涨触发后二次补采间隔（用于 pprof -base diff，0 表示关闭）")
	flag.DurationVar(&periodicInterval, "periodic-interval", 0, "定期兜底采集间隔（例如 30m；默认 0 表示关闭定时采集）")

	flag.BoolVar(&enableCPU, "enable-cpu", false, "触发时是否顺带采集 CPU profile")
	flag.BoolVar(&enableTrace, "enable-trace", false, "触发时是否顺带采集 execution trace（高内存压力下慎用，可能加剧 OOM）")
	flag.IntVar(&profileSecs, "profile-seconds", 5, "CPU/Trace 采样秒数")
	flag.DurationVar(&httpTimeout, "http-timeout", 15*time.Second, "拉取单个 pprof 接口的 HTTP 超时时间")
	flag.IntVar(&maxDumps, "max-dumps", 50, "最多保留的历史事件目录数量（0 表示不清理；baseline 永久保留）")
	flag.BoolVar(&captureBaseline, "baseline", true, "启动首次连通后自动采集一份正常基线快照（baseline/）用于事后 diff")

	flag.Parse()

	if checkInterval <= 0 {
		log.Fatalf("参数错误: -interval 必须大于 0")
	}
	if err := os.MkdirAll(saveDir, 0755); err != nil {
		log.Fatalf("无法创建保存目录 %s: %v", saveDir, err)
	}

	levelPcts, err := parseFloatList(levelPercentsStr)
	if err != nil {
		log.Fatalf("解析 -level-percents 失败: %v", err)
	}
	levelMBs, err := parseFloatList(levelMBsStr)
	if err != nil {
		log.Fatalf("解析 -level-mb 失败: %v", err)
	}

	expvarMon := NewExpvarMemoryMonitor(targetAddr, 5*time.Second)
	var monitor MemoryMonitor
	if strings.TrimSpace(container) != "" {
		monitor = NewDockerMemoryMonitor(dockerSock, container, 5*time.Second)
	} else {
		monitor = expvarMon
		log.Printf("[提示] 未指定 -container，当前使用 Go /debug/vars 监控内存；若要监控 Docker 容器真实内存，请传入 -container <容器名或ID>")
	}

	detector := NewAnomalyDetector(DetectorConfig{
		SpikeWindow:        spikeWindow,
		SpikeDeltaMB:       spikeDeltaMB,
		SpikePercent:       spikePercent,
		SpikeMinPctDeltaMB: spikeMinPctMB,
		TrendCount:         trendCount,
		TrendDeltaMB:       trendDeltaMB,
		LevelPercents:      levelPcts,
		LevelMBs:           levelMBs,
		Cooldown:           cooldown,
	})

	collector := NewProfileCollector(CollectorConfig{
		TargetAddr:    targetAddr,
		Container:     container,
		SaveDir:       saveDir,
		HTTPTimeout:   httpTimeout,
		FollowupDelay: followupDelay,
		EnableCPU:     enableCPU,
		EnableTrace:   enableTrace,
		ProfileSecs:   profileSecs,
		MaxDumps:      maxDumps,
	}, monitor, expvarMon)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("内存暴涨 pprof 监控程序已启动")
	log.Printf("监控源: %s | pprof 目标: %s | 保存目录: %s", monitor.Name(), targetAddr, saveDir)
	log.Printf("检测策略: 轮询=%v, 骤增窗口=%v(+%.0fMB 或 +%.0f%%且>=%.0fMB), 趋势=连续%d次(+%.0fMB), 水位%%=%v, 水位MB=%v, 冷却=%v",
		checkInterval, spikeWindow, spikeDeltaMB, spikePercent, spikeMinPctMB, trendCount, trendDeltaMB, levelPcts, levelMBs, cooldown)
	log.Printf("采集策略: 二次补采=%v, CPU=%v, Trace=%v, 最大保留=%d份, 定时采集=%v",
		followupDelay, enableCPU, enableTrace, maxDumps, periodicInterval)

	// 可选的定时兜底采集
	if periodicInterval > 0 {
		go runPeriodicCollector(ctx, periodicInterval, monitor, detector, collector)
	}

	// 主监控循环
	runMemoryMonitorLoop(ctx, checkInterval, statusInterval, captureBaseline, monitor, detector, collector)
	log.Printf("监控程序已安全退出")
}

func runPeriodicCollector(ctx context.Context, interval time.Duration, monitor MemoryMonitor, detector *AnomalyDetector, collector *ProfileCollector) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sample, err := monitor.Sample(ctx)
			if err != nil {
				log.Printf("[定时采集] 获取当前内存失败（仍尝试抓 pprof）: %v", err)
				sample = MemorySample{Timestamp: time.Now(), Source: monitor.Name()}
			}
			evt := TriggerEvent{
				Kind:   "periodic",
				Reason: "periodic",
				Detail: fmt.Sprintf("定时兜底采集（当前内存 %.1fMB）", bytesToMB(sample.UsedBytes)),
				Sample: sample,
			}
			collector.CollectEvent(ctx, evt, detector.RecentSamples(), false)
		}
	}
}

func runMemoryMonitorLoop(
	ctx context.Context,
	interval time.Duration,
	statusInterval time.Duration,
	captureBaseline bool,
	monitor MemoryMonitor,
	detector *AnomalyDetector,
	collector *ProfileCollector,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var (
		baselineDone bool
		lastStatusAt time.Time
		lastErrMsg   string
		lastErrAt    time.Time
	)

	checkOnce := func() {
		sample, err := monitor.Sample(ctx)
		if err != nil {
			// 避免容器重启期间每秒刷屏相同错误，同类错误每 15 秒打印一次
			msg := err.Error()
			if msg != lastErrMsg || time.Since(lastErrAt) >= 15*time.Second {
				log.Printf("[警告] 采样失败 (%s): %v", monitor.Name(), err)
				lastErrMsg = msg
				lastErrAt = time.Now()
			}
			return
		}
		lastErrMsg = ""

		// 启动后首次成功连通时采集基线快照
		if captureBaseline && !baselineDone {
			baselineDone = true
			go func(s MemorySample) {
				if err := collector.CollectBaseline(ctx, s); err != nil {
					log.Printf("[警告] 基线快照采集失败: %v", err)
				}
			}(sample)
		}

		// 定期打印存活心跳和当前内存水位
		if statusInterval > 0 && (lastStatusAt.IsZero() || time.Since(lastStatusAt) >= statusInterval) {
			lastStatusAt = time.Now()
			if sample.LimitBytes > 0 {
				log.Printf("[状态] %s 当前内存: %.1fMB / %.1fMB (%.1f%%) [raw=%.1fMB, cache=%.1fMB]",
					monitor.Name(), bytesToMB(sample.UsedBytes), bytesToMB(sample.LimitBytes), sample.Percent,
					bytesToMB(sample.RawUsage), bytesToMB(sample.CacheBytes))
			} else {
				log.Printf("[状态] %s 当前内存: %.1fMB [raw/sys=%.1fMB]",
					monitor.Name(), bytesToMB(sample.UsedBytes), bytesToMB(sample.RawUsage))
			}
		}

		if evt, triggered := detector.Evaluate(sample); triggered {
			history := detector.RecentSamples()
			// 异步触发采集，避免采集期间阻塞内存采样循环（内部有 TryLock 防止并发堆叠）
			go collector.CollectEvent(ctx, evt, history, true)
		}
	}

	// 启动立即采样一次，不必等第一个 tick
	checkOnce()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			checkOnce()
		}
	}
}

func parseFloatList(raw string) ([]float64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	res := make([]float64, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		v, err := strconv.ParseFloat(p, 64)
		if err != nil {
			return nil, fmt.Errorf("无效数字 %q: %w", p, err)
		}
		if v <= 0 {
			return nil, fmt.Errorf("阈值必须大于 0: %v", v)
		}
		res = append(res, v)
	}
	return res, nil
}
