package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// CollectorConfig 定义 pprof 采集器配置。
type CollectorConfig struct {
	TargetAddr    string
	Container     string
	SaveDir       string
	HTTPTimeout   time.Duration
	FollowupDelay time.Duration
	EnableCPU     bool
	EnableTrace   bool
	ProfileSecs   int
	MaxDumps      int
}

// SnapshotMeta 保存每次采集的上下文信息，便于事后复盘和快速执行 pprof diff。
type SnapshotMeta struct {
	CreatedAt     time.Time      `json:"created_at"`
	TargetAddr    string         `json:"target_addr"`
	Container     string         `json:"container,omitempty"`
	Event         TriggerEvent   `json:"event"`
	RecentSamples []MemorySample `json:"recent_samples,omitempty"`
	AfterSample   *MemorySample  `json:"after_sample,omitempty"`
	Files         []string       `json:"files"`
	DiffHints     []string       `json:"diff_hints,omitempty"`
}

// ProfileCollector 负责按优先级采集内存/协程 pprof、执行二次补采以及磁盘轮转清理。
type ProfileCollector struct {
	cfg     CollectorConfig
	client  *http.Client
	expvar  *ExpvarMemoryMonitor
	monitor MemoryMonitor
	mu      sync.Mutex
}

func NewProfileCollector(cfg CollectorConfig, monitor MemoryMonitor, expvar *ExpvarMemoryMonitor) *ProfileCollector {
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 15 * time.Second
	}
	if cfg.ProfileSecs <= 0 {
		cfg.ProfileSecs = 5
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	return &ProfileCollector{
		cfg:     cfg,
		monitor: monitor,
		expvar:  expvar,
		client: &http.Client{
			Transport: transport,
		},
	}
}

type pprofTask struct {
	fileName string
	url      string
	optional bool
}

// CollectBaseline 在程序启动正常期采集一份基线快照（固定保存在 baseline 目录，不被轮转清理）。
func (c *ProfileCollector) CollectBaseline(ctx context.Context, sample MemorySample) error {
	if !c.mu.TryLock() {
		return fmt.Errorf("已有采集任务正在进行，跳过 baseline 采集")
	}
	defer c.mu.Unlock()

	dir := filepath.Join(c.cfg.SaveDir, "baseline")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("创建 baseline 目录失败: %w", err)
	}

	log.Printf("[采集] 正在采集正常水位基线 (baseline) -> %s", dir)
	files := c.fetchMemoryBundle(ctx, dir, "")

	meta := SnapshotMeta{
		CreatedAt:  time.Now(),
		TargetAddr: c.cfg.TargetAddr,
		Container:  c.cfg.Container,
		Event: TriggerEvent{
			Kind:   "baseline",
			Reason: "baseline",
			Detail: fmt.Sprintf("启动基线快照（当前内存 %.1fMB）", bytesToMB(sample.UsedBytes)),
			Sample: sample,
		},
		Files: files,
	}
	if err := writeJSONAtomic(filepath.Join(dir, "snapshot.json"), meta); err != nil {
		log.Printf("[警告] 写入 baseline snapshot.json 失败: %v", err)
	}
	log.Printf("[采集] 基线快照完成，共保存 %d 个文件: %s", len(files), dir)
	return nil
}

// CollectEvent 执行一次事件触发采集（包括核心内存包、可选二次 diff 补采及可选 CPU/Trace）。
func (c *ProfileCollector) CollectEvent(ctx context.Context, evt TriggerEvent, history []MemorySample, doFollowup bool) bool {
	if !c.mu.TryLock() {
		log.Printf("[采集] 上一次采集尚未结束，跳过本次触发 (%s)", evt.Reason)
		return false
	}
	defer c.mu.Unlock()

	ts := time.Now().Format("20060102T150405")
	dirName := fmt.Sprintf("dump_%s_%s", ts, SanitizeFilename(evt.Reason))
	dir := filepath.Join(c.cfg.SaveDir, dirName)
	if err := os.MkdirAll(dir, 0755); err != nil {
		log.Printf("[错误] 创建采集目录 %s 失败: %v", dir, err)
		return false
	}

	log.Printf("[触发采集] %s -> 保存目录: %s", evt.Detail, dir)

	// 第一阶段：第一时间极速拉取最核心、低开销的内存与协程堆栈
	files := c.fetchMemoryBundle(ctx, dir, "")

	// 第二阶段：暴涨事件可选延迟二次补采，方便用 go tool pprof -base 做增量 diff
	var afterSample *MemorySample
	if doFollowup && c.cfg.FollowupDelay > 0 {
		log.Printf("[采集] 等待 %v 后执行二次补采 (用于 pprof -base diff)...", c.cfg.FollowupDelay)
		select {
		case <-ctx.Done():
			log.Printf("[采集] 收到退出信号，跳过二次补采")
		case <-time.After(c.cfg.FollowupDelay):
			if c.monitor != nil {
				if s, err := c.monitor.Sample(ctx); err == nil {
					afterSample = &s
				}
			}
			var suffix string
			if c.cfg.FollowupDelay >= time.Second && c.cfg.FollowupDelay%time.Second == 0 {
				suffix = fmt.Sprintf("_after_%ds", int(c.cfg.FollowupDelay/time.Second))
			} else {
				suffix = fmt.Sprintf("_after_%dms", c.cfg.FollowupDelay.Milliseconds())
			}
			afterFiles := c.fetchFollowupBundle(ctx, dir, suffix)
			files = append(files, afterFiles...)
		}
	}

	// 第三阶段：重型 Profile（CPU / Trace）仅在显式开启时于核心内存落盘后采集
	if c.cfg.EnableCPU || c.cfg.EnableTrace {
		extraFiles := c.fetchHeavyProfiles(ctx, dir)
		files = append(files, extraFiles...)
	}

	hints := buildDiffHints(c.cfg.SaveDir, dir, files)
	meta := SnapshotMeta{
		CreatedAt:     time.Now(),
		TargetAddr:    c.cfg.TargetAddr,
		Container:     c.cfg.Container,
		Event:         evt,
		RecentSamples: history,
		AfterSample:   afterSample,
		Files:         files,
		DiffHints:     hints,
	}
	if err := writeJSONAtomic(filepath.Join(dir, "snapshot.json"), meta); err != nil {
		log.Printf("[警告] 写入 snapshot.json 失败: %v", err)
	}

	log.Printf("[采集完成] 目录 %s 共保存 %d 个文件", dir, len(files))
	for _, h := range hints {
		log.Printf("[分析提示] %s", h)
	}

	// 磁盘清理：保留最近 MaxDumps 份事件目录
	if c.cfg.MaxDumps > 0 {
		if err := cleanupOldDumps(c.cfg.SaveDir, c.cfg.MaxDumps); err != nil {
			log.Printf("[警告] 清理历史采集目录失败: %v", err)
		}
	}
	return true
}

func (c *ProfileCollector) fetchMemoryBundle(ctx context.Context, dir, suffix string) []string {
	tasks := []pprofTask{
		{
			fileName: fmt.Sprintf("heap%s.pprof", suffix),
			url:      fmt.Sprintf("http://%s/debug/pprof/heap", c.cfg.TargetAddr),
		},
		{
			fileName: fmt.Sprintf("allocs%s.pprof", suffix),
			url:      fmt.Sprintf("http://%s/debug/pprof/allocs", c.cfg.TargetAddr),
		},
		{
			fileName: fmt.Sprintf("goroutine%s.pprof", suffix),
			url:      fmt.Sprintf("http://%s/debug/pprof/goroutine", c.cfg.TargetAddr),
		},
		{
			fileName: fmt.Sprintf("goroutine_full%s.txt", suffix),
			url:      fmt.Sprintf("http://%s/debug/pprof/goroutine?debug=2", c.cfg.TargetAddr),
		},
		{
			fileName: fmt.Sprintf("memstats%s.json", suffix),
			url:      fmt.Sprintf("http://%s/debug/vars", c.cfg.TargetAddr),
			optional: true,
		},
	}
	return c.runTasks(ctx, dir, tasks, c.cfg.HTTPTimeout)
}

func (c *ProfileCollector) fetchFollowupBundle(ctx context.Context, dir, suffix string) []string {
	tasks := []pprofTask{
		{
			fileName: fmt.Sprintf("heap%s.pprof", suffix),
			url:      fmt.Sprintf("http://%s/debug/pprof/heap", c.cfg.TargetAddr),
		},
		{
			fileName: fmt.Sprintf("allocs%s.pprof", suffix),
			url:      fmt.Sprintf("http://%s/debug/pprof/allocs", c.cfg.TargetAddr),
		},
		{
			fileName: fmt.Sprintf("goroutine%s.pprof", suffix),
			url:      fmt.Sprintf("http://%s/debug/pprof/goroutine", c.cfg.TargetAddr),
		},
		{
			fileName: fmt.Sprintf("memstats%s.json", suffix),
			url:      fmt.Sprintf("http://%s/debug/vars", c.cfg.TargetAddr),
			optional: true,
		},
	}
	return c.runTasks(ctx, dir, tasks, c.cfg.HTTPTimeout)
}

func (c *ProfileCollector) fetchHeavyProfiles(ctx context.Context, dir string) []string {
	var tasks []pprofTask
	if c.cfg.EnableCPU {
		tasks = append(tasks, pprofTask{
			fileName: "cpu.pprof",
			url:      fmt.Sprintf("http://%s/debug/pprof/profile?seconds=%d", c.cfg.TargetAddr, c.cfg.ProfileSecs),
		})
	}
	if c.cfg.EnableTrace {
		tasks = append(tasks, pprofTask{
			fileName: "trace.out",
			url:      fmt.Sprintf("http://%s/debug/pprof/trace?seconds=%d", c.cfg.TargetAddr, c.cfg.ProfileSecs),
		})
	}
	timeout := c.cfg.HTTPTimeout + time.Duration(c.cfg.ProfileSecs)*time.Second
	return c.runTasks(ctx, dir, tasks, timeout)
}

func (c *ProfileCollector) runTasks(ctx context.Context, dir string, tasks []pprofTask, timeout time.Duration) []string {
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		savedList []string
	)
	for _, t := range tasks {
		wg.Add(1)
		go func(task pprofTask) {
			defer wg.Done()
			reqCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()

			dstPath := filepath.Join(dir, task.fileName)
			if err := c.downloadAtomic(reqCtx, task.url, dstPath); err != nil {
				if task.optional {
					log.Printf("[提示] 可选文件 %s 未获取 (%s): %v", task.fileName, task.url, err)
				} else {
					log.Printf("[错误] 获取 %s 失败 (%s): %v", task.fileName, task.url, err)
				}
				return
			}
			mu.Lock()
			savedList = append(savedList, task.fileName)
			mu.Unlock()
		}(t)
	}
	wg.Wait()
	sort.Strings(savedList)
	return savedList
}

func (c *ProfileCollector) downloadAtomic(ctx context.Context, url, dstPath string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}

	tmpPath := dstPath + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		return err
	}
	n, copyErr := io.Copy(f, resp.Body)
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(tmpPath)
		return copyErr
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		return closeErr
	}
	if n == 0 {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("响应内容为空")
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func writeJSONAtomic(dstPath string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := dstPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func buildDiffHints(saveDir, dumpDir string, files []string) []string {
	var hints []string
	hasFile := func(name string) bool {
		for _, f := range files {
			if f == name {
				return true
			}
		}
		return false
	}

	// 1. 暴涨瞬间 vs 几秒后补采 diff
	for _, f := range files {
		if strings.HasPrefix(f, "heap_after_") && strings.HasSuffix(f, ".pprof") && hasFile("heap.pprof") {
			hints = append(hints, fmt.Sprintf("暴涨期间净增堆内存 diff: go tool pprof -top -base %s %s",
				filepath.Join(dumpDir, "heap.pprof"), filepath.Join(dumpDir, f)))
		}
		if strings.HasPrefix(f, "allocs_after_") && strings.HasSuffix(f, ".pprof") && hasFile("allocs.pprof") {
			hints = append(hints, fmt.Sprintf("暴涨期间净增分配热点 diff: go tool pprof -top -base %s %s",
				filepath.Join(dumpDir, "allocs.pprof"), filepath.Join(dumpDir, f)))
		}
	}

	// 2. 启动基线 vs 本次暴涨 diff
	baseHeap := filepath.Join(saveDir, "baseline", "heap.pprof")
	if _, err := os.Stat(baseHeap); err == nil && hasFile("heap.pprof") {
		hints = append(hints, fmt.Sprintf("对比基线增长 diff: go tool pprof -top -base %s %s",
			baseHeap, filepath.Join(dumpDir, "heap.pprof")))
	}

	if hasFile("heap.pprof") {
		hints = append(hints, fmt.Sprintf("交互式查看内存火焰图: go tool pprof -http=:8081 %s",
			filepath.Join(dumpDir, "heap.pprof")))
	}
	return hints
}

// cleanupOldDumps 只清理 dump_ 前缀的历史事件目录，保留最近 maxDumps 个，不动 baseline 及其他用户目录。
func cleanupOldDumps(saveDir string, maxDumps int) error {
	if maxDumps <= 0 {
		return nil
	}
	entries, err := os.ReadDir(saveDir)
	if err != nil {
		return err
	}

	var dumpDirs []string
	for _, e := range entries {
		if e.IsDir() && strings.HasPrefix(e.Name(), "dump_") {
			dumpDirs = append(dumpDirs, e.Name())
		}
	}
	if len(dumpDirs) <= maxDumps {
		return nil
	}

	// 目录名包含 YYYYMMDDTHHMMSS，按字典序升序即按时间从老到新排序
	sort.Strings(dumpDirs)
	toDelete := dumpDirs[:len(dumpDirs)-maxDumps]
	for _, name := range toDelete {
		target := filepath.Join(saveDir, name)
		if err := os.RemoveAll(target); err != nil {
			log.Printf("[警告] 删除过期目录 %s 失败: %v", target, err)
		} else {
			log.Printf("[清理] 已删除过期采集目录: %s", target)
		}
	}
	return nil
}

// SanitizeFilename 用于整理文件名中的特殊字符。
func SanitizeFilename(name string) string {
	r := []rune(name)
	for i, c := range r {
		if c < 32 || c > 126 || c == '/' || c == '\\' || c == ':' || c == '*' || c == '?' || c == '"' || c == '<' || c == '>' || c == '|' || c == ' ' {
			r[i] = '_'
		}
	}
	return string(r)
}
