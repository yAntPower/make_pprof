package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

// MemorySample 表示单次采集到的内存指标快照。
type MemorySample struct {
	Timestamp  time.Time `json:"timestamp"`
	Source     string    `json:"source"`      // "docker" 或 "expvar"
	UsedBytes  uint64    `json:"used_bytes"`  // 用于判断暴涨的主内存指标（Docker: working set; expvar: max(Alloc, HeapInuse)）
	RawUsage   uint64    `json:"raw_usage"`   // Docker 原始 usage（含缓存）或 Go Sys
	CacheBytes uint64    `json:"cache_bytes"` // Docker 可回收文件缓存（inactive_file）
	LimitBytes uint64    `json:"limit_bytes"` // Docker 容器内存限制（可能为 0）
	Percent    float64   `json:"percent"`     // UsedBytes / LimitBytes * 100

	// 以下为可选的 Go runtime memstats 辅助字段
	GoAlloc      uint64 `json:"go_alloc,omitempty"`
	GoHeapInuse  uint64 `json:"go_heap_inuse,omitempty"`
	GoHeapSys    uint64 `json:"go_heap_sys,omitempty"`
	GoStackInuse uint64 `json:"go_stack_inuse,omitempty"`
	GoSys        uint64 `json:"go_sys,omitempty"`
	GoNumGC      uint32 `json:"go_num_gc,omitempty"`
}

// MemoryMonitor 抽象内存采集来源（Docker Socket 或 Go expvar）。
type MemoryMonitor interface {
	Name() string
	Sample(ctx context.Context) (MemorySample, error)
}

// DockerStatsResponse 对应 Docker Engine API /containers/{id}/stats 的关键内存字段。
type DockerStatsResponse struct {
	Read        time.Time `json:"read"`
	Name        string    `json:"name"`
	ID          string    `json:"id"`
	MemoryStats struct {
		Usage    uint64            `json:"usage"`
		MaxUsage uint64            `json:"max_usage"`
		Limit    uint64            `json:"limit"`
		Stats    map[string]uint64 `json:"stats"`
	} `json:"memory_stats"`
}

// DockerMemoryMonitor 通过 Docker Unix Socket 获取目标容器的真实内存占用。
type DockerMemoryMonitor struct {
	container       string
	client          *http.Client
	disableOneShot  atomic.Bool
}

// NewDockerMemoryMonitor 创建一个连接指定 Docker Socket 的容器内存监控器。
func NewDockerMemoryMonitor(socketPath, container string, timeout time.Duration) *DockerMemoryMonitor {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	dialer := &net.Dialer{Timeout: timeout}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socketPath)
		},
		MaxIdleConns:        4,
		IdleConnTimeout:     30 * time.Second,
		DisableCompression:  false,
	}
	return &DockerMemoryMonitor{
		container: strings.TrimPrefix(strings.TrimSpace(container), "/"),
		client: &http.Client{
			Transport: transport,
			Timeout:   timeout,
		},
	}
}

func (m *DockerMemoryMonitor) Name() string {
	return fmt.Sprintf("docker(%s)", m.container)
}

func (m *DockerMemoryMonitor) Sample(ctx context.Context) (MemorySample, error) {
	endpoint := fmt.Sprintf("http://docker/containers/%s/stats?stream=false&one-shot=true", url.PathEscape(m.container))
	if m.disableOneShot.Load() {
		endpoint = fmt.Sprintf("http://docker/containers/%s/stats?stream=false", url.PathEscape(m.container))
	}

	stats, statusCode, err := m.fetchStats(ctx, endpoint)
	// 兼容旧版 Docker Engine 不支持 one-shot=true 参数的场景
	if err != nil && statusCode == http.StatusBadRequest && !m.disableOneShot.Load() {
		m.disableOneShot.Store(true)
		fallbackEndpoint := fmt.Sprintf("http://docker/containers/%s/stats?stream=false", url.PathEscape(m.container))
		stats, _, err = m.fetchStats(ctx, fallbackEndpoint)
	}
	if err != nil {
		return MemorySample{}, err
	}

	return dockerStatsToSample(stats, time.Now())
}

func (m *DockerMemoryMonitor) fetchStats(ctx context.Context, endpoint string) (DockerStatsResponse, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return DockerStatsResponse{}, 0, fmt.Errorf("构造 Docker stats 请求失败: %w", err)
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return DockerStatsResponse{}, 0, fmt.Errorf("请求 Docker stats 失败: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return DockerStatsResponse{}, resp.StatusCode, fmt.Errorf("读取 Docker stats 响应失败: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return DockerStatsResponse{}, resp.StatusCode, fmt.Errorf("Docker stats 返回异常状态码 %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var stats DockerStatsResponse
	if err := json.Unmarshal(body, &stats); err != nil {
		return DockerStatsResponse{}, resp.StatusCode, fmt.Errorf("解析 Docker stats JSON 失败: %w", err)
	}
	return stats, resp.StatusCode, nil
}

// dockerStatsToSample 按 docker stats CLI 一致的规则计算容器真实内存（兼容 cgroup v1 / v2）。
func dockerStatsToSample(stats DockerStatsResponse, now time.Time) (MemorySample, error) {
	usage := stats.MemoryStats.Usage
	if usage == 0 {
		return MemorySample{}, errors.New("容器未运行或 memory_stats.usage 为 0")
	}

	var cache uint64
	if m := stats.MemoryStats.Stats; m != nil {
		// cgroup v1 优先使用 total_inactive_file；cgroup v2 使用 inactive_file
		if v, ok := m["total_inactive_file"]; ok && v < usage {
			cache = v
		} else if v, ok := m["inactive_file"]; ok && v < usage {
			cache = v
		} else if v, ok := m["cache"]; ok && v < usage {
			cache = v
		}
	}

	used := usage - cache
	limit := stats.MemoryStats.Limit
	var pct float64
	if limit > 0 {
		pct = float64(used) / float64(limit) * 100.0
	}

	return MemorySample{
		Timestamp:  now,
		Source:     "docker",
		UsedBytes:  used,
		RawUsage:   usage,
		CacheBytes: cache,
		LimitBytes: limit,
		Percent:    pct,
	}, nil
}

// ExpvarMemStats 对应 Go 标准库 expvar (/debug/vars) 中的 memstats 字段。
type ExpvarMemStats struct {
	Alloc        uint64 `json:"Alloc"`
	TotalAlloc   uint64 `json:"TotalAlloc"`
	Sys          uint64 `json:"Sys"`
	HeapAlloc    uint64 `json:"HeapAlloc"`
	HeapSys      uint64 `json:"HeapSys"`
	HeapIdle     uint64 `json:"HeapIdle"`
	HeapInuse    uint64 `json:"HeapInuse"`
	HeapReleased uint64 `json:"HeapReleased"`
	StackInuse   uint64 `json:"StackInuse"`
	StackSys     uint64 `json:"StackSys"`
	NumGC        uint32 `json:"NumGC"`
}

type ExpvarResponse struct {
	Memstats ExpvarMemStats `json:"memstats"`
}

// ExpvarMemoryMonitor 通过 HTTP /debug/vars 采集 Go 程序内存指标（无 Docker Socket 时的备选模式，也用于在触发时记录 Go memstats）。
type ExpvarMemoryMonitor struct {
	targetAddr string
	client     *http.Client
}

func NewExpvarMemoryMonitor(targetAddr string, timeout time.Duration) *ExpvarMemoryMonitor {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &ExpvarMemoryMonitor{
		targetAddr: strings.TrimSpace(targetAddr),
		client: &http.Client{
			Timeout: timeout,
		},
	}
}

func (m *ExpvarMemoryMonitor) Name() string {
	return fmt.Sprintf("expvar(%s)", m.targetAddr)
}

func (m *ExpvarMemoryMonitor) FetchRaw(ctx context.Context) ([]byte, ExpvarMemStats, error) {
	endpoint := fmt.Sprintf("http://%s/debug/vars", m.targetAddr)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, ExpvarMemStats{}, fmt.Errorf("构造 /debug/vars 请求失败: %w", err)
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return nil, ExpvarMemStats{}, fmt.Errorf("请求 %s 失败: %w", endpoint, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
	if err != nil {
		return nil, ExpvarMemStats{}, fmt.Errorf("读取 /debug/vars 响应失败: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, ExpvarMemStats{}, fmt.Errorf("/debug/vars 返回状态码 %d", resp.StatusCode)
	}

	var data ExpvarResponse
	if err := json.Unmarshal(body, &data); err != nil {
		return body, ExpvarMemStats{}, fmt.Errorf("解析 /debug/vars JSON 失败: %w", err)
	}
	return body, data.Memstats, nil
}

func (m *ExpvarMemoryMonitor) Sample(ctx context.Context) (MemorySample, error) {
	_, ms, err := m.FetchRaw(ctx)
	if err != nil {
		return MemorySample{}, err
	}

	// Go 堆 + 栈占用更能反映真实内存压力，取 HeapInuse+StackInuse 与 Alloc 的较大值
	used := ms.HeapInuse + ms.StackInuse
	if ms.Alloc > used {
		used = ms.Alloc
	}
	return MemorySample{
		Timestamp:    time.Now(),
		Source:       "expvar",
		UsedBytes:    used,
		RawUsage:     ms.Sys,
		GoAlloc:      ms.Alloc,
		GoHeapInuse:  ms.HeapInuse,
		GoHeapSys:    ms.HeapSys,
		GoStackInuse: ms.StackInuse,
		GoSys:        ms.Sys,
		GoNumGC:      ms.NumGC,
	}, nil
}
