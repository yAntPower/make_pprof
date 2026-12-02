package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDockerStatsToSample(t *testing.T) {
	now := time.Now()

	// cgroup v2: usage - inactive_file
	var v2 DockerStatsResponse
	v2.MemoryStats.Usage = 1000 * mbBytes
	v2.MemoryStats.Limit = 2000 * mbBytes
	v2.MemoryStats.Stats = map[string]uint64{
		"inactive_file": 200 * mbBytes,
	}
	s, err := dockerStatsToSample(v2, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if s.UsedBytes != 800*mbBytes {
		t.Fatalf("want UsedBytes=%d, got %d", 800*mbBytes, s.UsedBytes)
	}
	if s.Percent < 39.9 || s.Percent > 40.1 {
		t.Fatalf("want Percent~40.0, got %.2f", s.Percent)
	}

	// cgroup v1: total_inactive_file
	var v1 DockerStatsResponse
	v1.MemoryStats.Usage = 1500 * mbBytes
	v1.MemoryStats.Limit = 2000 * mbBytes
	v1.MemoryStats.Stats = map[string]uint64{
		"total_inactive_file": 500 * mbBytes,
		"cache":               600 * mbBytes,
	}
	s1, err := dockerStatsToSample(v1, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if s1.UsedBytes != 1000*mbBytes {
		t.Fatalf("want UsedBytes=%d, got %d", 1000*mbBytes, s1.UsedBytes)
	}

	// stopped container: usage == 0
	var empty DockerStatsResponse
	if _, err := dockerStatsToSample(empty, now); err == nil {
		t.Fatal("expected error when usage == 0")
	}
}

func TestDockerMonitorUnixSocketAndFallback(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "docker.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix socket failed: %v", err)
	}
	defer ln.Close()

	var calls atomic.Int32
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if r.URL.Query().Get("one-shot") == "true" {
				http.Error(w, "one-shot unsupported", http.StatusBadRequest)
				return
			}
			resp := DockerStatsResponse{}
			resp.MemoryStats.Usage = 600 * mbBytes
			resp.MemoryStats.Limit = 1000 * mbBytes
			resp.MemoryStats.Stats = map[string]uint64{"inactive_file": 100 * mbBytes}
			_ = json.NewEncoder(w).Encode(resp)
		}),
	}
	go srv.Serve(ln)
	defer srv.Close()

	mon := NewDockerMemoryMonitor(sockPath, "/my-app", 2*time.Second)
	s, err := mon.Sample(context.Background())
	if err != nil {
		t.Fatalf("Sample failed: %v", err)
	}
	if s.UsedBytes != 500*mbBytes {
		t.Fatalf("want 500MB, got %d", s.UsedBytes)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 calls (one-shot fallback), got %d", calls.Load())
	}

	// 第二次应记住降级，不再发 one-shot
	if _, err := mon.Sample(context.Background()); err != nil {
		t.Fatalf("second Sample failed: %v", err)
	}
	if calls.Load() != 3 {
		t.Fatalf("expected 3 total calls after fallback remembered, got %d", calls.Load())
	}
}

func TestDetectorSpikeTrendAndLevels(t *testing.T) {
	t0 := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	mk := func(sec int, usedMB uint64, limitMB uint64) MemorySample {
		var pct float64
		if limitMB > 0 {
			pct = float64(usedMB) / float64(limitMB) * 100
		}
		return MemorySample{
			Timestamp:  t0.Add(time.Duration(sec) * time.Second),
			Source:     "docker",
			UsedBytes:  usedMB * mbBytes,
			LimitBytes: limitMB * mbBytes,
			Percent:    pct,
		}
	}

	t.Run("spike triggers on sudden jump and respects cooldown", func(t *testing.T) {
		d := NewAnomalyDetector(DetectorConfig{
			SpikeWindow:        30 * time.Second,
			SpikeDeltaMB:       200,
			SpikePercent:       30,
			SpikeMinPctDeltaMB: 50,
			TrendCount:         0,
			Cooldown:           60 * time.Second,
		})

		// 低基数 20MB -> 35MB (+75%, 但仅 +15MB < 50MB)，不应误报
		if _, ok := d.Evaluate(mk(0, 20, 2000)); ok {
			t.Fatal("should not trigger on first sample")
		}
		if _, ok := d.Evaluate(mk(2, 35, 2000)); ok {
			t.Fatal("should not trigger on low-base small delta")
		}

		// 35MB -> 260MB (+225MB)，应触发 spike
		evt, ok := d.Evaluate(mk(4, 260, 2000))
		if !ok || evt.Kind != "spike" {
			t.Fatalf("expected spike trigger, got ok=%v kind=%s", ok, evt.Kind)
		}

		// 冷却期内再次暴涨（未触发水位），不应重复触发
		if _, ok := d.Evaluate(mk(10, 500, 2000)); ok {
			t.Fatal("should respect cooldown for normal spike")
		}

		// 超过冷却期后再暴涨，应可再次触发
		evt2, ok := d.Evaluate(mk(70, 520, 2000))
		if ok {
			t.Fatalf("only +20MB should not trigger, got %+v", evt2)
		}
		evt3, ok := d.Evaluate(mk(74, 800, 2000))
		if !ok || evt3.Kind != "spike" {
			t.Fatalf("expected second spike after cooldown, got ok=%v kind=%s", ok, evt3.Kind)
		}
	})

	t.Run("trend triggers on monotonic rise before hitting OOM", func(t *testing.T) {
		d := NewAnomalyDetector(DetectorConfig{
			SpikeWindow:  30 * time.Second,
			SpikeDeltaMB: 500,
			SpikePercent: 0,
			TrendCount:   5,
			TrendDeltaMB: 80,
			Cooldown:     60 * time.Second,
		})

		// 连续 5 次单调上升，每次 +25MB，累计 +100MB >= 80MB
		vals := []uint64{200, 225, 250, 275, 300}
		for i, v := range vals {
			evt, ok := d.Evaluate(mk(i*2, v, 4000))
			if i < 4 && ok {
				t.Fatalf("step %d should not trigger yet, got %+v", i, evt)
			}
			if i == 4 {
				if !ok || evt.Kind != "trend" {
					t.Fatalf("expected trend trigger at step 4, got ok=%v kind=%s", ok, evt.Kind)
				}
			}
		}
	})

	t.Run("level escalation bypasses cooldown and resets after hysteresis", func(t *testing.T) {
		d := NewAnomalyDetector(DetectorConfig{
			SpikeWindow:   30 * time.Second,
			LevelPercents: []float64{60, 75, 85},
			HysteresisPct: 5,
			Cooldown:      60 * time.Second,
		})

		// 突破 60%
		evt1, ok := d.Evaluate(mk(0, 620, 1000))
		if !ok || evt1.Kind != "level_pct" {
			t.Fatalf("expected 60%% level trigger, got ok=%v %+v", ok, evt1)
		}

		// 2 秒后仍在 60%~75% 之间，不重复触发
		if _, ok := d.Evaluate(mk(2, 650, 1000)); ok {
			t.Fatal("should not retrigger 60% level")
		}

		// 4 秒后冲到 76%（虽在 60s 冷却内，但高阶梯水位必须立刻突破冷却触发！）
		evt2, ok := d.Evaluate(mk(4, 760, 1000))
		if !ok || evt2.Kind != "level_pct" || !evt2.Urgent {
			t.Fatalf("expected urgent 75%% level trigger bypassing cooldown, got ok=%v %+v", ok, evt2)
		}

		// 回落到 72%（未低于 75%-5%=70%），再涨到 76% 不应重复触发
		d.Evaluate(mk(6, 720, 1000))
		if _, ok := d.Evaluate(mk(8, 760, 1000)); ok {
			t.Fatal("should not retrigger before falling below hysteresis")
		}

		// 回落到 68%（低于 70%），再涨回 76% 应重新触发
		d.Evaluate(mk(10, 680, 1000))
		evt3, ok := d.Evaluate(mk(12, 760, 1000))
		if !ok || evt3.Kind != "level_pct" {
			t.Fatalf("expected 75%% level retrigger after hysteresis recovery, got ok=%v %+v", ok, evt3)
		}
	})
}

func TestProfileCollectorAndCleanup(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/debug/pprof/heap":
			_, _ = w.Write([]byte("fake-heap-pprof-data"))
		case "/debug/pprof/allocs":
			_, _ = w.Write([]byte("fake-allocs-pprof-data"))
		case "/debug/pprof/goroutine":
			_, _ = w.Write([]byte("fake-goroutine-data"))
		case "/debug/vars":
			_, _ = w.Write([]byte(`{"memstats":{"Alloc":104857600,"HeapInuse":125829120,"Sys":209715200}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	targetAddr := strings.TrimPrefix(ts.URL, "http://")
	saveDir := t.TempDir()

	expvarMon := NewExpvarMemoryMonitor(targetAddr, 2*time.Second)
	collector := NewProfileCollector(CollectorConfig{
		TargetAddr:    targetAddr,
		Container:     "demo-app",
		SaveDir:       saveDir,
		HTTPTimeout:   5 * time.Second,
		FollowupDelay: 100 * time.Millisecond,
		MaxDumps:      2,
	}, expvarMon, expvarMon)

	ctx := context.Background()
	sample := MemorySample{
		Timestamp: time.Now(),
		Source:    "docker",
		UsedBytes: 512 * mbBytes,
	}

	if err := collector.CollectBaseline(ctx, sample); err != nil {
		t.Fatalf("CollectBaseline failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(saveDir, "baseline", "heap.pprof")); err != nil {
		t.Fatalf("baseline heap.pprof missing: %v", err)
	}

	// 预先创建 3 个旧 dump 目录测试清理
	for i := 1; i <= 3; i++ {
		oldDir := filepath.Join(saveDir, fmt.Sprintf("dump_20260101T00000%d_old", i))
		if err := os.MkdirAll(oldDir, 0755); err != nil {
			t.Fatal(err)
		}
	}

	evt := TriggerEvent{
		Kind:   "spike",
		Reason: "spike_plus200MB",
		Detail: "test spike",
		Sample: sample,
	}
	ok := collector.CollectEvent(ctx, evt, []MemorySample{sample}, true)
	if !ok {
		t.Fatal("CollectEvent returned false")
	}

	// 验证保留目录数 == MaxDumps (2)，且 baseline 依然存在
	entries, err := os.ReadDir(saveDir)
	if err != nil {
		t.Fatal(err)
	}
	var dumpDirs []string
	hasBaseline := false
	for _, e := range entries {
		if e.Name() == "baseline" {
			hasBaseline = true
		}
		if strings.HasPrefix(e.Name(), "dump_") {
			dumpDirs = append(dumpDirs, e.Name())
		}
	}
	if !hasBaseline {
		t.Fatal("baseline directory should never be deleted by cleanup")
	}
	if len(dumpDirs) != 2 {
		t.Fatalf("expected 2 dump dirs retained, got %d: %v", len(dumpDirs), dumpDirs)
	}

	// 检查最新 dump 目录里的核心文件与二次补采文件
	newest := filepath.Join(saveDir, dumpDirs[len(dumpDirs)-1])
	for _, f := range []string{"heap.pprof", "allocs.pprof", "goroutine.pprof", "goroutine_full.txt", "memstats.json", "snapshot.json", "heap_after_100ms.pprof"} {
		if _, err := os.Stat(filepath.Join(newest, f)); err != nil {
			t.Errorf("expected file %s missing in %s: %v", f, newest, err)
		}
	}
}
