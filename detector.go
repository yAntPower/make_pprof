package main

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

const mbBytes = 1024 * 1024

// DetectorConfig 定义内存暴涨与趋势检测规则。
type DetectorConfig struct {
	SpikeWindow        time.Duration // 骤增检测滑动窗口（如 30s）
	SpikeDeltaMB       float64       // 窗口内绝对增量阈值（MB），<=0 表示禁用
	SpikePercent       float64       // 窗口内相对涨幅阈值（%），<=0 表示禁用
	SpikeMinPctDeltaMB float64       // 触发相对涨幅时的最小绝对增量（MB），避免低基数抖动误报

	TrendCount   int     // 连续单调上涨的采样次数阈值（如 6），<=1 表示禁用
	TrendDeltaMB float64 // 连续上涨期间的累计最小增量（MB）

	LevelPercents  []float64 // 容器内存占比阶梯阈值（如 [60, 75, 85]），需 LimitBytes > 0
	LevelMBs       []float64 // 绝对内存阶梯阈值（MB），如 [1024, 2048, 4096]
	HysteresisPct  float64   // 阶梯水位回落重置滞回幅度（百分比点，默认 5.0）
	HysteresisMB   float64   // 绝对水位回落重置滞回幅度（MB，默认 64.0）

	Cooldown time.Duration // 常规触发（spike / trend）后的冷却时间
}

// TriggerEvent 描述一次被检测到的内存异常触发事件。
type TriggerEvent struct {
	Kind       string       `json:"kind"`        // "level_pct" | "level_mb" | "spike" | "trend"
	Reason     string       `json:"reason"`      // 简短标签（用于目录名）
	Detail     string       `json:"detail"`      // 人类可读的详细触发说明
	Urgent     bool         `json:"urgent"`      // 更高水位阶梯突破常规冷却
	Sample     MemorySample `json:"sample"`      // 触发瞬间样本
	WindowMin  uint64       `json:"window_min"`  // 窗口内最低内存（字节）
	DeltaBytes int64        `json:"delta_bytes"` // 相对基线增长字节数
}

// AnomalyDetector 维护滑动窗口并判断内存是否正在暴涨、存在暴涨趋势或突破水位。
type AnomalyDetector struct {
	mu                 sync.Mutex
	cfg                DetectorConfig
	samples            []MemorySample
	lastTriggerAt      time.Time
	triggeredPctLevels map[int]bool
	triggeredMBLevels  map[int]bool
}

func NewAnomalyDetector(cfg DetectorConfig) *AnomalyDetector {
	if cfg.SpikeWindow <= 0 {
		cfg.SpikeWindow = 30 * time.Second
	}
	if cfg.SpikeMinPctDeltaMB <= 0 {
		cfg.SpikeMinPctDeltaMB = 50
	}
	if cfg.HysteresisPct <= 0 {
		cfg.HysteresisPct = 5.0
	}
	if cfg.HysteresisMB <= 0 {
		cfg.HysteresisMB = 64.0
	}
	if cfg.Cooldown < 0 {
		cfg.Cooldown = 0
	}

	pctLevels := append([]float64(nil), cfg.LevelPercents...)
	sort.Float64s(pctLevels)
	cfg.LevelPercents = pctLevels

	mbLevels := append([]float64(nil), cfg.LevelMBs...)
	sort.Float64s(mbLevels)
	cfg.LevelMBs = mbLevels

	return &AnomalyDetector{
		cfg:                cfg,
		triggeredPctLevels: make(map[int]bool),
		triggeredMBLevels:  make(map[int]bool),
	}
}

// Evaluate 输入最新采样，返回是否触发采集以及触发详情。
func (d *AnomalyDetector) Evaluate(sample MemorySample) (TriggerEvent, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.appendSample(sample)

	// 1. 先检查并重置已回落的阶梯水位（滞回机制防止在阈值边界反复震荡）
	d.resetRecoveredLevels(sample)

	// 2. 优先检查最高优先级：容器内存占比阶梯（可突破普通冷却，确保 OOM 前一定抓到）
	if evt, ok := d.checkPercentLevels(sample); ok {
		d.lastTriggerAt = sample.Timestamp
		return evt, true
	}

	// 3. 检查绝对内存阶梯（可突破普通冷却）
	if evt, ok := d.checkMBLevels(sample); ok {
		d.lastTriggerAt = sample.Timestamp
		return evt, true
	}

	// 4. 常规暴涨与趋势检测受冷却时间约束
	if !d.lastTriggerAt.IsZero() && sample.Timestamp.Sub(d.lastTriggerAt) < d.cfg.Cooldown {
		return TriggerEvent{}, false
	}

	// 5. 检查滑动窗口骤增（正在暴涨）
	if evt, ok := d.checkSpike(sample); ok {
		d.lastTriggerAt = sample.Timestamp
		return evt, true
	}

	// 6. 检查连续单调上涨（暴涨趋势）
	if evt, ok := d.checkTrend(sample); ok {
		d.lastTriggerAt = sample.Timestamp
		return evt, true
	}

	return TriggerEvent{}, false
}

func (d *AnomalyDetector) appendSample(sample MemorySample) {
	d.samples = append(d.samples, sample)

	// 保留窗口内样本，并至少保留 TrendCount 个样本供趋势判断
	cutoff := sample.Timestamp.Add(-d.cfg.SpikeWindow)
	minKeep := d.cfg.TrendCount
	if minKeep < 2 {
		minKeep = 2
	}

	trimIdx := 0
	for len(d.samples)-trimIdx > minKeep && d.samples[trimIdx].Timestamp.Before(cutoff) {
		trimIdx++
	}
	if trimIdx > 0 {
		d.samples = append([]MemorySample(nil), d.samples[trimIdx:]...)
	}
}

func (d *AnomalyDetector) resetRecoveredLevels(sample MemorySample) {
	if sample.LimitBytes > 0 {
		for i, lvl := range d.cfg.LevelPercents {
			if d.triggeredPctLevels[i] && sample.Percent < lvl-d.cfg.HysteresisPct {
				delete(d.triggeredPctLevels, i)
			}
		}
	}

	usedMB := bytesToMB(sample.UsedBytes)
	for i, lvl := range d.cfg.LevelMBs {
		if d.triggeredMBLevels[i] && usedMB < lvl-d.cfg.HysteresisMB {
			delete(d.triggeredMBLevels, i)
		}
	}
}

func (d *AnomalyDetector) checkPercentLevels(sample MemorySample) (TriggerEvent, bool) {
	if sample.LimitBytes == 0 || len(d.cfg.LevelPercents) == 0 {
		return TriggerEvent{}, false
	}

	// 从高到低检查：如果内存一步跨过 60% 和 75%，直接按 75% 触发并标记所有低档位已触发
	highestHit := -1
	for i := len(d.cfg.LevelPercents) - 1; i >= 0; i-- {
		if sample.Percent >= d.cfg.LevelPercents[i] {
			if !d.triggeredPctLevels[i] {
				highestHit = i
			}
			break
		}
	}
	if highestHit == -1 {
		return TriggerEvent{}, false
	}

	for i := 0; i <= highestHit; i++ {
		d.triggeredPctLevels[i] = true
	}
	lvl := d.cfg.LevelPercents[highestHit]
	return TriggerEvent{
		Kind:   "level_pct",
		Reason: fmt.Sprintf("level_%.0fpct_%.0fMB", lvl, bytesToMB(sample.UsedBytes)),
		Detail: fmt.Sprintf("容器内存占比达到 %.1f%% (%.1fMB / %.1fMB)，突破 %.0f%% 水位阈值",
			sample.Percent, bytesToMB(sample.UsedBytes), bytesToMB(sample.LimitBytes), lvl),
		Urgent: true,
		Sample: sample,
	}, true
}

func (d *AnomalyDetector) checkMBLevels(sample MemorySample) (TriggerEvent, bool) {
	if len(d.cfg.LevelMBs) == 0 {
		return TriggerEvent{}, false
	}

	usedMB := bytesToMB(sample.UsedBytes)
	highestHit := -1
	for i := len(d.cfg.LevelMBs) - 1; i >= 0; i-- {
		if usedMB >= d.cfg.LevelMBs[i] {
			if !d.triggeredMBLevels[i] {
				highestHit = i
			}
			break
		}
	}
	if highestHit == -1 {
		return TriggerEvent{}, false
	}

	for i := 0; i <= highestHit; i++ {
		d.triggeredMBLevels[i] = true
	}
	lvl := d.cfg.LevelMBs[highestHit]
	return TriggerEvent{
		Kind:   "level_mb",
		Reason: fmt.Sprintf("level_%.0fMB", usedMB),
		Detail: fmt.Sprintf("内存占用达到 %.1fMB，突破 %.0fMB 绝对水位阈值", usedMB, lvl),
		Urgent: true,
		Sample: sample,
	}, true
}

func (d *AnomalyDetector) checkSpike(sample MemorySample) (TriggerEvent, bool) {
	if len(d.samples) < 2 || (d.cfg.SpikeDeltaMB <= 0 && d.cfg.SpikePercent <= 0) {
		return TriggerEvent{}, false
	}

	cutoff := sample.Timestamp.Add(-d.cfg.SpikeWindow)
	var minSample MemorySample
	found := false
	for _, s := range d.samples[:len(d.samples)-1] {
		if s.Timestamp.Before(cutoff) {
			continue
		}
		if !found || s.UsedBytes < minSample.UsedBytes {
			minSample = s
			found = true
		}
	}
	if !found || sample.UsedBytes <= minSample.UsedBytes {
		return TriggerEvent{}, false
	}

	deltaBytes := sample.UsedBytes - minSample.UsedBytes
	deltaMB := bytesToMB(deltaBytes)
	elapsed := sample.Timestamp.Sub(minSample.Timestamp).Round(time.Second)

	// 条件 A：窗口内绝对增长超过 SpikeDeltaMB
	hitAbs := d.cfg.SpikeDeltaMB > 0 && deltaMB >= d.cfg.SpikeDeltaMB

	// 条件 B：窗口内相对涨幅超过 SpikePercent，且绝对增长至少超过 SpikeMinPctDeltaMB（避免低基数抖动）
	var pct float64
	if minSample.UsedBytes > 0 {
		pct = float64(deltaBytes) / float64(minSample.UsedBytes) * 100.0
	}
	hitPct := d.cfg.SpikePercent > 0 && pct >= d.cfg.SpikePercent && deltaMB >= d.cfg.SpikeMinPctDeltaMB

	if !hitAbs && !hitPct {
		return TriggerEvent{}, false
	}

	return TriggerEvent{
		Kind:       "spike",
		Reason:     fmt.Sprintf("spike_plus%.0fMB_now%.0fMB", deltaMB, bytesToMB(sample.UsedBytes)),
		Detail:     fmt.Sprintf("内存正在暴涨：%v 内由 %.1fMB 飙升至 %.1fMB（+%.1fMB / +%.1f%%）", elapsed, bytesToMB(minSample.UsedBytes), bytesToMB(sample.UsedBytes), deltaMB, pct),
		Sample:     sample,
		WindowMin:  minSample.UsedBytes,
		DeltaBytes: int64(deltaBytes),
	}, true
}

func (d *AnomalyDetector) checkTrend(sample MemorySample) (TriggerEvent, bool) {
	n := d.cfg.TrendCount
	if n <= 1 || len(d.samples) < n {
		return TriggerEvent{}, false
	}

	recent := d.samples[len(d.samples)-n:]
	for i := 1; i < len(recent); i++ {
		if recent[i].UsedBytes <= recent[i-1].UsedBytes {
			return TriggerEvent{}, false
		}
	}

	first := recent[0]
	last := recent[len(recent)-1]
	deltaBytes := last.UsedBytes - first.UsedBytes
	deltaMB := bytesToMB(deltaBytes)
	if d.cfg.TrendDeltaMB > 0 && deltaMB < d.cfg.TrendDeltaMB {
		return TriggerEvent{}, false
	}

	elapsed := last.Timestamp.Sub(first.Timestamp).Round(time.Second)
	var pct float64
	if first.UsedBytes > 0 {
		pct = float64(deltaBytes) / float64(first.UsedBytes) * 100.0
	}

	return TriggerEvent{
		Kind:       "trend",
		Reason:     fmt.Sprintf("trend_plus%.0fMB_now%.0fMB", deltaMB, bytesToMB(last.UsedBytes)),
		Detail:     fmt.Sprintf("检测到持续暴涨趋势：连续 %d 次采样（%v）单调上涨，由 %.1fMB 增至 %.1fMB（+%.1fMB / +%.1f%%）", n, elapsed, bytesToMB(first.UsedBytes), bytesToMB(last.UsedBytes), deltaMB, pct),
		Sample:     sample,
		WindowMin:  first.UsedBytes,
		DeltaBytes: int64(deltaBytes),
	}, true
}

func (d *AnomalyDetector) RecentSamples() []MemorySample {
	d.mu.Lock()
	defer d.mu.Unlock()

	out := make([]MemorySample, len(d.samples))
	copy(out, d.samples)
	return out
}

func bytesToMB(b uint64) float64 {
	return float64(b) / float64(mbBytes)
}
