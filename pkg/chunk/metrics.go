/*
 * JuiceFS, Copyright 2020 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package chunk

import (
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	packPendingBytes  atomic.Int64
	packPendingSlices atomic.Int64

	packFlushDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "pack_flush_durations_histogram_seconds",
		Help:    "Small-file pack flush latency by outcome.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 18),
	}, []string{"status"})
	packFlushSlices = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "pack_flush_slices",
		Help:    "Number of slices in each flushed pack.",
		Buckets: []float64{1, 2, 4, 8, 16, 32, 64, 128, 256},
	})
	packFlushBytes = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "pack_flush_bytes",
		Help:    "Payload bytes in each flushed pack.",
		Buckets: prometheus.ExponentialBuckets(4096, 2, 14),
	})
	packWriteBatchDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "pack_writebatch_durations_histogram_seconds",
		Help:    "Deferred metadata WriteBatch latency by outcome.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 18),
	}, []string{"status"})
	packWriteBatchEntries = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "pack_writebatch_entries",
		Help:    "Number of slice metadata entries in each deferred WriteBatch.",
		Buckets: []float64{1, 2, 4, 8, 16, 32, 64, 128, 256},
	})
	packWriteBatchTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pack_writebatch_total",
		Help: "Deferred metadata WriteBatch attempts by outcome.",
	}, []string{"status"})
	packWALRecordsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pack_wal_records_total",
		Help: "Local pack WAL records appended by op and status.",
	}, []string{"op", "status"})
	packWALReplayTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pack_wal_replay_total",
		Help: "Local pack WAL replay decisions by status.",
	}, []string{"status"})
	packCommitRetriesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pack_commit_retries_total",
		Help: "Background pack commit retries by failure stage.",
	}, []string{"reason"})
	packStagingCleanupTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pack_staging_cleanup_total",
		Help: "Skip-legacy staging cleanup decisions by outcome.",
	}, []string{"status"})
	packWALCheckpointDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "pack_wal_checkpoint_duration_seconds",
		Help:    "Pack WAL checkpoint latency by outcome.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 18),
	}, []string{"status"})
	packPendingBytesG = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "pack_pending_bytes",
		Help: "Bytes held in chunk-layer pending pack slices whose metadata is not yet visible.",
	}, func() float64 {
		return float64(packPendingBytes.Load())
	})
	packPendingSlicesG = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "pack_pending_slices",
		Help: "Chunk-layer pending pack slices whose metadata is not yet visible.",
	}, func() float64 {
		return float64(packPendingSlices.Load())
	})
)

// CacheManager Metrics
type cacheManagerMetrics struct {
	cacheDrops      prometheus.Counter
	cacheWrites     prometheus.Counter
	cacheEvicts     prometheus.Counter
	cacheWriteBytes prometheus.Counter
	cacheWriteHist  prometheus.Histogram
	stageBlocks     prometheus.Gauge
	stageBlockBytes prometheus.Gauge
	stageWriteBytes prometheus.Counter
}

func newCacheManagerMetrics(reg prometheus.Registerer) *cacheManagerMetrics {
	metrics := &cacheManagerMetrics{}
	metrics.initMetrics()
	metrics.registerMetrics(reg)
	return metrics
}

func (c *cacheManagerMetrics) registerMetrics(reg prometheus.Registerer) {
	if reg != nil {
		reg.MustRegister(c.cacheDrops)
		reg.MustRegister(c.cacheWrites)
		reg.MustRegister(c.cacheEvicts)
		reg.MustRegister(c.cacheWriteHist)
		reg.MustRegister(c.cacheWriteBytes)
		reg.MustRegister(c.stageBlocks)
		reg.MustRegister(c.stageBlockBytes)
		reg.MustRegister(c.stageWriteBytes)
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "staging_writing_blocks",
			Help: "Number of writing blocks in staging.",
		}, func() float64 {
			return float64(stagingBlocks.Load())
		}))
	}
}

func (c *cacheManagerMetrics) initMetrics() {
	c.cacheDrops = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "blockcache_drops",
		Help: "dropped block",
	})
	c.cacheWrites = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "blockcache_writes",
		Help: "written cached block",
	})
	c.cacheEvicts = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "blockcache_evicts",
		Help: "evicted cache blocks",
	})
	c.cacheWriteBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "blockcache_write_bytes",
		Help: "write bytes of cached block",
	})
	c.cacheWriteHist = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "blockcache_write_hist_seconds",
		Help:    "write cached block latency distribution",
		Buckets: prometheus.ExponentialBuckets(0.00001, 2, 20),
	})
	c.stageBlocks = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "staging_blocks",
		Help: "Number of blocks in the staging path.",
	})
	c.stageBlockBytes = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "staging_block_bytes",
		Help: "Total bytes of blocks in the staging path.",
	})
	c.stageWriteBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "staging_write_bytes",
		Help: "write bytes of blocks in the staging path.",
	})
}

// InitMetrics registers small-file packing metrics with the mount registry.
func InitMetrics(registerer prometheus.Registerer) {
	if registerer == nil {
		return
	}
	registerer.MustRegister(packFlushDuration)
	registerer.MustRegister(packFlushSlices)
	registerer.MustRegister(packFlushBytes)
	registerer.MustRegister(packWriteBatchDuration)
	registerer.MustRegister(packWriteBatchEntries)
	registerer.MustRegister(packWriteBatchTotal)
	registerer.MustRegister(packWALRecordsTotal)
	registerer.MustRegister(packWALReplayTotal)
	registerer.MustRegister(packCommitRetriesTotal)
	registerer.MustRegister(packStagingCleanupTotal)
	registerer.MustRegister(packWALCheckpointDuration)
	registerer.MustRegister(packPendingBytesG)
	registerer.MustRegister(packPendingSlicesG)
}

func observePendingAdd(size int) {
	packPendingSlices.Add(1)
	packPendingBytes.Add(int64(size))
}

func observePendingRemove(size int) {
	packPendingSlices.Add(-1)
	packPendingBytes.Add(-int64(size))
}

func observePackFlush(status string, entries int, bytes int, dur time.Duration) {
	packFlushDuration.WithLabelValues(status).Observe(dur.Seconds())
	if status == "ok" {
		packFlushSlices.Observe(float64(entries))
		packFlushBytes.Observe(float64(bytes))
	}
}

func observePackWriteBatch(status string, entries int, dur time.Duration) {
	packWriteBatchTotal.WithLabelValues(status).Inc()
	packWriteBatchDuration.WithLabelValues(status).Observe(dur.Seconds())
	if status == "ok" {
		packWriteBatchEntries.Observe(float64(entries))
	}
}

func observePackWALRecord(op, status string) {
	packWALRecordsTotal.WithLabelValues(op, status).Inc()
}

func observePackWALReplay(status string, count int) {
	packWALReplayTotal.WithLabelValues(status).Add(float64(count))
}

func observePackCommitRetry(reason string) {
	packCommitRetriesTotal.WithLabelValues(reason).Inc()
}

func observePackStagingCleanup(status string) {
	packStagingCleanupTotal.WithLabelValues(status).Inc()
}

func observePackWALCheckpoint(status string, dur time.Duration) {
	packWALCheckpointDuration.WithLabelValues(status).Observe(dur.Seconds())
}
