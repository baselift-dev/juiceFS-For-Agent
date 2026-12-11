/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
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

package meta

// Small-file packing (RFC-2 Phase 3) - compaction planner.
//
// Full compaction is: for a set of "sparse" packs (many slices released,
// few still live), copy the live slice payloads into a fresh pack object
// and update packedSlices to point at the new pack, then let gc reclaim
// the old ones. That involves object-storage I/O and is a longer-term
// implementation task (Phase 4).
//
// This file provides ONLY the planner: given a fill-ratio threshold, list
// every pack whose liveSlices/totalSlices < threshold. Operators can use
// this to size the pending compaction workload; the actual data movement
// is not implemented here.
//
// The planner is exposed as a method on Meta so cmd/gc can call it in a
// future --compact-packs pass without a further interface expansion.

// PackCompactionCandidate describes one pack the planner would compact.
type PackCompactionCandidate struct {
	PackId      uint64
	PackSize    uint32 // size of the pack object in bytes
	TotalSlices uint32 // number of slices originally packed
	LiveSlices  uint32 // number of slices still referenced
}

// PlanPackCompaction walks packRefs and returns every pack whose fill
// ratio (liveSlices / totalSlices) is BELOW threshold. Threshold must be
// in (0, 1]; values outside this range return an empty plan and a nil
// error (the caller has almost certainly bugged its threshold).
//
// The result is bounded by 'maxCandidates' so operators can iterate in
// chunks. Passing maxCandidates <= 0 returns the full list.
//
// This is a read-only planner: it does not touch data or metadata.
func PlanPackCompaction(m Meta, threshold float64, maxCandidates int) ([]PackCompactionCandidate, error) {
	if threshold <= 0 || threshold > 1.0 {
		return nil, nil
	}
	var out []PackCompactionCandidate
	stop := false
	if st := m.ScanPacks(Background(), func(packId uint64, packSize, total, live uint32) bool {
		if total == 0 {
			return true
		}
		if float64(live)/float64(total) >= threshold {
			return true
		}
		out = append(out, PackCompactionCandidate{
			PackId: packId, PackSize: packSize,
			TotalSlices: total, LiveSlices: live,
		})
		if maxCandidates > 0 && len(out) >= maxCandidates {
			stop = true
			return false
		}
		return true
	}); st != 0 && !stop {
		return nil, st
	}
	return out, nil
}
