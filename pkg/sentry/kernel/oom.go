// Copyright 2026 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kernel

import (
	"fmt"
	"time"

	"gvisor.dev/gvisor/pkg/abi/linux"
	"gvisor.dev/gvisor/pkg/atomicbitops"
	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sentry/mm"
)

const (
	// oomScoreAdjMin exempts a thread group from OOM kills, as in Linux.
	oomScoreAdjMin = -1000

	// oomPollInterval bounds how long growth that bypasses
	// MemoryFile.Allocate, such as first touches of uncommitted pages, can
	// go unnoticed.
	oomPollInterval = 20 * time.Millisecond

	// oomKillGrace is how long the killer waits for a victim to exit and
	// release its memory before it selects another victim.
	oomKillGrace = 2 * time.Second
)

// oomCandidate is a thread group that the OOM killer may kill.
type oomCandidate struct {
	tg          *ThreadGroup
	tgid        ThreadID
	name        string
	rss         uint64
	oomScoreAdj int32
}

// pickOOMVictim returns the index of the candidate to kill, or -1 if none is
// eligible. Like Linux's oom_badness(), the score is the resident set size
// plus oom_score_adj thousandths of limit. Candidates with oom_score_adj -1000
// and the sandbox init process are never chosen.
func pickOOMVictim(cands []oomCandidate, limit uint64) int {
	best := -1
	var bestScore int64
	for i, c := range cands {
		if c.tgid == initTID || c.oomScoreAdj <= oomScoreAdjMin {
			continue
		}
		score := int64(c.rss) + int64(c.oomScoreAdj)*int64(limit/1000)
		if best < 0 || score > bestScore || (score == bestScore && c.tgid > cands[best].tgid) {
			best, bestScore = i, score
		}
	}
	return best
}

// OOMKiller kills the largest thread group when the sandbox's application
// memory reaches a threshold below the host memory cgroup limit.
//
// gVisor has no OOM killer of its own. Without one, the host memory cgroup
// kills the sentry, and with --network=sandbox the network stack dies with
// it, so peers never see their connections reset. Killing the application
// first keeps the sentry alive to close the application's sockets.
type OOMKiller struct {
	threshold uint64
	usage     func() (uint64, error)
	collect   func() []oomCandidate
	kill      func(c oomCandidate) error
	alive     func(c oomCandidate) bool

	// kills counts the kills sent and lastKill is the time of the latest one
	// in Unix nanoseconds. The shim reads both through the stats event to
	// report a sentry kill as an OOM, because the host memory cgroup never
	// sees one.
	kills    atomicbitops.Uint64
	lastKill atomicbitops.Int64

	wake chan struct{}
	stop chan struct{}
	done chan struct{}
}

// StartOOMKiller starts an OOM killer for k that kills a thread group whenever
// MemoryFile usage reaches threshold bytes.
func (k *Kernel) StartOOMKiller(threshold uint64) (*OOMKiller, error) {
	if threshold == 0 {
		return nil, fmt.Errorf("OOM killer threshold must be positive")
	}
	mf := k.MemoryFile()
	o := newOOMKiller(threshold, mf.TotalUsage, func() []oomCandidate { return collectOOMCandidates(k) },
		func(c oomCandidate) error {
			return k.SendExternalSignalThreadGroup(c.tg, &linux.SignalInfo{Signo: int32(linux.SIGKILL), Code: linux.SI_KERNEL})
		},
		func(c oomCandidate) bool {
			leader := c.tg.Leader()
			return leader != nil && leader.ExitState() < TaskExitZombie
		})
	mf.SetAllocationWatch(o.notify)
	go o.run() // S/R-SAFE: the killer only reads usage and sends signals.
	log.Infof("OOM killer: killing the largest process when memory usage reaches %d MiB", threshold>>20)
	return o, nil
}

func newOOMKiller(threshold uint64, usage func() (uint64, error), collect func() []oomCandidate, kill func(oomCandidate) error, alive func(oomCandidate) bool) *OOMKiller {
	return &OOMKiller{
		threshold: threshold,
		usage:     usage,
		collect:   collect,
		kill:      kill,
		alive:     alive,
		wake:      make(chan struct{}, 1),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
	}
}

// notify wakes the killer to check usage. It never blocks.
func (o *OOMKiller) notify() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

// Kills returns the number of kills sent so far and the time of the latest
// one in Unix nanoseconds, or 0 if there was none.
func (o *OOMKiller) Kills() (uint64, int64) {
	return o.kills.Load(), o.lastKill.Load()
}

// Stop stops the killer and waits for it to exit.
func (o *OOMKiller) Stop() {
	close(o.stop)
	<-o.done
}

func (o *OOMKiller) run() {
	defer close(o.done)
	ticker := time.NewTicker(oomPollInterval)
	defer ticker.Stop()
	var victim *oomCandidate
	var killedAt time.Time
	for {
		select {
		case <-o.stop:
			return
		case <-o.wake:
		case <-ticker.C:
		}
		if victim != nil && o.alive(*victim) && time.Since(killedAt) < oomKillGrace {
			continue
		}
		victim = nil
		c, killed := o.check()
		if killed {
			victim, killedAt = &c, time.Now()
		}
	}
}

// check kills one thread group if usage is at or above the threshold. It
// returns the victim and whether a kill was sent.
func (o *OOMKiller) check() (oomCandidate, bool) {
	used, err := o.usage()
	if err != nil {
		log.Warningf("OOM killer: reading memory usage: %v", err)
		return oomCandidate{}, false
	}
	if used < o.threshold {
		return oomCandidate{}, false
	}
	cands := o.collect()
	i := pickOOMVictim(cands, o.threshold)
	if i < 0 {
		log.Warningf("OOM killer: memory usage %d MiB reached threshold %d MiB, but no process can be killed", used>>20, o.threshold>>20)
		return oomCandidate{}, false
	}
	c := cands[i]
	// Count the kill before sending it: the shim may read the counter as soon
	// as the victim exits.
	o.lastKill.Store(time.Now().UnixNano())
	o.kills.Add(1)
	if err := o.kill(c); err != nil {
		o.kills.Add(^uint64(0))
		log.Warningf("OOM killer: killing pid %d (%s): %v", c.tgid, c.name, err)
		return oomCandidate{}, false
	}
	log.Warningf("OOM killer: memory usage %d MiB reached threshold %d MiB; killed pid %d (%s), rss %d MiB, oom_score_adj %d",
		used>>20, o.threshold>>20, c.tgid, c.name, c.rss>>20, c.oomScoreAdj)
	return c, true
}

// collectOOMCandidates returns the live thread groups in the root PID
// namespace, which contains every task in the sandbox.
func collectOOMCandidates(k *Kernel) []oomCandidate {
	root := k.RootPIDNamespace()
	var cands []oomCandidate
	for _, tg := range root.ThreadGroups() {
		leader := tg.Leader()
		if leader == nil || leader.ExitState() != TaskExitNone {
			continue
		}
		var m *mm.MemoryManager
		leader.WithMuLocked(func(t *Task) { m = t.MemoryManager() })
		if m == nil {
			continue
		}
		cands = append(cands, oomCandidate{
			tg:          tg,
			tgid:        root.IDOfThreadGroup(tg),
			name:        leader.Name(),
			rss:         m.ResidentSetSize(),
			oomScoreAdj: leader.OOMScoreAdj(),
		})
	}
	return cands
}
