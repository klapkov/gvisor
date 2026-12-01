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
	"sync"
	"testing"
	"time"
)

func TestPickOOMVictim(t *testing.T) {
	const limit = 1000 << 20
	for _, tc := range []struct {
		name  string
		cands []oomCandidate
		want  int
	}{
		{name: "none", want: -1},
		{
			name: "largest wins",
			cands: []oomCandidate{
				{tgid: 2, rss: 20 << 20},
				{tgid: 3, rss: 500 << 20},
				{tgid: 4, rss: 30 << 20},
			},
			want: 1,
		},
		{
			name: "init and oom_score_adj -1000 are exempt",
			cands: []oomCandidate{
				{tgid: initTID, rss: 900 << 20},
				{tgid: 2, rss: 800 << 20, oomScoreAdj: -1000},
				{tgid: 3, rss: 10 << 20},
			},
			want: 2,
		},
		{
			name: "only exempt candidates",
			cands: []oomCandidate{
				{tgid: initTID, rss: 900 << 20},
				{tgid: 2, rss: 800 << 20, oomScoreAdj: -1000},
			},
			want: -1,
		},
		{
			name: "oom_score_adj shifts the score by thousandths of the limit",
			cands: []oomCandidate{
				{tgid: 2, rss: 500 << 20, oomScoreAdj: -500},
				{tgid: 3, rss: 100 << 20},
			},
			want: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := pickOOMVictim(tc.cands, limit); got != tc.want {
				t.Errorf("pickOOMVictim() = %d, want %d", got, tc.want)
			}
		})
	}
}

// fakeOOMSandbox models a sandbox whose memory usage is the sum of the RSS of
// its live processes.
type fakeOOMSandbox struct {
	mu     sync.Mutex
	procs  map[ThreadID]uint64
	kills  []ThreadID
	killed chan ThreadID
}

func (s *fakeOOMSandbox) usage() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var total uint64
	for _, rss := range s.procs {
		total += rss
	}
	return total, nil
}

func (s *fakeOOMSandbox) collect() []oomCandidate {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cands []oomCandidate
	for tgid, rss := range s.procs {
		cands = append(cands, oomCandidate{tgid: tgid, rss: rss})
	}
	return cands
}

func (s *fakeOOMSandbox) kill(c oomCandidate) error {
	s.mu.Lock()
	delete(s.procs, c.tgid)
	s.kills = append(s.kills, c.tgid)
	s.mu.Unlock()
	s.killed <- c.tgid
	return nil
}

func (s *fakeOOMSandbox) alive(c oomCandidate) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.procs[c.tgid]
	return ok
}

func (s *fakeOOMSandbox) grow(tgid ThreadID, n uint64) {
	s.mu.Lock()
	s.procs[tgid] += n
	s.mu.Unlock()
}

func TestOOMKillerKillsLargestAboveThreshold(t *testing.T) {
	s := &fakeOOMSandbox{
		procs:  map[ThreadID]uint64{initTID: 1 << 20, 2: 20 << 20, 3: 40 << 20},
		killed: make(chan ThreadID, 4),
	}
	o := newOOMKiller(100<<20, s.usage, s.collect, s.kill, s.alive)
	go o.run()
	defer o.Stop()

	// Below the threshold nothing is killed.
	o.notify()
	select {
	case tgid := <-s.killed:
		t.Fatalf("killed pid %d below the threshold", tgid)
	case <-time.After(3 * oomPollInterval):
	}

	// Process 3 grows past the threshold, as an allocating application would.
	s.grow(3, 50<<20)
	o.notify()
	select {
	case tgid := <-s.killed:
		if tgid != 3 {
			t.Fatalf("killed pid %d, want 3", tgid)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no process killed above the threshold")
	}

	// Once usage is back under the threshold, the survivors are left alone.
	o.notify()
	select {
	case tgid := <-s.killed:
		t.Fatalf("killed pid %d after usage dropped", tgid)
	case <-time.After(3 * oomPollInterval):
	}
	if _, err := s.usage(); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.kills) != 1 || s.procs[2] == 0 || s.procs[initTID] == 0 {
		t.Errorf("kills = %v, procs = %v; want only pid 3 killed", s.kills, s.procs)
	}
}

func TestOOMKillerWaitsForVictimBeforeNextKill(t *testing.T) {
	s := &fakeOOMSandbox{
		procs:  map[ThreadID]uint64{2: 60 << 20, 3: 70 << 20},
		killed: make(chan ThreadID, 4),
	}
	// The victim stays alive, as a process still exiting would.
	victimAlive := true
	alive := func(c oomCandidate) bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return victimAlive
	}
	kill := func(c oomCandidate) error {
		s.mu.Lock()
		s.kills = append(s.kills, c.tgid)
		s.mu.Unlock()
		s.killed <- c.tgid
		return nil
	}
	o := newOOMKiller(100<<20, s.usage, s.collect, kill, alive)
	go o.run()
	defer o.Stop()
	if tgid := <-s.killed; tgid != 3 {
		t.Fatalf("killed pid %d, want 3", tgid)
	}
	select {
	case tgid := <-s.killed:
		t.Fatalf("killed pid %d while the first victim was still exiting", tgid)
	case <-time.After(10 * oomPollInterval):
	}
	s.mu.Lock()
	victimAlive = false
	delete(s.procs, 3)
	s.mu.Unlock()
	select {
	case tgid := <-s.killed:
		t.Fatalf("killed pid %d after usage dropped below the threshold", tgid)
	case <-time.After(5 * oomPollInterval):
	}
}

func TestOOMKillerCountsKills(t *testing.T) {
	s := &fakeOOMSandbox{
		procs:  map[ThreadID]uint64{2: 60 << 20, 3: 70 << 20},
		killed: make(chan ThreadID, 4),
	}
	var countAtKill uint64
	fail := true
	kill := func(c oomCandidate) error {
		if fail {
			return fmt.Errorf("injected")
		}
		return s.kill(c)
	}
	var o *OOMKiller
	o = newOOMKiller(100<<20, s.usage, s.collect, func(c oomCandidate) error {
		// The shim may read the counter as soon as the victim exits, so the
		// kill must already be counted when the signal is sent.
		countAtKill, _ = o.Kills()
		return kill(c)
	}, s.alive)

	if _, killed := o.check(); killed {
		t.Fatal("check reported a kill that failed")
	}
	if n, _ := o.Kills(); n != 0 {
		t.Fatalf("Kills() = %d after a failed kill, want 0", n)
	}

	fail = false
	before := time.Now().UnixNano()
	if _, killed := o.check(); !killed {
		t.Fatal("no kill above the threshold")
	}
	n, last := o.Kills()
	if n != 1 || countAtKill != 1 {
		t.Errorf("Kills() = %d, count seen by kill = %d; want 1 and 1", n, countAtKill)
	}
	if last < before || last > time.Now().UnixNano() {
		t.Errorf("last kill time %d outside [%d, now]", last, before)
	}
}
