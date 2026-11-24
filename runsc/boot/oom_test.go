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

package boot

import "testing"

func TestOOMKillThreshold(t *testing.T) {
	const mib = 1 << 20
	for _, tc := range []struct {
		name         string
		reserveMB    int
		totalMem     uint64
		totalHostMem uint64
		want         uint64
		wantErr      bool
	}{
		{name: "diego 512M app", reserveMB: 130, totalMem: 692 * mib, totalHostMem: 256 << 30, want: 562 * mib},
		{name: "disabled", reserveMB: 0, totalMem: 692 * mib, totalHostMem: 256 << 30},
		{name: "no memory limit", reserveMB: 130, totalMem: 256 << 30, totalHostMem: 256 << 30},
		{name: "unknown total memory", reserveMB: 130, totalHostMem: 256 << 30},
		{name: "reserve exceeds limit", reserveMB: 700, totalMem: 692 * mib, totalHostMem: 256 << 30, wantErr: true},
		{name: "negative reserve", reserveMB: -1, totalMem: 692 * mib, totalHostMem: 256 << 30, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := oomKillThreshold(tc.reserveMB, tc.totalMem, tc.totalHostMem)
			if (err != nil) != tc.wantErr {
				t.Fatalf("oomKillThreshold() error = %v, wantErr %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Errorf("oomKillThreshold() = %d MiB, want %d MiB", got/mib, tc.want/mib)
			}
		})
	}
}
