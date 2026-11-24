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

import (
	"fmt"

	"gvisor.dev/gvisor/pkg/log"
	"gvisor.dev/gvisor/pkg/sentry/kernel"
)

// oomKillThreshold returns the memory usage at which the sentry OOM killer
// acts, or 0 if it is disabled. The killer is enabled when reserveMB is
// positive and the sandbox has a memory limit (totalMem below totalHostMem).
// The reserve covers the sentry and gofer memory that the host charges to the
// container's memory cgroup outside of the sandbox's memory file.
func oomKillThreshold(reserveMB int, totalMem, totalHostMem uint64) (uint64, error) {
	if reserveMB < 0 {
		return 0, fmt.Errorf("oom-kill-reserve-mb must not be negative, got %d", reserveMB)
	}
	if reserveMB == 0 || totalMem == 0 || (totalHostMem != 0 && totalMem >= totalHostMem) {
		return 0, nil
	}
	reserve := uint64(reserveMB) << 20
	if reserve >= totalMem {
		return 0, fmt.Errorf("oom-kill-reserve-mb %d leaves no memory under the %d MiB limit", reserveMB, totalMem>>20)
	}
	return totalMem - reserve, nil
}

func startOOMKiller(k *kernel.Kernel, reserveMB int, totalMem, totalHostMem uint64) (*kernel.OOMKiller, error) {
	threshold, err := oomKillThreshold(reserveMB, totalMem, totalHostMem)
	if err != nil {
		return nil, err
	}
	if threshold == 0 {
		log.Infof("OOM killer disabled: reserve %d MiB, total memory %d MiB, host memory %d MiB", reserveMB, totalMem>>20, totalHostMem>>20)
		return nil, nil
	}
	return k.StartOOMKiller(threshold)
}
