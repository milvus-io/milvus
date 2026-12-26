// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License.

package hardware

import (
	"context"
	"flag"
	syslog "log"
	"runtime"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/errors/oserror"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/mem"
	"go.uber.org/automaxprocs/maxprocs"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var (
	icOnce sync.Once
	ic     bool
	icErr  error
)

// Initialize maxprocs
func InitMaxprocs(serverType string, flags *flag.FlagSet) {
	if serverType == typeutil.EmbeddedRole {
		// Initialize maxprocs while discarding log.
		maxprocs.Set(maxprocs.Logger(nil))
	} else {
		// Initialize maxprocs.
		maxprocs.Set(maxprocs.Logger(syslog.Printf))
	}
}

// GetCPUNum returns the count of cpu core.
func GetCPUNum() int {
	//nolint
	cur := runtime.GOMAXPROCS(0)
	if cur <= 0 {
		//nolint
		cur = runtime.NumCPU()
	}
	return cur
}

// GetCPUUsage returns the cpu usage in percentage.
func GetCPUUsage() float64 {
	percents, err := cpu.Percent(0, false)
	if err != nil {
		mlog.Warn(context.TODO(), "failed to get cpu usage",
			mlog.Err(err))
		return 0
	}

	if len(percents) != 1 {
		mlog.Warn(context.TODO(), "something wrong in cpu.Percent, len(percents) must be equal to 1",
			mlog.Int("len(percents)", len(percents)))
		return 0
	}

	return percents[0]
}

// GetMemoryCount returns the memory count in bytes.
func GetMemoryCount() uint64 {
	total, _ := GetMemoryCountWithStatus()
	return total
}

// GetMemoryCountWithStatus returns memory capacity in bytes and whether it
// was confirmed. A failed Linux container lookup returns host memory and false.
func GetMemoryCountWithStatus() (uint64, bool) {
	// get host memory by `gopsutil`
	stats, err := mem.VirtualMemory()
	if err != nil {
		mlog.Warn(context.TODO(), "failed to get memory count",
			mlog.Err(err))
		return 0, false
	}

	// get container memory by `cgroups`
	limit, err := getContainerMemLimit()
	// in container, return min(hostMem, containerMem)
	if limit > 0 && limit < stats.Total {
		return limit, err == nil
	}

	if err != nil {
		mlog.RatedWarn(context.TODO(), rate.Limit(3600), "failed to get container memory limit",
			mlog.Uint64("containerLimit", limit),
			mlog.Err(err))
	}
	return stats.Total, stats.Total != 0 && (runtime.GOOS != "linux" || err == nil)
}

// GetFreeMemoryCount returns the free memory in bytes.
func GetFreeMemoryCount() uint64 {
	return GetMemoryCount() - GetUsedMemoryCount()
}

// GetDiskUsage Get Disk Usage in GB
func GetDiskUsage(path string) (float64, float64, error) {
	diskStats, err := disk.Usage(path)
	if err != nil {
		// If the path does not exist, ignore the error and return 0.
		if errors.Is(err, oserror.ErrNotExist) {
			return 0, 0, nil
		}
		return 0, 0, err
	}
	usedGB := float64(diskStats.Used) / 1e9
	totalGB := float64(diskStats.Total) / 1e9
	return usedGB, totalGB, nil
}

// GetIOWait Get IO Wait Percentage
func GetIOWait() (float64, error) {
	cpuTimes, err := cpu.Times(false)
	if err != nil {
		return 0, err
	}
	if len(cpuTimes) > 0 {
		return cpuTimes[0].Iowait, nil
	}
	return 0, nil
}

func GetMemoryUseRatio() float64 {
	usedMemory := GetUsedMemoryCount()
	totalMemory := GetMemoryCount()
	if usedMemory > 0 && totalMemory > 0 {
		return float64(usedMemory) / float64(totalMemory)
	}
	return 0
}
