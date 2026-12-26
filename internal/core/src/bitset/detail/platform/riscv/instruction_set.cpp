// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "instruction_set.h"

#include <fstream>
#include <string>

#ifdef __linux__
#include <sys/auxv.h>
#include <unistd.h>
#endif

namespace milvus {
namespace bitset {
namespace detail {
namespace riscv {

// The RISC-V port of the glibc AT_HWCAP carries no V bit ("No bits defined
// for this architecture", bits/hwcap.h), so runtime detection goes through
// the riscv_hwprobe syscall (Linux 6.4+) or, as a fallback, through the
// isa string in /proc/cpuinfo.
//
// The definitions below mirror <asm/hwprobe.h> (Linux 6.4+). The header is
// not present in every toolchain sysroot (it is missing from glibc 2.39),
// and the kernel uapi may not have it either, so they are guarded by
// RISCV_HWPROBE_KEY_IMA_EXT_0 to avoid redefinition on newer systems.
#include <linux/types.h>

#ifndef RISCV_HWPROBE_KEY_IMA_EXT_0
struct riscv_hwprobe {
    __s64 key;
    __u64 value;
};

#define RISCV_HWPROBE_KEY_IMA_EXT_0 4
#define RISCV_HWPROBE_IMA_V (1 << 2)
#endif

#ifndef SYS_riscv_hwprobe
#define SYS_riscv_hwprobe 258
#endif

namespace {

// returns the queried value or 0 when the syscall is unavailable
int64_t
hwprobe(int64_t key) {
    struct riscv_hwprobe pair;
    pair.key = key;
    pair.value = 0;

    // flags = 0, one pair at a time; ret = 0 means all pairs were filled in
    const long ret = syscall(SYS_riscv_hwprobe, &pair, 1, 0, nullptr, 0);
    if (ret != 0) {
        return -1;
    }

    return static_cast<int64_t>(pair.value);
}

// fallback for kernels without riscv_hwprobe (< 6.4): parse the isa line
// of /proc/cpuinfo, e.g. "rv64imafdcv_..."; the V extension is present
// iff the extension letters contain 'v'
bool
cpuinfo_has_v() {
    std::ifstream is("/proc/cpuinfo");
    std::string line;
    while (std::getline(is, line)) {
        if (line.rfind("isa", 0) == 0) {
            const size_t colon = line.find(':');
            if (colon == std::string::npos) {
                continue;
            }
            size_t i = colon + 1;
            while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) {
                i++;
            }
            // skip the base ISA prefix (rv64 / rv32)
            if (i + 4 <= line.size() && line.compare(i, 4, "rv64") == 0) {
                i += 4;
            } else if (i + 4 < line.size() &&
                       line.compare(i, 4, "rv32") == 0) {
                i += 4;
            } else {
                return false;
            }
            for (; i < line.size(); i++) {
                const char c = line[i];
                if (c == 'v') {
                    return true;
                }
                if (!(c >= 'a' && c <= 'z')) {
                    // first non-letter ends the base ISA letter run
                    break;
                }
            }
        }
    }
    return false;
}

}  // namespace

InstructionSet::InstructionSet() {
}

#ifdef __linux__

bool
InstructionSet::supports_rvv() {
    const int64_t value = hwprobe(RISCV_HWPROBE_KEY_IMA_EXT_0);
    if (value >= 0) {
        return (value & RISCV_HWPROBE_IMA_V) != 0;
    }

    return cpuinfo_has_v();
}

#else
bool
InstructionSet::supports_rvv() {
    return false;
}

#endif

}  // namespace riscv
}  // namespace detail
}  // namespace bitset
}  // namespace milvus
