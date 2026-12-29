// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "storage/LoadCPUQoS.h"

#ifdef __linux__
#include <fcntl.h>
#include <linux/magic.h>
#include <sys/syscall.h>
#include <sys/vfs.h>
#include <unistd.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <utility>

#include <folly/ScopeGuard.h>
#include <folly/Indestructible.h>
#include "log/Log.h"
#endif

namespace milvus::storage {
#ifdef __linux__
namespace {
namespace fs = std::filesystem;

// Fixed for the lifetime of the process. Do not keep a shared write offset
// or reuse an open cgroup.threads across credentials and thread lifetimes.
struct Groups {
    fs::path parent;
    fs::path load;
};
std::atomic<const Groups*> active{nullptr};
thread_local bool in_load = false;

bool
HasToken(const fs::path& path, const std::string& value) {
    std::ifstream file(path);
    for (std::string token; file >> token;) {
        if (token == value) {
            return true;
        }
    }
    return false;
}

bool
Write(const fs::path& path, const std::string& value) {
    int fd = open(path.c_str(), O_WRONLY | O_CLOEXEC);
    if (fd < 0) {
        return false;
    }
    const auto written = write(fd, value.data(), value.size());
    close(fd);
    return written == static_cast<ssize_t>(value.size());
}

bool
Move(const fs::path& group) {
    return Write(group / "cgroup.threads", std::to_string(syscall(SYS_gettid)));
}

bool
Prepare(Groups& groups) {
    std::ifstream membership("/proc/thread-self/cgroup");
    std::string line;
    while (std::getline(membership, line)) {
        if (line.starts_with("0::/")) {
            break;
        }
    }
    if (!line.starts_with("0::/") || line.find("..") != std::string::npos) {
        return false;
    }
    auto& root = groups.parent;
    root = fs::path("/sys/fs/cgroup" + line.substr(3));
    groups.load = root / "milvus-load";
    struct statfs info {};
    // Validate the mount against the calling thread. A bind mount and the
    // cgroup namespace need not have the same root. Never modify host root.
    if (statfs(root.c_str(), &info) || info.f_type != CGROUP2_SUPER_MAGIC ||
        !HasToken(root / "cgroup.type", "domain") ||
        !HasToken(root / "cgroup.threads",
                  std::to_string(syscall(SYS_gettid))) ||
        !HasToken(root / "cgroup.controllers", "cpu")) {
        return false;
    }
    // Reuse a delegated child only when its policy is already correct.
    bool created = false;
    bool enabled_cpu = false;
    const auto control = root / "cgroup.subtree_control";
    auto rollback = folly::makeGuard([&] {
        if (created) {
            rmdir(groups.load.c_str());
        }
        if (enabled_cpu) {
            Write(control, "-cpu");
        }
    });
    if (!fs::exists(groups.load)) {
        // Do not change the topology or CPU policy of other children.
        for (const auto& entry : fs::directory_iterator(root)) {
            if (entry.is_directory()) {
                return false;
            }
        }
        created = fs::create_directory(groups.load);
        if (!created || !Write(groups.load / "cgroup.type", "threaded")) {
            return false;
        }
        if (!HasToken(root / "cgroup.subtree_control", "cpu")) {
            enabled_cpu = Write(root / "cgroup.subtree_control", "+cpu");
            if (!enabled_cpu) {
                return false;
            }
        }
        if (!Write(groups.load / "cpu.idle", "1")) {
            return false;
        }
    }
    if (!HasToken(groups.load / "cgroup.type", "threaded") ||
        !HasToken(groups.load / "cpu.idle", "1")) {
        return false;
    }
    // Never migrate a Go runtime thread. Verify both directions before
    // publishing the policy to the worker factories.
    bool ok = false;
    std::thread probe([&] {
        try {
            ok = Move(groups.load) && Move(groups.parent);
        } catch (...) {
            ok = false;
        }
    });
    probe.join();
    if (ok) {
        rollback.dismiss();
    }
    return ok;
}

bool
Place(bool background) noexcept {
    const auto* groups = active.load(std::memory_order_acquire);
    if (!groups) {
        return false;
    }
    try {
        if (Move(background ? groups->load : groups->parent)) {
            in_load = background;
            return true;
        }
    } catch (...) {
    }
    static std::atomic_flag warned = ATOMIC_FLAG_INIT;
    if (!warned.test_and_set()) {
        LOG_WARN("Could not move load worker to requested CPU cgroup");
    }
    return false;
}

class PlacementFactory final : public folly::ThreadFactory {
 public:
    PlacementFactory(std::shared_ptr<folly::ThreadFactory> inner,
                     bool background)
        : inner_(std::move(inner)), background_(background) {
    }

    const std::string&
    getNamePrefix() const override {
        return inner_->getNamePrefix();
    }

    std::thread
    newThread(folly::Func&& fn) override {
        return inner_->newThread(
            [background = background_, fn = std::move(fn)]() mutable {
                Place(background);
                fn();
            });
    }

 private:
    std::shared_ptr<folly::ThreadFactory> inner_;
    bool background_;
};
}  // namespace
#endif

bool
EnableLoadCPUIdle() noexcept {
#ifdef __linux__
    try {
        static const bool ready = [] {
            static folly::Indestructible<Groups> groups;
            if (!Prepare(*groups)) {
                return false;
            }
            // Worker pools can outlive other static objects at shutdown.
            active.store(&*groups, std::memory_order_release);
            return true;
        }();
        return ready;
    } catch (...) {
        return false;
    }
#else
    return false;
#endif
}

bool
LoadCPUIdleEnabled() noexcept {
#ifdef __linux__
    return active.load(std::memory_order_acquire) != nullptr;
#else
    return false;
#endif
}

std::shared_ptr<folly::ThreadFactory>
WithLoadCPUQoS(std::shared_ptr<folly::ThreadFactory> factory, bool background) {
#ifdef __linux__
    if (LoadCPUIdleEnabled()) {
        return std::make_shared<PlacementFactory>(std::move(factory),
                                                  background);
    }
#endif
    return factory;
}

ScopedUrgentLoad::ScopedUrgentLoad(bool urgent) noexcept : restore_(false) {
#ifdef __linux__
    restore_ = urgent && in_load && Place(false);
#endif
}

ScopedUrgentLoad::~ScopedUrgentLoad() {
#ifdef __linux__
    if (restore_) {
        Place(true);
    }
#endif
}

}  // namespace milvus::storage
