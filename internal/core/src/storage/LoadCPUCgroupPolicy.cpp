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

#include "storage/LoadCPUCgroupPolicy.h"

#ifdef __linux__
#include <fcntl.h>
#include <linux/magic.h>
#include <sched.h>
#include <sys/file.h>
#include <sys/statvfs.h>
#include <sys/syscall.h>
#include <sys/vfs.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <future>
#include <fstream>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include <folly/ScopeGuard.h>
#include <folly/Indestructible.h>
#include <folly/executors/thread_factory/InitThreadFactory.h>
#include "log/Log.h"
#include "storage/LoadPriority.h"
#endif

namespace milvus::storage {
#ifdef __linux__
namespace {
namespace fs = std::filesystem;

// Fixed for the lifetime of the process. Do not keep a shared write offset
// or reuse an open cgroup.threads across credentials and thread lifetimes.
struct Groups {
    fs::path parent_threads;
    fs::path load_threads;
    // Keep the advisory lock through lazy pool creation and idle periods.
    int owner_fd = -1;
};
std::atomic<const Groups*> active{nullptr};
enum class Placement { Unknown, Parent, Child };
thread_local Placement current = Placement::Unknown;
thread_local std::optional<LoadWorker> worker;

std::optional<bool>
ReadToken(const fs::path& path, std::string_view value) {
    std::ifstream file(path);
    if (!file) {
        return std::nullopt;
    }
    for (std::string token; file >> token;) {
        if (token == value) {
            return true;
        }
    }
    if (file.bad() || !file.eof()) {
        return std::nullopt;
    }
    return false;
}

bool
HasToken(const fs::path& path, std::string_view value) {
    return ReadToken(path, value).value_or(false);
}

bool
Write(const fs::path& path, std::string_view value) noexcept {
    int fd = open(path.c_str(), O_WRONLY | O_CLOEXEC);
    if (fd < 0) {
        return false;
    }
    const auto written = write(fd, value.data(), value.size());
    const int error = written < 0 ? errno : EIO;
    close(fd);
    if (written != static_cast<ssize_t>(value.size())) {
        errno = error;
        return false;
    }
    return true;
}

bool
Move(const fs::path& threads) noexcept {
    // Zero selects the calling thread without a cross-thread migration.
    return Write(threads, "0");
}

struct Policy {
    std::string file;
    int value;

    bool
    Apply(const fs::path& group) const {
        const auto target = group / file;
        const auto requested = std::to_string(value);
        const auto idle = group / "cpu.idle";
        // A full cgroupfs write commits the policy. A later read can
        // fail independently and must not turn a committed change into
        // a reported setup failure on a reused leaf.
        if (file == "cpu.idle") {
            return HasToken(idle, "1") || Write(idle, "1");
        }
        // Older kernels may expose weight without cpu.idle. On restart
        // leave idle mode before setting shares. Clearing idle resets them.
        const auto prior = fs::exists(idle) ? ReadToken(idle, "1")
                                            : std::optional<bool>(false);
        if (!prior.has_value()) {
            return false;
        }
        const bool was_idle = *prior;
        if (was_idle && !Write(idle, "0")) {
            return false;
        }
        // Always write. The two weight interfaces round on read, so
        // a matching read alone cannot establish the requested shares.
        if (Write(target, requested)) {
            return true;
        }
        if (was_idle && !Write(idle, "1")) {
            LOG_WARN("Could not restore idle mode on the unused load cgroup");
        }
        return false;
    }
};

bool
ParsePolicy(std::string_view text, Policy& policy) {
    const auto sep = text.find('=');
    if (sep == std::string_view::npos) {
        return false;
    }
    policy.file = text.substr(0, sep);
    const auto raw = text.substr(sep + 1);
    const auto end = raw.data() + raw.size();
    const auto [ptr, ec] = std::from_chars(raw.data(), end, policy.value);
    if (ec != std::errc{} || ptr != end) {
        return false;
    }
    return (policy.file == "cpu.idle" && policy.value == 1) ||
           (policy.file == "cpu.weight" && policy.value >= 1 &&
            policy.value <= 10000) ||
           (policy.file == "cpu.weight.nice" && policy.value >= -20 &&
            policy.value <= 19);
}

// A reused child can retain restrictions Milvus never configured. Keep
// the existing limits and skip activation if they would restrict workers.
bool
CanReuseLoadGroup(const fs::path& load) {
    for (const auto* name : {"pids.max", "cpu.max"}) {
        const auto limit = load / name;
        if (fs::exists(limit) && !HasToken(limit, "max")) {
            LOG_WARN(
                "Cannot reuse load cgroup. {} must be readable and "
                "unlimited.",
                limit.c_str());
            return false;
        }
    }
    const auto mems = load / "cpuset.mems.effective";
    if (fs::exists(mems)) {
        std::string parent_mems;
        if (!(std::ifstream(load.parent_path() / "cpuset.mems.effective") >>
              parent_mems) ||
            !HasToken(mems, parent_mems)) {
            LOG_WARN(
                "Cannot verify that {} allows the same NUMA nodes as "
                "its parent. Skipping the load CPU cgroup policy.",
                mems.c_str());
            return false;
        }
    }
    return true;
}

bool
Prepare(Groups& groups,
        const Policy& policy,
        std::atomic_flag& finished,
        const detail::ProbeGate& gate) {
    std::ifstream membership("/proc/thread-self/cgroup");
    std::string line;
    while (std::getline(membership, line)) {
        if (line.starts_with("0::/")) {
            break;
        }
    }
    if (!line.starts_with("0::/")) {
        return false;
    }
    const auto root = fs::path("/sys/fs/cgroup" + line.substr(3));
    for (const auto& component : root) {
        if (component == "..") {
            return false;
        }
    }
    const auto load = root / "milvus-load";
    struct statfs info {};
    // Validate the mount against the calling thread. A bind mount and the
    // cgroup namespace need not have the same root. Never modify host root.
    if (statfs(root.c_str(), &info) || info.f_type != CGROUP2_SUPER_MAGIC) {
        return false;
    }
    if (info.f_flags & ST_RDONLY) {
        LOG_WARN(
            "Cannot apply the load CPU policy because the cgroup v2 mount at "
            "{} is read-only. QueryNode needs a writable delegated cgroup.",
            root.c_str());
        return false;
    }
    if (!HasToken(root / "cgroup.type", "domain") ||
        !HasToken(root / "cgroup.threads",
                  std::to_string(syscall(SYS_gettid))) ||
        !HasToken(root / "cgroup.controllers", "cpu")) {
        return false;
    }
    // All instances under the same delegated parent share one child name.
    const int fd = open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        return false;
    }
    auto unlock = folly::makeGuard([fd] { close(fd); });
    if (finished.test()) {
        return false;
    }
    if (flock(fd, LOCK_EX | LOCK_NB) != 0) {
        if (errno == EWOULDBLOCK) {
            LOG_WARN(
                "Parent cgroup {} is already locked. Each QueryNode using the "
                "load CPU cgroup policy needs its own delegated parent. "
                "Restart QueryNode after assigning a separate parent.",
                root.c_str());
        }
        return false;
    }
    bool created = false;
    bool enabled_cpu = false;
    const auto control = root / "cgroup.subtree_control";
    auto rollback = folly::makeGuard([&] {
        // join() may return before the exiting probe leaves the child.
        // Keep the parent lock until removal succeeds or retries run out.
        if (created) {
            for (int retry = 0; rmdir(load.c_str()) != 0; ++retry) {
                const auto error = errno;
                if (error == ENOENT) {
                    break;
                }
                if (error != EBUSY || retry == 10) {
                    LOG_WARN(
                        "Cannot remove load cgroup {} during rollback (errno "
                        "{})",
                        load.c_str(),
                        error);
                    break;
                }
                if (gate) {
                    gate(detail::SetupStage::RetryRemoval);
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        }
        if (enabled_cpu && !Write(control, "-cpu")) {
            const auto error = errno;
            LOG_WARN(
                "Cannot disable CPU controller at {} during rollback (errno "
                "{})",
                control.c_str(),
                error);
        }
    });
    // Never roll back a controller whose original state is unknown.
    const auto cpu = ReadToken(control, "cpu");
    if (!cpu.has_value()) {
        return false;
    }
    const bool enable_cpu = !*cpu;
    const bool create = !fs::exists(load);
    if (create || enable_cpu) {
        // Enabling a controller also affects siblings.
        for (const auto& entry : fs::directory_iterator(root)) {
            if (entry.is_directory() && entry.path() != load) {
                return false;
            }
        }
    }
    if (gate) {
        gate(detail::SetupStage::BeforeChanges);
    }
    if (finished.test()) {
        return false;
    }
    if (create) {
        if (gate) {
            gate(detail::SetupStage::ChangingHierarchy);
        }
        created = fs::create_directory(load);
        if (!created || !Write(load / "cgroup.type", "threaded")) {
            return false;
        }
    }
    if (!HasToken(load / "cgroup.type", "threaded")) {
        // The parent lock cannot establish ownership of a pre-existing
        // domain. Converting it to threaded mode is irreversible.
        LOG_WARN(
            "Cannot verify threaded cgroup at {}. Check cgroup.type and "
            "permissions. If this is an empty domain left by an interrupted "
            "Milvus startup, remove it before restarting QueryNode.",
            load.string());
        return false;
    }
    if (fs::exists(load / "cgroup.freeze") &&
        !HasToken(load / "cgroup.freeze", "0")) {
        return false;
    }
    // Only reuse a leaf without any existing workers.
    for (const auto& entry : fs::directory_iterator(load)) {
        if (entry.is_directory()) {
            return false;
        }
    }
    groups.parent_threads = root / "cgroup.threads";
    groups.load_threads = load / "cgroup.threads";
    std::ifstream tasks(groups.load_threads);
    if (!tasks || tasks.peek() != std::char_traits<char>::eof() ||
        !tasks.eof() || tasks.bad()) {
        return false;
    }
    // A previous startup may have exited just after creating the leaf.
    if (finished.test()) {
        return false;
    }
    if (enable_cpu) {
        enabled_cpu = Write(control, "+cpu");
        if (!enabled_cpu) {
            return false;
        }
    }
    if (!created && !CanReuseLoadGroup(load)) {
        return false;
    }
    // The supervisor retains the lock and rollback guards until the
    // probe has exited, even if startup has already timed out.
    if (finished.test()) {
        return false;
    }
    if (gate) {
        gate(detail::SetupStage::StartingProbe);
    }
    // A delegated cpuset can change a thread's CPU mask on either move.
    // Check the disposable probe before publishing the policy to workers.
    const bool check_affinity = fs::exists(load / "cpuset.cpus.effective");
    bool moved = false;
    bool affinity_ok = true;
    std::thread probe([&] {
        cpu_set_t original{};
        if (check_affinity &&
            sched_getaffinity(0, sizeof(original), &original) != 0) {
            affinity_ok = false;
            return;
        }
        auto same_affinity = [&] {
            cpu_set_t current_mask{};
            return sched_getaffinity(0, sizeof(current_mask), &current_mask) ==
                       0 &&
                   CPU_EQUAL(&original, &current_mask);
        };
        if (!finished.test() && Move(groups.load_threads)) {
            if (gate) {
                gate(detail::SetupStage::InChild);
            }
            affinity_ok = !check_affinity || same_affinity();
            moved = Move(groups.parent_threads);
            if (moved && check_affinity && !same_affinity()) {
                affinity_ok = false;
            }
        }
    });
    probe.join();
    if (!affinity_ok) {
        LOG_WARN(
            "Cannot verify unchanged CPU affinity during migration to {} and "
            "back. Skipping the load CPU cgroup policy.",
            load.c_str());
        return false;
    }
    if (!moved || finished.test_and_set() || !policy.Apply(load)) {
        return false;
    }
    groups.owner_fd = fd;
    unlock.dismiss();
    rollback.dismiss();
    return true;
}

bool
Place(bool background) noexcept {
    const auto target = background ? Placement::Child : Placement::Parent;
    if (current == target) {
        return true;
    }
    const auto* groups = active.load(std::memory_order_acquire);
    if (!groups) {
        return false;
    }
    if (Move(background ? groups->load_threads : groups->parent_threads)) {
        current = target;
        return true;
    }
    static std::atomic_flag warned = ATOMIC_FLAG_INIT;
    if (!warned.test_and_set()) {
        LOG_WARN("Could not move load worker to requested CPU cgroup");
    }
    return false;
}

}  // namespace
#endif

bool
EnableLoadCPUCgroupPolicy(std::string_view policy) noexcept {
    return detail::EnableWithProbeGate(policy, {});
}

bool
detail::EnableWithProbeGate(std::string_view policy, ProbeGate gate) noexcept {
#ifdef __linux__
    try {
        Policy parsed{};
        if (!ParsePolicy(policy, parsed)) {
            return false;
        }
        static const bool ready = [parsed, gate] {
            static folly::Indestructible<Groups> groups;
            auto finished = std::make_shared<std::atomic_flag>();
            std::packaged_task<bool()> setup([parsed, finished, gate] {
                return Prepare(*groups, parsed, *finished, gate);
            });
            auto result = setup.get_future();
            std::thread supervisor(std::move(setup));
            // Cancellation and policy commit are mutually exclusive.
            if (result.wait_for(std::chrono::seconds(5)) !=
                    std::future_status::ready &&
                !finished->test_and_set()) {
                supervisor.detach();
                LOG_WARN(
                    "Load CPU cgroup setup timed out after 5 seconds. Cleanup "
                    "may temporarily retain the parent cgroup lock.");
                return false;
            }
            supervisor.join();
            if (!result.get()) {
                return false;
            }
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
LoadCPUCgroupPolicyEnabled() noexcept {
#ifdef __linux__
    return active.load(std::memory_order_acquire) != nullptr;
#else
    return false;
#endif
}

std::shared_ptr<folly::ThreadFactory>
WithLoadCPUCgroupPolicy(std::shared_ptr<folly::ThreadFactory> factory,
                        LoadWorker role) {
#ifdef __linux__
    // A colocated component may start storage workers before QueryNode.
    // Remember the role at creation and check activation again per task.
    return std::make_shared<folly::InitThreadFactory>(std::move(factory),
                                                      [role] {
                                                          worker = role;
                                                          Place(false);
                                                      });
#else
    return factory;
#endif
}

void
detail::EnsureSamplerPlacement() noexcept {
#ifdef __linux__
    Place(false);
#endif
}

detail::ScopedPoolInitialization::ScopedPoolInitialization() noexcept {
#ifdef __linux__
    restore_ = current == Placement::Child && Place(false);
#endif
}

detail::ScopedPoolInitialization::~ScopedPoolInitialization() {
#ifdef __linux__
    if (restore_) {
        Place(true);
    }
#endif
}

ScopedLoadTask::ScopedLoadTask() {
#ifdef __linux__
    if (!LoadCPUCgroupPolicyEnabled()) {
        return;
    }
    if (worker == LoadWorker::Shared) {
        // Retry placement on the next task after any transient failure.
        restore_ = CurrentLoadSchedulingKey().priority !=
                   LoadSchedulingPriority::Urgent;
        Place(restore_);
    } else if (worker == LoadWorker::Foreground) {
        Place(false);
    }
#endif
}

ScopedLoadTask::~ScopedLoadTask() {
#ifdef __linux__
    if (restore_) {
        Place(false);
    }
#endif
}

}  // namespace milvus::storage
