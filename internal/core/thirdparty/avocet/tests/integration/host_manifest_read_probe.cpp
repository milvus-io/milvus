// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
// Linux diagnostic preload only; never link into core or index_tests.
#ifndef _LARGEFILE64_SOURCE
#define _LARGEFILE64_SOURCE
#endif
#include <dlfcn.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>

namespace {
std::atomic<bool> armed{false};

struct Probe {
    std::mutex mutex;
    std::condition_variable changed;
    dev_t device{};
    ino_t inode{};
    bool entered = false;
    bool released = false;
    size_t active = 0;
};

// Initialized only when the test arms the probe, after shared-library startup.
Probe&
State() {
    static Probe state;
    return state;
}

// Count the entire real syscall lifetime, including its paused destination.
template <typename Read>
ssize_t
ReadWithGate(int fd, Read&& read) {
    if (!armed.load(std::memory_order_acquire))
        return read();

    struct stat info {};

    if (fstat(fd, &info) != 0)
        return read();

    auto& state = State();
    {
        std::unique_lock lock(state.mutex);
        if (!armed.load(std::memory_order_relaxed) ||
            info.st_dev != state.device || info.st_ino != state.inode) {
            lock.unlock();
            return read();
        }

        ++state.active;
        state.entered = true;
        state.changed.notify_all();
        state.changed.wait(lock, [&] { return state.released; });
    }

    const auto result = read();
    const int saved_errno = errno;
    {
        const std::lock_guard lock(state.mutex);
        --state.active;
        state.changed.notify_all();
    }

    errno = saved_errno;
    return result;
}
}  // namespace

// Test-only diagnostic entry points, discovered through dlsym by the test.
extern "C" bool
AvocetManifestReadArm(const char* path) {
    struct stat info {};

    if (stat(path, &info) != 0)
        return false;

    auto& state = State();
    const std::lock_guard lock(state.mutex);
    if (armed.load() || state.active != 0)
        return false;

    state.device = info.st_dev;
    state.inode = info.st_ino;
    state.entered = false;
    state.released = false;
    armed.store(true, std::memory_order_release);
    return true;
}

extern "C" bool
AvocetManifestReadWait() {
    auto& state = State();
    std::unique_lock lock(state.mutex);
    return state.changed.wait_for(
        lock, std::chrono::seconds(10), [&] { return state.entered; });
}

extern "C" void
AvocetManifestReadRelease() {
    auto& state = State();
    const std::lock_guard lock(state.mutex);
    state.released = true;
    state.changed.notify_all();
}

extern "C" size_t
AvocetManifestReadDisarm() {
    auto& state = State();
    const std::lock_guard lock(state.mutex);
    armed.store(false, std::memory_order_release);
    state.released = true;
    state.changed.notify_all();
    return state.active;
}

extern "C" ssize_t
pread(int fd, void* output, size_t bytes, off_t offset) {
    using Read = ssize_t (*)(int, void*, size_t, off_t);
    static const auto real_read =
        reinterpret_cast<Read>(dlsym(RTLD_NEXT, "pread"));
    if (!real_read)
        std::abort();
    return ReadWithGate(fd,
                        [&] { return real_read(fd, output, bytes, offset); });
}

extern "C" ssize_t
pread64(int fd, void* output, size_t bytes, off64_t offset) {
    using Read = ssize_t (*)(int, void*, size_t, off64_t);
    static const auto real_read =
        reinterpret_cast<Read>(dlsym(RTLD_NEXT, "pread64"));
    if (!real_read)
        std::abort();
    return ReadWithGate(fd,
                        [&] { return real_read(fd, output, bytes, offset); });
}
