// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
// Linux diagnostic preload only; never link this into engine or index_tests.
#ifndef _LARGEFILE64_SOURCE
#define _LARGEFILE64_SOURCE
#endif
#include <dlfcn.h>
#include <execinfo.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>

namespace {
thread_local bool inspecting = false;
std::atomic<bool> paused{false};

void
Path(char (&path)[PATH_MAX], const char* directory, const char* name) {
    const auto size =
        std::snprintf(path, sizeof(path), "%s/%s", directory, name);
    if (size < 0 || static_cast<size_t>(size) >= sizeof(path))
        std::abort();
}

bool
Touch(const char* directory, const char* name) {
    char path[PATH_MAX];
    Path(path, directory, name);
    const int fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0) {
        if (errno == EEXIST)
            return false;
        std::abort();
    }
    close(fd);
    return true;
}

struct Inspecting {
    Inspecting() {
        inspecting = true;
    }

    ~Inspecting() {
        inspecting = false;
    }
};

template <typename Read>
ssize_t
ReadPackedWithGate(int fd, Read&& read) {
    const auto* file = std::getenv("AVOCET_PARQUET_CANCEL_FILE");

    const auto* directory = std::getenv("AVOCET_FINISH_CANCEL_DIR");
    const auto* phase = std::getenv("AVOCET_CANCEL_PHASE");
    if (!file || !*file || !directory || !*directory || !phase ||
        std::strcmp(phase, "load") != 0)
        return read();

    struct stat target {
    }, current{};

    if (stat(file, &target) != 0 || fstat(fd, &current) != 0 ||
        target.st_dev != current.st_dev || target.st_ino != current.st_ino)
        return read();

    char entered[PATH_MAX];
    Path(entered, directory, "entered");
    if (access(entered, F_OK) == 0)
        return read();

    bool expected = false;
    if (!paused.compare_exchange_strong(expected, true))
        return read();
    if (!Touch(directory, "entered"))
        std::abort();

    char release[PATH_MAX];
    Path(release, directory, "release");
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (access(release, F_OK) != 0) {
        if (errno != ENOENT || std::chrono::steady_clock::now() >= deadline)
            std::abort();
        usleep(1000);
    }

    const auto result = read();
    paused.store(false);
    return result;
}
}  // namespace

extern "C" ssize_t
pread(int fd, void* output, size_t bytes, off_t offset) {
    using Read = ssize_t (*)(int, void*, size_t, off_t);
    static const auto real_read =
        reinterpret_cast<Read>(dlsym(RTLD_NEXT, "pread"));
    if (!real_read)
        std::abort();
    return ReadPackedWithGate(
        fd, [&] { return real_read(fd, output, bytes, offset); });
}

extern "C" ssize_t
pread64(int fd, void* output, size_t bytes, off64_t offset) {
    using Read = ssize_t (*)(int, void*, size_t, off64_t);
    static const auto real_read =
        reinterpret_cast<Read>(dlsym(RTLD_NEXT, "pread64"));
    if (!real_read)
        std::abort();
    return ReadPackedWithGate(
        fd, [&] { return real_read(fd, output, bytes, offset); });
}

void*
operator new(std::size_t size) {
    using New = void* (*)(std::size_t);
    static const auto real_new =
        reinterpret_cast<New>(dlsym(RTLD_NEXT, "_Znwm"));
    if (!real_new)
        std::abort();

    const auto* directory = std::getenv("AVOCET_FINISH_CANCEL_DIR");
    const auto* phase = std::getenv("AVOCET_CANCEL_PHASE");
    const bool loading = phase && std::strcmp(phase, "load") == 0;
    if (!inspecting && directory && *directory &&
        !(loading && std::getenv("AVOCET_PARQUET_CANCEL_FILE"))) {
        // Once paused, avoid unwinding every allocation during binlog decoding.
        char entered[PATH_MAX];
        Path(entered, directory, "entered");
        if (access(entered, F_OK) == 0)
            return real_new(size);

        Inspecting guard;
        void* frames[64];
        const auto count = backtrace(frames, 64);
        for (int i = 0; i < count; ++i) {
            Dl_info info{};
            if (dladdr(frames[i], &info) && info.dli_sname &&
                (loading
                     ? (std::strstr(info.dli_sname, "LocalChunkManager") &&
                        std::strstr(info.dli_sname, "4Read"))
                     : (std::strstr(info.dli_sname, "InvertedEngineBuilder") &&
                        std::strstr(info.dli_sname, "6Finish")))) {
                paused.store(true);
                if (Touch(directory, "entered")) {
                    std::fprintf(stderr,
                                 "AVOCET_%s_PAUSED %s\n",
                                 loading ? "LOAD" : "FINISH",
                                 directory);
                    backtrace_symbols_fd(frames, count, 2);

                    char release[PATH_MAX];
                    Path(release, directory, "release");
                    const auto deadline = std::chrono::steady_clock::now() +
                                          std::chrono::seconds(30);
                    while (access(release, F_OK) != 0) {
                        if (errno != ENOENT ||
                            std::chrono::steady_clock::now() >= deadline)
                            std::abort();
                        usleep(1000);
                    }
                }
                paused.store(false);
                break;
            }
        }
    }

    return real_new(size);
}

extern "C" void
CancelLoadCancellationSource(void* source) {
    using Cancel = void (*)(void*);
    static const auto real_cancel = reinterpret_cast<Cancel>(
        dlsym(RTLD_NEXT, "CancelLoadCancellationSource"));
    if (!real_cancel)
        std::abort();
    real_cancel(source);

    const auto* directory = std::getenv("AVOCET_FINISH_CANCEL_DIR");
    if (paused.load() && directory && *directory &&
        Touch(directory, "cancelled"))
        std::fprintf(stderr, "AVOCET_FINISH_CANCELLED %s\n", directory);
}
