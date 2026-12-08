// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
// Linux diagnostic preload only; never link this into engine or index_tests.
#include <dlfcn.h>
#include <execinfo.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>

namespace {
thread_local bool inspecting = false;
thread_local unsigned long long generation = 0, calls = 0;
thread_local bool injected = false;

// Reentrant allocations from stack inspection must use the real allocator.
struct Inspecting {
    Inspecting() {
        inspecting = true;
    }

    ~Inspecting() {
        inspecting = false;
    }
};
}  // namespace

void*
operator new(std::size_t size) {
    using New = void* (*)(std::size_t);
    static const auto real_new =
        reinterpret_cast<New>(dlsym(RTLD_NEXT, "_Znwm"));
    if (!real_new)
        std::abort();

    const auto* setting = std::getenv("AVOCET_FINISH_FAIL_AT");
    if (!inspecting && setting && *setting) {
        Inspecting guard;
        char* end = nullptr;
        const auto requested_generation = std::strtoull(setting, &end, 10);
        if (requested_generation == 0 || *end != ':')
            std::abort();
        const auto ordinal = std::strtoull(end + 1, &end, 10);
        if (ordinal == 0 || *end != '\0')
            std::abort();

        if (generation != requested_generation) {
            generation = requested_generation;
            calls = 0;
            injected = false;
        }

        if (!injected) {
            void* frames[64];
            const auto count = backtrace(frames, 64);
            for (int i = 0; i < count; ++i) {
                Dl_info info{};
                if (dladdr(frames[i], &info) && info.dli_sname &&
                    std::strstr(info.dli_sname, "InvertedEngineBuilder") &&
                    std::strstr(info.dli_sname, "6Finish")) {
                    if (++calls == ordinal) {
                        injected = true;
                        std::fprintf(stderr,
                                     "AVOCET_FINISH_FAULT generation=%llu "
                                     "ordinal=%llu bytes=%zu\n",
                                     generation,
                                     ordinal,
                                     size);
                        backtrace_symbols_fd(frames, count, 2);
                        throw std::bad_alloc();
                    }
                    break;
                }
            }
        }
    }

    return real_new(size);
}
