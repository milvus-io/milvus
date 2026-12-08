// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "storage/entry_reader.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <functional>
#include <future>
#include <iostream>
#include <limits>
#include <vector>
#include <unistd.h>
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "filemanager/InputStream.h"
#include "filemanager/impl/LocalInputStream.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "folly/executors/ManualExecutor.h"

namespace {
using avocet::detail::EntryReader;

class Input : public milvus::InputStream {
 public:
    explicit Input(size_t size) : bytes(size) {
        for (size_t i = 0; i < size; ++i) bytes[i] = i * 17;
    }

    std::vector<uint8_t> bytes;
    size_t chunk = std::numeric_limits<size_t>::max();
    std::atomic<size_t> calls{0};
    size_t maximum_request = 0;
    size_t first_offset = 0;
    bool fail = false;
    bool overreport = false;
    std::function<void()> on_read;

    size_t
    Size() const override {
        return bytes.size();
    }

    bool
    Seek(int64_t) override {
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Seek must not be used");
    }

    size_t
    Tell() const override {
        return 0;
    }

    bool
    Eof() const override {
        return false;
    }

    size_t
    Read(void*, size_t) override {
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Read must not be used");
    }

    size_t
    Read(int, size_t) override {
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "fd Read must not be used");
    }

    size_t
    ReadAt(void* output, size_t offset, size_t size) override {
        const auto call = ++calls;

        // Single-threaded observations; concurrent tests do not use this fixture.
        if (call == 1)
            first_offset = offset;
        maximum_request = std::max(maximum_request, size);
        if (on_read)
            on_read();
        if (fail)
            throw milvus::SegcoreError(milvus::InsufficientResource,
                                       "injected read failure");
        if (overreport)
            return size + 1;
        if (offset > bytes.size() || size > bytes.size() - offset)
            throw milvus::SegcoreError(milvus::UnexpectedError,
                                       "out-of-source read");
        const auto count = std::min(chunk, size);
        std::copy_n(
            bytes.data() + offset, count, static_cast<uint8_t*>(output));
        return count;
    }
};

// Reject synchronous reads when exercising the async contract.
class AsyncInput : public Input {
 public:
    using Input::Input;
    bool require_async = false;

    size_t
    ReadAt(void* output, size_t offset, size_t size) override {
        if (require_async)
            throw milvus::SegcoreError(milvus::UnexpectedError,
                                       "synchronous read on async path");
        return Input::ReadAt(output, offset, size);
    }

    folly::SemiFuture<size_t>
    ReadAtAsync(void* output, size_t offset, size_t size) override {
        return folly::makeSemiFutureWith(
            [=, this] { return Input::ReadAt(output, offset, size); });
    }
};

void
Read(const EntryReader& reader,
     bool async,
     uint64_t offset,
     std::span<uint8_t> output,
     milvus::OpContext* context,
     size_t limit = 64 * 1024) {
    if (async)
        folly::coro::blockingWait(
            reader.ReadAtAsync(offset, output, context, limit));
    else
        reader.ReadAt(offset, output, context, limit);
}

template <class Action>
bool
Fails(Action action, milvus::ErrorCode code) {
    try {
        action();
    } catch (const milvus::SegcoreError& error) {
        return error.get_error_code() == code;
    }
    return false;
}

bool
CheckReadsAndOwnership(bool async) {
    auto input = std::make_shared<AsyncInput>(210000);
    input->require_async = async;
    const std::weak_ptr<Input> lifetime = input;
    {
        EntryReader reader({input, 13, 200000, 0});
        std::vector<uint8_t> output(180000, 0);
        Read(reader, async, 17, output, nullptr);
        if (input->calls < 3 || input->maximum_request > 65536 ||
            input->first_offset != 30 ||
            !std::equal(
                output.begin(), output.end(), input->bytes.begin() + 30))
            return false;

        input->chunk = 7;
        std::array<uint8_t, 29> partial{};
        Read(reader, async, 5, partial, nullptr);
        if (!std::equal(
                partial.begin(), partial.end(), input->bytes.begin() + 18))
            return false;

        const auto before = input->calls.load();
        Read(reader, async, reader.Size(), {}, nullptr);
        if (!Fails([&] { Read(reader, async, 0, partial, nullptr, 0); },
                   milvus::UnexpectedError))
            return false;
        if (input->calls != before)
            return false;
        if (!Fails([&] { Read(reader, async, 199999, partial, nullptr); },
                   milvus::DataFormatBroken) ||
            !Fails([&] { Read(reader, async, UINT64_MAX, {}, nullptr); },
                   milvus::DataFormatBroken) ||
            input->calls != before)
            return false;

        input.reset();
        if (lifetime.expired())
            return false;
        Read(reader, async, 0, partial, nullptr);
    }
    return lifetime.expired();
}

bool
CheckFailures(bool async) {
    auto input = std::make_shared<AsyncInput>(64);
    input->require_async = async;
    if (!Fails(
            [&] {
                EntryReader bad({nullptr, 0, 1, 0});
            },
            milvus::UnexpectedError) ||
        !Fails(
            [&] {
                EntryReader bad({input, UINT64_MAX, 1, 0});
            },
            milvus::DataFormatBroken) ||
        !Fails(
            [&] {
                EntryReader bad({input, 63, 2, 0});
            },
            milvus::DataFormatBroken))
        return false;

    EntryReader reader({input, 0, 64, 0});
    std::array<uint8_t, 16> output{};
    input->chunk = 0;
    if (!Fails([&] { Read(reader, async, 0, output, nullptr); },
               milvus::FileReadFailed))
        return false;

    input->chunk = 3;
    input->fail = true;
    if (!Fails([&] { Read(reader, async, 0, output, nullptr); },
               milvus::InsufficientResource))
        return false;

    input->fail = false;
    input->overreport = true;
    if (!Fails([&] { Read(reader, async, 0, output, nullptr); },
               milvus::UnexpectedError))
        return false;

    input->overreport = false;
    folly::CancellationSource source;
    milvus::OpContext context(source.getToken());
    input->on_read = [&] { source.requestCancellation(); };
    const auto before = input->calls.load();
    if (!Fails([&] { Read(reader, async, 0, output, &context); },
               milvus::FollyCancel) ||
        input->calls != before + 1)
        return false;
    if (!Fails([&] { Read(reader, async, 0, output, &context); },
               milvus::FollyCancel) ||
        input->calls != before + 1)
        return false;

    input->on_read = {};
    Read(reader, async, 0, output, nullptr);
    return std::equal(output.begin(), output.end(), input->bytes.begin());
}

// A manually completed source proves waiting releases the sole executor thread.
class PendingInput : public AsyncInput {
 public:
    PendingInput() : AsyncInput(64) {
        require_async = true;
    }

    folly::Promise<size_t> completion;
    void* destination = nullptr;
    size_t offset = 0, requested = 0;

    folly::SemiFuture<size_t>
    ReadAtAsync(void* output, size_t begin, size_t size) override {
        destination = output;
        offset = begin;
        requested = size;
        return completion.getSemiFuture();
    }

    void
    Complete(bool fail) {
        if (fail)
            completion.setException(milvus::SegcoreError(
                milvus::InsufficientResource, "pending read failed"));
        else
            completion.setValue(Input::ReadAt(destination, offset, requested));
    }
};

bool
CheckAsyncSuspension(bool cancel, bool fail, bool with_context) {
    auto input = std::make_shared<PendingInput>();
    EntryReader reader({input, 3, 32, 0});
    std::array<uint8_t, 16> output{};
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    folly::ManualExecutor executor;
    auto read =
        folly::coro::co_withCancellation(
            cancellation.getToken(),
            reader.ReadAtAsync(2, output, with_context ? &context : nullptr))
            .semi()
            .via(&executor);
    executor.drain();

    bool independent_task = false;
    executor.add([&] { independent_task = true; });
    executor.drain();
    bool passed = independent_task && !read.isReady() &&
                  input->destination == output.data() && input->offset == 5;
    if (cancel) {
        cancellation.requestCancellation();
        executor.drain();
        passed = !read.isReady() && passed;
    }

    input->Complete(fail);
    executor.drain();
    passed = read.isReady() && passed;
    if (fail || cancel)
        return Fails(
                   [&] { std::move(read).get(); },
                   fail ? milvus::InsufficientResource : milvus::FollyCancel) &&
               passed;
    std::move(read).get();
    return passed &&
           std::equal(output.begin(), output.end(), input->bytes.begin() + 5);
}

bool
CheckUnsupportedAsync() {
    auto input = std::make_shared<Input>(16);
    EntryReader reader({input, 0, 16, 0});
    std::array<uint8_t, 4> output{};
    return Fails([&] { Read(reader, true, 0, output, nullptr); },
                 milvus::Unsupported) &&
           input->calls == 0;
}

bool
CheckIntegrity() {
    auto input = std::make_shared<Input>(9);
    const std::array<uint8_t, 9> reference{
        '1', '2', '3', '4', '5', '6', '7', '8', '9'};

    // Standard CRC-32C check value; independent of the implementation used to verify it.
    EntryReader reader({input, 0, 9, 0xe3069283});
    reader.Verify(reference);

    auto corrupted = reference;
    corrupted[4] ^= 1;
    if (!Fails([&] { reader.Verify(corrupted); }, milvus::DataFormatBroken) ||
        !Fails([&] { reader.Verify(std::span(reference).first(8)); },
               milvus::DataFormatBroken))
        return false;

    EntryReader empty({input, 9, 0, 0});
    empty.Verify({});
    EntryReader wrong({input, 9, 0, 1});
    return Fails([&] { wrong.Verify({}); }, milvus::DataFormatBroken);
}

bool
CheckLocalFile() {
    std::array<char, 40> name{};
    const std::string pattern = "/tmp/avocet-entry-reader-XXXXXX";
    std::copy(pattern.begin(), pattern.end(), name.begin());
    const int fd = mkstemp(name.data());
    if (fd < 0)
        return false;

    struct Cleanup {
        const char* path;

        ~Cleanup() {
            unlink(path);
        }
    } cleanup{name.data()};

    const std::array<uint8_t, 16> bytes{
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
    const auto written = write(fd, bytes.data(), bytes.size());
    const int closed = close(fd);
    if (written != bytes.size() || closed != 0)
        return false;

    auto stream = std::make_shared<milvus::LocalInputStream>(name.data());
    EntryReader reader({stream, 3, 9, 0});
    const auto run = [&reader] {
        std::array<uint8_t, 5> output{};
        for (size_t i = 0; i < 100; ++i) {
            reader.ReadAt(2, output, nullptr);
            if (output != std::array<uint8_t, 5>{5, 6, 7, 8, 9})
                return false;
        }
        return true;
    };
    auto first = std::async(std::launch::async, run);
    auto second = std::async(std::launch::async, run);
    return first.get() && second.get();
}
}  // namespace

TEST(AvocetEntryReader, Contracts) {
    bool passed = true;
    for (bool async : {false, true}) {
        passed = CheckReadsAndOwnership(async) && passed;
        passed = CheckFailures(async) && passed;
    }
    for (bool cancel : {false, true})
        for (bool fail : {false, true})
            for (bool with_context : {false, true})
                passed =
                    CheckAsyncSuspension(cancel, fail, with_context) && passed;
    passed = CheckUnsupportedAsync() && passed;
    passed = CheckIntegrity() && passed;
    passed = CheckLocalFile() && passed;
    if (!passed)
        std::cerr << "entry reader contract failed\n";
    ASSERT_TRUE((passed));
}
