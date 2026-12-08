// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <folly/CancellationToken.h>
#include <folly/ExceptionWrapper.h>
#include <folly/Try.h>
#include <folly/futures/Promise.h>
#include <chrono>
#include <exception>
#include <memory>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "Executor.h"
#include "Future.h"
#include "common/EasyAssert.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/futures/Future.h"
#include "futures/future_c_types.h"

extern "C" int
executor_get_requery_thread_num_for_test() {
    auto executor = milvus::futures::getRequeryCPUExecutor();
    return executor == nullptr ? 0 : executor->numThreads();
}

extern "C" CFuture*
future_create_test_case(int interval, int loop_cnt, int case_no) {
    auto future = milvus::futures::Future<int>::async(
        milvus::futures::getGlobalCPUExecutor(),
        milvus::futures::ExecutePriority::HIGH,
        [interval = interval, loop_cnt = loop_cnt, case_no = case_no](
            const folly::CancellationToken& token) {
            for (int i = 0; i < loop_cnt; i++) {
                if (case_no != 0) {
                    milvus::futures::throwIfCancelled(token);
                }
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(interval));
            }
            switch (case_no) {
                case 1:
                    throw std::runtime_error("case 1");
                case 2:
                    throw folly::FutureNoExecutor();
                case 3:
                    throw milvus::SegcoreError(milvus::NotImplemented,
                                               "case 3");
                case 4:
                    throw milvus::SegcoreError(milvus::FieldNotLoaded,
                                               "case 4");
            }
            return new int(case_no);
        });
    return static_cast<CFuture*>(static_cast<void*>(
        static_cast<milvus::futures::IFuture*>(future.release())));
}
