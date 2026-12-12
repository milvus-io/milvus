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

#pragma once

#include <algorithm>
#include <deque>
#include <list>
#include <unordered_map>
#include <utility>

namespace milvus {

// Caller serializes access. A nonempty group occupies exactly one position
// in the ring, irrespective of the number of tasks submitted by that group.
template <typename Key, typename Work>
class GroupedTaskQueue {
 public:
    void
    Push(Key key, Work work) {
        auto [it, added] = groups_.try_emplace(key);
        if (added) {
            try {
                it->second.emplace_back(std::move(work));
                ring_.push_back(key);
            } catch (...) {
                groups_.erase(it);
                throw;
            }
        } else {
            it->second.emplace_back(std::move(work));
        }
    }

    Work
    Pop() {
        if (ring_.empty()) {
            return {};
        }
        auto it = groups_.find(ring_.front());
        auto work = std::move(it->second.front());
        it->second.pop_front();
        if (it->second.empty()) {
            ring_.pop_front();
            groups_.erase(it);
        } else {
            ring_.splice(ring_.end(), ring_, ring_.begin());
        }
        return work;
    }

    bool
    Erase(const Key& key, const Work& work) {
        auto group = groups_.find(key);
        if (group == groups_.end()) {
            return false;
        }
        auto& queue = group->second;
        const auto position = std::find(queue.begin(), queue.end(), work);
        if (position == queue.end()) {
            return false;
        }
        queue.erase(position);
        if (queue.empty()) {
            ring_.remove(key);
            groups_.erase(group);
        }
        return true;
    }

 private:
    std::list<Key> ring_;
    std::unordered_map<Key, std::deque<Work>> groups_;
};

}  // namespace milvus
