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

#include <cstdint>
#include <iterator>
#include <limits>
#include <set>
#include <unordered_map>
#include <utility>

namespace milvus::exec {

// A group's best value occurs in one segment. An excluded key already has
// k distinct keys ahead of it there, and their global extrema can only improve.
// Never use this argument for additive aggregates or the opposite direction.
class ExtremaTopK {
    using Entry = std::pair<double, int64_t>;
    using Ranking = std::set<Entry>;

 public:
    ExtremaTopK(size_t limit, bool maximum) : limit_(limit), maximum_(maximum) {
    }
    ExtremaTopK(const ExtremaTopK&) = delete;
    ExtremaTopK&
    operator=(const ExtremaTopK&) = delete;

    // Coalesce adjacent copies of the same parent before touching the tree.
    template <typename T>
    void
    AddBatch(const int64_t* keys, const T* values, size_t count) {
        // Match grouped MAX/MIN even when every value for a key is NaN.
        const T initial = maximum_ ? std::numeric_limits<T>::lowest()
                                   : std::numeric_limits<T>::max();
        for (size_t i = 0; i < count;) {
            const auto key = keys[i];
            T best = initial;
            do {
                const T value = values[i++];
                if (maximum_ ? value > best : value < best) {
                    best = value;
                }
            } while (i < count && keys[i] == key);
            Offer(key, maximum_ ? -best : best);
        }
    }

    size_t
    Size() const {
        return ranking_.size();
    }

    template <typename Emit>
    void
    ForEach(Emit emit) const {
        for (auto [rank, key] : ranking_) {
            emit(key, maximum_ ? -rank : rank);
        }
    }

 private:
    void
    Offer(int64_t key, double rank) {
        const Entry candidate{rank, key};
        if (limit_ == 0 ||
            (ranking_.size() == limit_ && !(candidate < *ranking_.rbegin()))) {
            return;
        }
        auto prev = by_key_.find(key);
        if (prev != by_key_.end()) {
            if (!(candidate < *prev->second)) {
                return;
            }
            ranking_.erase(prev->second);
        }
        by_key_[key] = ranking_.insert(candidate).first;
        if (ranking_.size() > limit_) {
            const auto worst = std::prev(ranking_.end());
            by_key_.erase(worst->second);
            ranking_.erase(worst);
        }
    }

    const size_t limit_;
    const bool maximum_;
    Ranking ranking_;
    std::unordered_map<int64_t, Ranking::iterator> by_key_;
};

}  // namespace milvus::exec
