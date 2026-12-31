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

#include <gtest/gtest.h>

#include <array>
#include <string>
#include <vector>

#include "index/TextMatchIndex.h"
#include "index/Utils.h"

namespace milvus {

TEST(TextMatch, CandidateBitmapAndOffsetsKeepSnapshotUntilFullFallback) {
    constexpr int32_t count = 512;
    constexpr int32_t visible = count + 1;
    index::TextMatchIndex idx(
        60000, "snapshot", "milvus_tokenizer", "{}", false);
    idx.CreateReader(milvus::index::SetBitsetGrowing);
    std::vector<std::string> docs(count, "new york");
    std::array<bool, count> valid;
    valid.fill(true);
    valid[64] = false;
    docs[64].clear();
    docs[65] = "new jersey";
    idx.AddTextsGrowing(count, docs.data(), valid.data(), 0);
    idx.Commit();
    idx.Reload();

    using Kind = index::TextQueryKind;
    index::TextMatchQuery phrase(Kind::Phrase, "new york", 0);
    // The input is a non-word-aligned slice. Only selected slots should
    // report NULL, including those just beyond the published prefix.
    TargetBitmap raw(visible + 3, false);
    for (int32_t i : {63, 64, 65, count}) {
        raw.set(i + 3);
    }
    index::TextMatchInput selected{visible, visible};
    selected.mask = raw.view(3, visible);
    auto partial = idx.Match(phrase, selected);
    ASSERT_TRUE(partial.has_value());
    EXPECT_EQ(partial->covered, count);
    EXPECT_EQ(partial->hits.count(), 1);
    EXPECT_TRUE(partial->hits[63]);
    EXPECT_FALSE(partial->valid[64]);
    EXPECT_FALSE(partial->valid[count]);
    EXPECT_EQ(partial->valid.count(), visible - 2);

    // Trigger a new searcher between two batches of the same expression.
    const std::string extra = "new york";
    idx.AddTextsGrowing(1, &extra, nullptr, count);
    idx.Commit();
    idx.Reload();
    const std::array<int32_t, 6> ids{65, 63, 64, 63, count, 1};
    index::TextMatchInput scattered{visible, visible};
    scattered.offsets = ids;
    auto found = idx.Match(phrase, scattered);
    ASSERT_TRUE(found.has_value());
    EXPECT_EQ(found->covered, count);
    EXPECT_EQ(found->hits.count(), 3);
    EXPECT_TRUE(found->hits[1]);
    EXPECT_TRUE(found->hits[3]);
    EXPECT_TRUE(found->hits[5]);
    EXPECT_FALSE(found->valid[2]);
    EXPECT_FALSE(found->valid[4]);

    TargetBitmap dense(visible, true);
    selected.mask = dense.view();
    EXPECT_FALSE(idx.Match(phrase, selected).has_value());
    auto full = idx.Match(phrase, {visible, visible});
    ASSERT_TRUE(full.has_value());
    EXPECT_EQ(full->covered, count);
    EXPECT_EQ(full->hits.count(), count - 2);
    EXPECT_FALSE(full->hits[count]);
    EXPECT_FALSE(full->valid[count]);
    index::TextMatchQuery fresh(Kind::Match, "new york", 2);
    auto latest = idx.Match(fresh, {visible, visible});
    ASSERT_TRUE(latest.has_value());
    EXPECT_EQ(latest->covered, visible);
    EXPECT_EQ(latest->hits.count(), count - 1);
    EXPECT_TRUE(latest->hits[count]);
    EXPECT_TRUE(latest->valid[count]);
}

TEST(TextMatch, CandidateClipsVisibleRowsAndPreservesMaskedNulls) {
    constexpr int32_t count = 257;
    index::TextMatchIndex idx(
        60000, "clipped", "milvus_tokenizer", "{}", false);
    idx.CreateReader(milvus::index::SetBitsetGrowing);
    std::vector<std::string> docs(count, "text");
    std::array<bool, count> valid;
    valid.fill(true);
    docs[63].clear();
    valid[63] = false;
    idx.AddTextsGrowing(count, docs.data(), valid.data(), 0);
    idx.Commit();
    idx.Reload();
    index::TextMatchQuery query(index::TextQueryKind::Match, "text", 1);
    TargetBitmap mask(10, false);
    mask.set(0);
    mask.set(4);
    mask.set(7);
    index::TextMatchInput input{65, 70};
    input.start = 60;
    input.mask = mask.view();
    auto part = idx.Match(query, input);
    ASSERT_TRUE(part.has_value());
    EXPECT_EQ(part->hits.count(), 2);
    EXPECT_TRUE(part->hits[0]);
    EXPECT_TRUE(part->hits[4]);
    EXPECT_TRUE(part->valid[3]);
    EXPECT_FALSE(part->valid[7]);
    EXPECT_TRUE(part->valid[9]);
    auto full = idx.Match(query, {65, 70});
    ASSERT_TRUE(full.has_value());
    EXPECT_EQ(full->hits.size(), 70);
    EXPECT_EQ(full->hits.count(), 64);
    EXPECT_EQ(full->valid.count(), 64);
    EXPECT_FALSE(full->valid[63]);
    EXPECT_FALSE(full->valid[65]);
}

}  // namespace milvus
