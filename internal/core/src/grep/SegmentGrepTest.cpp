// Copyright (C) 2026 Zilliz. All rights reserved.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

#include <gtest/gtest.h>
#include <future>
#include <array>
#include <atomic>
#include <chrono>
#include <folly/ScopeGuard.h>
#include <numeric>
#include <limits>
#include <nlohmann/json.hpp>
#include <filesystem>
#include <arrow/filesystem/localfs.h>
#include <arrow/c/bridge.h>
#include <arrow/c/abi.h>
#include "common/ChunkWriter.h"
#include "mmap/ChunkedColumn.h"
#include "mmap/VortexColumn.h"
#include "mmap/VortexColumnGroup.h"
#include "milvus-storage/format/vortex/vortex_writer.h"
#include "milvus-storage/properties.h"
#include "segcore/SegmentGrowingImpl.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "grep/GrepBatchReader.h"
#include "grep/GrepJson.h"
#include "grep/segment_grep_c.h"
#include "grep/SegmentGrepTestHooks.h"
#include "index/contracts/query/INgramReader.h"
#include "index/contracts/query/INullReader.h"
#include "exec/expression/ExprIndexIntegrationTestUtils.h"
#include "query/PlanImpl.h"
#include "segcore/retrieve_result_export_c.h"
#include "segcore/test_utils/TextMatchTestUtils.h"
#include "segcore/arrow_field_utils.h"
#include "segcore/default_fs.h"
#include "segcore/TextColumnCache.h"
#include "milvus-storage/lob_column/lob_column_manager.h"
#include "milvus-storage/lob_column/lob_column_writer.h"
#include "milvus-storage/lob_column/lob_reference.h"
#include "milvus-storage/packed/writer.h"
#include "common/TypesArrow.h"

// Test fixtures export their offsets through the same RecordBatch ABI.
static CStatus
ScanGrepByOffsets(void* segment,
                  const int64_t* offsets,
                  int64_t size,
                  const CGrepScanOptions* options,
                  const uint8_t* patterns,
                  uint64_t pattern_bytes,
                  const uint64_t* lengths,
                  uint32_t pattern_count,
                  ArrowSchema* out_schema,
                  ArrowArray* out_array,
                  void* cancellation_source,
                  const std::vector<int32_t>& element_counts = {},
                  std::string_view json_pointer = {}) {
    arrow::Int64Builder builder;
    auto status = builder.AppendValues(offsets, size);
    EXPECT_TRUE(status.ok());
    auto values = builder.Finish().ValueOrDie();
    auto batch = arrow::RecordBatch::Make(
        arrow::schema({arrow::field("$seg_offset", arrow::int64(), false)}),
        size,
        {values});
    if (!element_counts.empty()) {
        auto values = std::make_shared<arrow::Int32Builder>();
        arrow::ListBuilder lists(arrow::default_memory_pool(), values);
        for (auto count : element_counts) {
            EXPECT_TRUE(lists.Append().ok());
            for (int32_t i = 0; i < count; ++i)
                EXPECT_TRUE(values->Append(i).ok());
        }
        batch =
            batch
                ->AddColumn(
                    0,
                    arrow::field(milvus::segcore::kQueryElementIndicesFieldName,
                                 arrow::list(arrow::int32())),
                    lists.Finish().ValueOrDie())
                .ValueOrDie();
    }
    ArrowSchema schema{};
    ArrowArray array{};
    EXPECT_TRUE(arrow::ExportRecordBatch(*batch, &array, &schema).ok());
    const CGrepScanRequest request{
        *options,
        patterns,
        pattern_bytes,
        lengths,
        pattern_count,
        reinterpret_cast<const uint8_t*>(json_pointer.data()),
        json_pointer.size()};
    auto result = ScanGrep(segment,
                           &schema,
                           &array,
                           &request,
                           out_schema,
                           out_array,
                           cancellation_source);
    if (array.release)
        array.release(&array);
    if (schema.release)
        schema.release(&schema);
    return result;
}

namespace milvus::segcore {
namespace {
// Hold the first result until the sixth read completes. A synchronous caller
// cannot finish without the test releasing the gate after its timeout.
class LookaheadLobReader final
    : public milvus_storage::lob_column::LobColumnReader {
 public:
    using Ref = milvus_storage::lob_column::EncodedRef;
    using Result = arrow::Result<std::vector<std::string>>;

    explicit LookaheadLobReader(std::shared_ptr<LobColumnReader> reader)
        : reader_(std::move(reader)) {
    }

    folly::SemiFuture<Result>
    ReadBatchAsync(const std::vector<Ref>& refs) override {
        const auto call = calls++;
        for (const auto& ref : refs) {
            rows.push_back(
                milvus_storage::lob_column::DecodeLOBReference(ref.data)
                    .row_offset);
        }
        return reader_->ReadBatchAsync(refs).deferValue(
            [this, call](Result result) -> folly::SemiFuture<Result> {
                if (call == release_on_call) {
                    sixth_completed = true;
                    if (cancel)
                        cancel->requestCancellation();
                    Release();
                }
                if (call == 0) {
                    return gate_.getSemiFuture().deferValue(
                        [result = std::move(result)](folly::Unit) mutable {
                            return std::move(result);
                        });
                }
                return folly::makeSemiFuture(std::move(result));
            });
    }

    void
    Release() {
        if (!released_.exchange(true))
            gate_.setValue(folly::unit);
    }

    arrow::Result<std::vector<uint8_t>>
    ReadData(const uint8_t* ref, size_t size) override {
        return reader_->ReadData(ref, size);
    }
    arrow::Result<std::vector<std::vector<uint8_t>>>
    ReadBatchData(const std::vector<Ref>& refs) override {
        return reader_->ReadBatchData(refs);
    }
    arrow::Result<std::shared_ptr<arrow::BinaryArray>>
    ReadArrowArray(const std::shared_ptr<arrow::BinaryArray>& refs) override {
        return reader_->ReadArrowArray(refs);
    }
    arrow::Result<std::vector<std::vector<uint8_t>>>
    TakeData(const std::string& file,
             const std::vector<int32_t>& offsets) override {
        return reader_->TakeData(file, offsets);
    }
    arrow::Status
    Close() override {
        return reader_->Close();
    }
    bool
    IsClosed() const override {
        return reader_->IsClosed();
    }
    void
    ClearCache() override {
        reader_->ClearCache();
    }

    size_t calls = 0;
    size_t release_on_call = 5;
    std::vector<int32_t> rows;
    std::atomic<bool> sixth_completed{false};
    folly::CancellationSource* cancel = nullptr;

 private:
    std::shared_ptr<LobColumnReader> reader_;
    folly::Promise<folly::Unit> gate_;
    std::atomic<bool> released_{false};
};

struct NgramProbe {
    int queries = 0;
    std::vector<int64_t> input_rows;
    bool short_coverage = false;
    bool element_domain = false;
    bool fail = false;
    folly::CancellationSource* cancel = nullptr;
};

// Observe the production reader through the real segment inventory/cache path.
class ObservedNgramReader final : public index::IIndexReaderBase,
                                  public index::INgramReader,
                                  public index::INullReader {
 public:
    ObservedNgramReader(index::IIndexReaderBasePtr reader,
                        std::shared_ptr<NgramProbe> probe)
        : reader_(std::move(reader)), probe_(std::move(probe)) {
    }
    index::ReaderCaps
    Caps() const override {
        return reader_->Caps();
    }
    index::Domain
    CoordDomain() const override {
        return probe_->element_domain ? index::Domain::Element
                                      : reader_->CoordDomain();
    }
    int64_t
    Count() const override {
        return reader_->Count() - probe_->short_coverage;
    }
    DataType
    ValueType() const override {
        return reader_->ValueType();
    }
    bool
    CanHandleConditionTree(
        const RegexLiteralCondition& condition) const override {
        return Ngram().CanHandleConditionTree(condition);
    }
    void
    ConditionTreeCandidates(const RegexLiteralCondition& condition,
                            TargetBitmap& candidates) const override {
        ++probe_->queries;
        probe_->input_rows.clear();
        for (size_t i = 0; i < candidates.size(); ++i) {
            if (candidates[i])
                probe_->input_rows.push_back(i);
        }
        if (probe_->fail) {
            ThrowInfo(DataFormatBroken, "injected Grep posting failure");
        }
        Ngram().ConditionTreeCandidates(condition, candidates);
        if (probe_->cancel)
            probe_->cancel->requestCancellation();
    }
    bool
    CanHandle(std::string_view literal, index::PatternOp op) const override {
        return Ngram().CanHandle(literal, op);
    }
    bool
    CandidatesAreExact(std::string_view literal,
                       index::PatternOp op) const override {
        return Ngram().CandidatesAreExact(literal, op);
    }
    void
    Candidates(std::string_view literal,
               index::PatternOp op,
               TargetBitmap& candidates) const override {
        Ngram().Candidates(literal, op, candidates);
    }
    TargetBitmap
    IsNull() const override {
        return dynamic_cast<const index::INullReader&>(*reader_).IsNull();
    }
    TargetBitmap
    IsNotNull() const override {
        return dynamic_cast<const index::INullReader&>(*reader_).IsNotNull();
    }

 private:
    const index::INgramReader&
    Ngram() const {
        return dynamic_cast<const index::INgramReader&>(*reader_);
    }
    index::IIndexReaderBasePtr reader_;
    std::shared_ptr<NgramProbe> probe_;
};

class GrepScanFixture {
 protected:
    SchemaPtr schema;
    SegcoreConfig config;
    std::shared_ptr<storage::LocalDirectory> binlogs;
    std::shared_ptr<storage::LocalDirectory> lob_files;
    std::unique_ptr<SegmentInternalInterface> segment;
    CGrepScanOptions options{};
    std::vector<int32_t> element_counts;
    void
    LoadLegacySegment(const SchemaPtr& old_schema,
                      std::unique_ptr<SegmentSealed> legacy = nullptr) {
        auto directory = storage::LocalDirectory::CreateOwned(
            TestLocalPath, "grep-legacy-v2-XXXXXX", "Grep legacy V2 test");
        const auto path = directory->Path() + "/0/0";
        auto fs = GetDefaultArrowFileSystem();
        ASSERT_TRUE(fs->CreateDir(directory->Path() + "/0").ok());
        auto arrow_schema = old_schema->ConvertToArrowSchema();
        std::vector<std::shared_ptr<arrow::Array>> arrays;
        std::vector<int> group;
        for (int i = 0; i < arrow_schema->num_fields(); ++i) {
            arrow::Int64Builder builder;
            ASSERT_TRUE(builder.AppendValues({0, 1, 2, 3}).ok());
            arrays.push_back(builder.Finish().ValueOrDie());
            group.push_back(i);
        }
        std::vector<std::string> paths{path};
        std::vector<std::vector<int>> groups{group};
        milvus_storage::StorageConfig storage_config;
        auto writer = milvus_storage::PackedRecordBatchWriter::Make(
            fs,
            paths,
            arrow_schema,
            storage_config,
            groups,
            16 * 1024 * 1024,
            ::parquet::default_writer_properties());
        ASSERT_TRUE(writer.ok()) << writer.status();
        ASSERT_TRUE(
            writer.ValueOrDie()
                ->Write(arrow::RecordBatch::Make(arrow_schema, 4, arrays))
                .ok());
        ASSERT_TRUE(writer.ValueOrDie()->Close().ok());
        LoadFieldDataInfo info;
        info.storage_version = 2;
        info.field_infos.emplace(
            0, FieldBinlogInfo{0, 4, {4}, {96}, false, "", {path}});
        segment.reset();
        binlogs = std::move(directory);
        segment = legacy ? std::move(legacy)
                         : CreateSealedSegment(old_schema, empty_index_meta);
        segment->LoadFieldData(info);
    }
    std::shared_ptr<arrow::RecordBatch>
    Scan(const std::vector<int64_t>& offsets,
         const std::string& pattern = "timeout",
         int expected = Success,
         folly::CancellationSource* cancel = nullptr,
         const std::vector<std::string>& expected_messages = {},
         std::string_view json_pointer = {}) {
        ArrowSchema schema{};
        ArrowArray array{};
        uint64_t length = pattern.size();
        auto status =
            ScanGrepByOffsets(segment.get(),
                              offsets.data(),
                              offsets.size(),
                              &options,
                              reinterpret_cast<const uint8_t*>(pattern.data()),
                              pattern.size(),
                              &length,
                              1,
                              &schema,
                              &array,
                              cancel,
                              element_counts,
                              json_pointer);
        EXPECT_EQ(status.error_code, expected) << status.error_msg;
        if (status.error_code != Success) {
            for (const auto& message : expected_messages) {
                EXPECT_NE(std::string(status.error_msg).find(message),
                          std::string::npos)
                    << status.error_msg;
            }
            free(const_cast<char*>(status.error_msg));
            EXPECT_EQ(schema.release, nullptr);
            EXPECT_EQ(array.release, nullptr);
            return nullptr;
        }
        auto imported = arrow::ImportRecordBatch(&array, &schema);
        EXPECT_TRUE(imported.ok()) << imported.status();
        return imported.ok() ? imported.ValueOrDie() : nullptr;
    }
};

class GrepScanTest
    : public ::testing::TestWithParam<std::tuple<bool, DataType>>,
      public GrepScanFixture {
 protected:
    void
    SetUp() override {
        InitSchema(false);
    }
    void
    InitSchema(bool enable_match) {
        schema = std::make_shared<Schema>();
        schema->AddField(FieldMeta(FieldName("pk"),
                                   FieldId(100),
                                   DataType::INT64,
                                   false,
                                   std::nullopt));
        schema->set_primary_field_id(FieldId(100));
        std::map<std::string, std::string> params;
        schema->AddField(FieldMeta(FieldName("text"),
                                   FieldId(101),
                                   std::get<1>(GetParam()),
                                   65536,
                                   true,
                                   enable_match,
                                   enable_match,
                                   params,
                                   std::nullopt));
        config = SegcoreConfig::default_config();
        config.set_chunk_rows(64);
        options.field_id = 101;
        options.limit = 2;
        options.batch_size = 128;

        options.max_regex_bytes = 1048576;
        options.max_dfa_cache_bytes = 1048576;
        options.max_result_bytes = 1048576;
        Load({"no match", "timeout", "timeout", "超时 timeout", "", "\n"},
             {true, false, true, true, true, true});
    }
    void
    Load(const std::vector<std::string>& texts,
         const std::vector<bool>& valid,
         const std::vector<int64_t>& sealed_chunk_rows = {},
         bool encode_text = true) {
        segment.reset();
        auto data = text_test::DataGen(schema, texts.size());
        binlogs = data.binlogs;
        auto* field = data.raw_->mutable_fields_data(1);
        for (size_t i = 0; i < texts.size(); ++i) {
            std::string value = texts[i];
            if (encode_text && !std::get<0>(GetParam()) &&
                std::get<1>(GetParam()) == DataType::TEXT) {
                auto encoded =
                    milvus_storage::lob_column::EncodeInlineText(value);
                value.assign(reinterpret_cast<const char*>(encoded.data()),
                             encoded.size());
            }
            field->mutable_scalars()->mutable_string_data()->set_data(i, value);
            MutableFieldDataRowValidData(field)->Set(i, valid[i]);
        }
        if (std::get<0>(GetParam())) {
            auto growing =
                CreateGrowingSegment(schema, empty_index_meta, 0, config);
            auto offset = growing->PreInsert(texts.size());
            growing->Insert(offset,
                            texts.size(),
                            data.row_ids_.data(),
                            data.timestamps_.data(),
                            data.owner);
            segment = std::move(growing);
        } else {
            if (sealed_chunk_rows.empty()) {
                segment =
                    text_test::CreateSealedWithFieldDataLoaded(schema, data);
            } else {
                auto manager = storage::CreateChunkManager(
                    text_test::get_default_local_storage_config());
                auto info =
                    text_test::PrepareInsertBinlog(1, 2, 3, data, manager);
                info.field_infos.erase(101);
                std::vector<FieldDataPtr> batches;
                int64_t begin = 0;
                const auto& stored = field->scalars().string_data().data();
                for (auto count : sealed_chunk_rows) {
                    ASSERT_LE(begin + count, texts.size());
                    auto native = storage::CreateFieldData(
                        std::get<1>(GetParam()), DataType::NONE, true);
                    std::vector<std::string> values(
                        stored.begin() + begin, stored.begin() + begin + count);
                    std::vector<uint8_t> bitmap((count + 7) / 8, 0);
                    for (int64_t i = 0; i < count; ++i) {
                        if (valid[begin + i])
                            bitmap[i / 8] |= uint8_t{1} << (i % 8);
                    }
                    native->FillFieldData(
                        values.data(), bitmap.data(), count, 0);
                    batches.push_back(std::move(native));
                    begin += count;
                }
                ASSERT_EQ(begin, texts.size());
                text_test::AddBinlog(
                    info, binlogs->Path(), 101, batches, manager);
                auto sealed = CreateSealedSegment(schema, empty_index_meta);
                sealed->LoadFieldData(info);
                segment = std::move(sealed);
                ASSERT_EQ(segment->num_chunk_data(FieldId(101)),
                          sealed_chunk_rows.size());
            }
            if (std::get<1>(GetParam()) == DataType::TEXT) {
                dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get())
                    ->SetTextLobPathForTesting(FieldId(101),
                                               binlogs->Path() + "/lobs");
            }
        }
    }
    void
    LoadLobText(const std::vector<std::string>& texts,
                const std::vector<bool>& valid) {
        using namespace milvus_storage::lob_column;
        auto directory = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "grep-probe-lob-XXXXXX",
            "Grep probe LOB test");
        LobColumnConfig lob;
        lob.lob_base_path = directory->Path() + "/lobs";
        lob.field_id = 101;
        lob.inline_threshold = 32;
        auto manager = LobColumnManager::Create(
            std::make_shared<arrow::fs::LocalFileSystem>(), lob);
        ASSERT_TRUE(manager.ok()) << manager.status();
        auto writer = manager.ValueOrDie()->CreateWriter();
        ASSERT_TRUE(writer.ok()) << writer.status();
        auto encoded = writer.ValueOrDie()->WriteBatch(texts);
        ASSERT_TRUE(encoded.ok()) << encoded.status();
        auto files = writer.ValueOrDie()->Close();
        ASSERT_TRUE(files.ok()) << files.status();
        std::vector<std::string> stored;
        for (const auto& value : encoded.ValueOrDie()) {
            stored.emplace_back(reinterpret_cast<const char*>(value.data()),
                                value.size());
        }
        Load(stored, valid, {}, false);
        dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get())
            ->SetTextLobPathForTesting(FieldId(101), lob.lob_base_path);
        lob_files = std::move(directory);
    }

    void
    AttachTextIndex(const std::vector<std::string>& texts) {
        const auto type = std::get<1>(GetParam());
        auto field = std::make_shared<FieldData<std::string>>(type, false);
        field->FillFieldData(texts.data(), texts.size());
        auto opened = test::expr_index::BuildIndex(
            FieldId(101),
            type,
            "INVERTED",
            {field},
            Config{{"is_text_match", true}, {"analyzer_params", "{}"}});
        test::expr_index::InstallIndex(
            *dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get()),
            FieldId(101),
            type,
            std::move(opened));
    }
    std::shared_ptr<NgramProbe>
    AttachNgram(const std::vector<std::string>& texts,
                const std::vector<bool>& valid,
                bool mmap = false) {
        std::vector<uint8_t> bitmap((texts.size() + 7) / 8, 0);
        for (size_t i = 0; i < valid.size(); ++i) {
            if (valid[i])
                bitmap[i / 8] |= uint8_t{1} << (i % 8);
        }
        const auto type = std::get<1>(GetParam());
        auto field = std::make_shared<FieldData<std::string>>(type, true);
        static_cast<FieldDataBase&>(*field).FillFieldData(
            texts.data(), bitmap.data(), texts.size(), 0);
        auto opened = test::expr_index::BuildIndex(
            FieldId(101),
            type,
            "NGRAM",
            {field},
            Config{{"min_gram", 3}, {"max_gram", 4}},
            DataType::NONE,
            false,
            mmap);
        auto probe = std::make_shared<NgramProbe>();
        test::expr_index::DecorateIndex(
            opened, [probe](index::IIndexReaderBasePtr reader) {
                return std::make_unique<ObservedNgramReader>(std::move(reader),
                                                             probe);
            });
        test::expr_index::InstallIndex(
            *dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get()),
            FieldId(101),
            type,
            std::move(opened));
        return probe;
    }
};
INSTANTIATE_TEST_SUITE_P(SealedAndGrowing,
                         GrepScanTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Values(DataType::VARCHAR,
                                                              DataType::TEXT)));

TEST_P(GrepScanTest, InvertedIndexConditionsAndGrowingFallback) {
    InitSchema(true);
    const std::vector<std::string> texts{"foobar",
                                         "foo",
                                         "foo bar",
                                         "foo middle bar",
                                         "bar",
                                         "foo :: bar",
                                         "::",
                                         "ordinary"};
    const std::vector<bool> valid(texts.size(), true);
    Load(texts, valid);
    const bool growing = std::get<0>(GetParam());
    if (!growing)
        AttachTextIndex(texts);
    options.limit = 100;
    options.use_inverted_index = 1;
    const std::vector<int64_t> offsets{0, 1, 2, 3, 4, 5, 6, 7};
    for (const auto& [pattern, sealed_expected, scan_expected] :
         std::vector<std::tuple<std::string,
                                std::vector<int64_t>,
                                std::vector<int64_t>>>{
             {"foo", {1, 2, 3, 5}, {0, 1, 2, 3, 5}},
             {"foo bar", {2}, {2}},
             {"foo.*bar", {2, 3, 5}, {0, 2, 3, 5}},
             {"foo|bar", {1, 2, 3, 4, 5}, {0, 1, 2, 3, 4, 5}},
             {"foo.*::.*bar", {5}, {5}},
             {"::", {5, 6}, {5, 6}},
             {"foo|::", {0, 1, 2, 3, 5, 6}, {0, 1, 2, 3, 5, 6}}}) {
        SCOPED_TRACE(pattern);
        auto result = Scan(offsets, pattern);
        ASSERT_NE(result, nullptr);
        auto positions =
            std::static_pointer_cast<arrow::Int64Array>(result->column(0));
        const auto& expected = growing ? scan_expected : sealed_expected;
        ASSERT_EQ(positions->length(), expected.size());
        for (size_t i = 0; i < expected.size(); ++i)
            EXPECT_EQ(positions->Value(i), expected[i]);
    }
    options.use_inverted_index = 0;
    EXPECT_EQ(Scan(offsets, "foo")->num_rows(), 5);
}

TEST_P(GrepScanTest, InvertedIndexTakesPrecedenceOverNgramAndNeverProbes) {
    if (std::get<0>(GetParam()))
        GTEST_SKIP() << "sealed index routing";
    InitSchema(true);
    const std::vector<std::string> texts{"foobar", "foo"};
    Load(texts, {true, true});
    auto probe = AttachNgram(texts, {true, true});
    AttachTextIndex(texts);
    options.limit = 1;
    options.use_inverted_index = 1;
    auto indexed = Scan({0, 1}, "foo");
    ASSERT_EQ(indexed->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(indexed->column(0))
                  ->Value(0),
              1);
    EXPECT_EQ(probe->queries, 0);
    options.use_inverted_index = 0;
    auto raw = Scan({0, 1}, "foo");
    ASSERT_EQ(raw->num_rows(), 1);
    EXPECT_EQ(
        std::static_pointer_cast<arrow::Int64Array>(raw->column(0))->Value(0),
        0);
    if (std::get<1>(GetParam()) == DataType::TEXT)
        EXPECT_EQ(probe->queries, 1);
}

// The threshold counts matcher inputs, not candidate rows or selected elements.
// A large match quota keeps the first three rows in one matching group, which
// may overshoot the soft threshold before it is checked again.
TEST_P(GrepScanTest, SoftScanThresholdAllowsBatchOvershoot) {
    Load({"miss", "miss", "timeout", "timeout", "timeout"},
         {true, true, true, true, true});
    options.limit = 100;
    options.batch_size = 3;
    options.max_scan_rows = 1;
    element_counts = {1, 1, 5, 1, 1};
    auto result = Scan({0, 1, 2, 3, 4});
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(result->column(0))
                  ->Value(0),
              2);
    options.max_scan_rows = 0;
    auto unlimited = Scan({0, 1, 2, 3, 4});
    ASSERT_EQ(unlimited->num_rows(), 3);
}

TEST_P(GrepScanTest, SoftScanThresholdSkipsNulls) {
    Load({"timeout", "miss", "timeout"}, {false, true, true});
    options.limit = 100;
    options.batch_size = 1;
    options.max_scan_rows = 1;
    auto result = Scan({0, 1, 2});
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->num_rows(), 0);
    auto exhausted = Scan({0, 1});
    ASSERT_NE(exhausted, nullptr);
    EXPECT_EQ(exhausted->num_rows(), 0);
    auto after_null = Scan({0, 2, 1});
    ASSERT_NE(after_null, nullptr);
    ASSERT_EQ(after_null->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(after_null->column(0))
                  ->Value(0),
              1);
    options.limit = 1;
    auto satisfied = Scan({2, 1});
    EXPECT_EQ(satisfied->num_rows(), 1);
}

TEST_P(GrepScanTest, SoftScanThresholdStopsBetweenBorrowedTakeBatches) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR uses physically bounded Take batches";
    Load({"miss", "miss", "timeout"}, {true, true, true}, {2, 1});
    options.limit = 100;
    options.batch_size = 3;
    options.max_scan_rows = 1;
    // The first Take batch may overshoot the soft limit, but the match is
    // in the second batch of the same configured window.
    EXPECT_EQ(Scan({0, 1, 2})->num_rows(), 0);
    options.max_scan_rows = 0;
    EXPECT_EQ(Scan({0, 1, 2})->num_rows(), 1);
}

TEST_P(GrepScanTest, SoftScanThresholdCountsAfterNgramAndAcrossProbe) {
    if (std::get<0>(GetParam()))
        GTEST_SKIP() << "sealed NGRAM routes";
    std::vector<std::string> texts(2048, "ordinary");
    texts[1500] = "timeout";
    texts[1800] = "timeout";
    std::vector<bool> valid(texts.size(), true);
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    Load(texts, valid);
    auto probe = AttachNgram(texts, valid);
    options.limit = 2;
    // Both VARCHAR (after Probe) and TEXT pack materialized NGRAM candidates
    // across input windows, so batch_size=1 isolates {1500} and {1800}.
    options.batch_size = 1;
    // VARCHAR probes 32 rows before indexing. TEXT indexes immediately.
    options.max_scan_rows =
        std::get<1>(GetParam()) == DataType::VARCHAR ? 33 : 1;
    auto result = Scan(offsets);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(result->column(0))
                  ->Value(0),
              1500);
    EXPECT_EQ(probe->queries, 1);
}

TEST_P(GrepScanTest, SoftScanThresholdAllowsPackedTextNgramGroupToOvershoot) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP()
            << "sealed TEXT packs NGRAM candidates across input windows";
    std::vector<std::string> texts(2048, "ordinary");
    texts[1500] = "timeout";
    texts[1800] = "timeout";
    std::vector<bool> valid(texts.size(), true);
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    Load(texts, valid);
    auto probe = AttachNgram(texts, valid);
    options.limit = 100;
    options.batch_size = 16;
    options.max_scan_rows = 1;
    // NGRAM packs both candidates into one matching group. The soft threshold
    // is checked between groups, so both matches survive even with a budget of 1.
    auto result = Scan(offsets);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 2);
    auto matches =
        std::static_pointer_cast<arrow::Int64Array>(result->column(0));
    EXPECT_EQ(matches->Value(0), 1500);
    EXPECT_EQ(matches->Value(1), 1800);
    EXPECT_EQ(probe->queries, 1);
}

TEST_P(GrepScanTest, SummaryModesPreserveSelectionAcrossRoutes) {
    std::vector<std::string> texts(40, "ordinary");
    texts[38] = "timeout ignored NULL";
    texts[39] = "before\ntimeout timeout\nmiss\ntimeout\n";
    std::vector<bool> valid(40, true);
    valid[38] = false;
    Load(texts, valid);
    options.before_context = options.after_context = 100;
    options.limit = 1;
    std::vector<int64_t> offsets(40);
    std::iota(offsets.begin(), offsets.end(), 0);
    for (uint32_t mode : {1u, 2u}) {
        Load(texts, valid);
        options.result_mode = mode;
        auto raw = Scan(offsets);
        ASSERT_NE(raw, nullptr);
        ASSERT_EQ(raw->num_rows(), 1);
        EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(raw->column(0))
                      ->Value(0),
                  39);
        const auto payload =
            std::static_pointer_cast<arrow::BinaryArray>(raw->column(1))
                ->GetString(0);
        EXPECT_EQ(nlohmann::json::parse(payload),
                  nlohmann::json::parse(mode == 1 ? R"({"count":2})" : "{}"));
        if (!std::get<0>(GetParam())) {
            auto probe = AttachNgram(texts, valid);
            auto indexed = Scan(offsets);
            ASSERT_NE(indexed, nullptr);
            EXPECT_TRUE(raw->Equals(*indexed));
            EXPECT_EQ(probe->queries, 1);
        }
        options.has_max_count = 1;
        options.max_count = 1;
        auto capped = Scan(offsets);
        ASSERT_NE(capped, nullptr);
        const auto limited =
            std::static_pointer_cast<arrow::BinaryArray>(capped->column(1))
                ->GetString(0);
        EXPECT_EQ(nlohmann::json::parse(limited),
                  nlohmann::json::parse(mode == 1 ? R"({"count":1})" : "{}"));
        // Reaching the cap exactly has the same count-only shape as an
        // uncapped search; no completeness metadata is exposed.
        options.max_count = 2;
        auto exact = Scan(offsets);
        ASSERT_NE(exact, nullptr);
        EXPECT_TRUE(raw->Equals(*exact));
        options.max_count = 0;
        auto empty = Scan(offsets, "[");
        ASSERT_NE(empty, nullptr);
        EXPECT_EQ(empty->num_rows(), 0);
        options.has_max_count = 0;
    }
}

TEST_P(GrepScanTest, OnlyMatchingPreservesElementQuotaAndIndexSelection) {
    std::vector<std::string> texts(42, "ordinary");
    texts[40] = "timeout timeout\ntimeout";
    texts[41] = "timeout";
    const std::vector<bool> valid(texts.size(), true);
    Load(texts, valid);
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    element_counts.assign(texts.size(), 2);
    options.limit = 2;
    options.only_matching = 1;
    options.max_columns = 1;
    auto raw = Scan(offsets);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(raw->num_rows(), 1);
    EXPECT_EQ(
        std::static_pointer_cast<arrow::Int64Array>(raw->column(0))->Value(0),
        40);
    const auto payload = [](const auto& batch) {
        return nlohmann::json::parse(
            std::static_pointer_cast<arrow::BinaryArray>(batch->column(1))
                ->GetString(0));
    };
    auto items = payload(raw)["items"];
    ASSERT_EQ(items.size(), 3);
    EXPECT_EQ(items[1]["absolute_offset"], 8);
    EXPECT_EQ(items[1]["text"], "");
    EXPECT_TRUE(items[1]["starts"].empty());
    if (!std::get<0>(GetParam())) {
        auto probe = AttachNgram(texts, valid);
        auto indexed = Scan(offsets);
        ASSERT_NE(indexed, nullptr);
        EXPECT_TRUE(raw->Equals(*indexed));
        EXPECT_EQ(probe->queries, 1);
    }
    const auto check_summary = [&](const char* expected) {
        auto result = Scan(offsets);
        ASSERT_NE(result, nullptr);
        ASSERT_EQ(result->num_rows(), 1);
        EXPECT_EQ(payload(result), nlohmann::json::parse(expected));
    };
    options.result_mode = 1;
    options.only_matching = 0;
    check_summary(R"({"count":2})");
    options.only_matching = 1;
    check_summary(R"({"count":3})");
    options.max_columns = 0;
    check_summary(R"({"count":3})");
    options.has_max_count = 1;
    options.max_count = 1;
    check_summary(R"({"count":2})");
    options.result_mode = 2;
    check_summary("{}");
}

TEST_P(GrepScanTest, ShapingBudgetsAreAppliedBeforeCopyingText) {
    if (std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "large TEXT input";
    std::string sparse(1 << 20, 'x');
    sparse.replace(500000, 7, "timeout");
    Load({sparse, "aa", std::string(8192, 'a')}, {true, true, true});
    options.max_result_bytes = 1024;
    EXPECT_EQ(Scan({0}, "timeout", InvalidParameter), nullptr);
    const auto check_item =
        [&](int64_t row, const char* pattern, const char* text) {
            auto batch = Scan({row}, pattern);
            ASSERT_NE(batch, nullptr);
            ASSERT_EQ(batch->num_rows(), 1);
            const auto items = nlohmann::json::parse(
                std::static_pointer_cast<arrow::BinaryArray>(batch->column(1))
                    ->GetString(0))["items"];
            ASSERT_EQ(items.size(), 1);
            EXPECT_EQ(items[0]["text"], text);
        };
    options.only_matching = 1;
    check_item(0, "timeout", "timeout");
    options.only_matching = 0;
    options.max_columns = 1;
    check_item(0, "timeout", "");
    check_item(2, "aa", "");
    options.only_matching = 1;
    options.batch_size = 1;
    EXPECT_EQ(Scan({1, 2}, "aa", InvalidParameter), nullptr);
}

TEST_P(GrepScanTest, InvalidOnlyMatchingIsRejectedBeforeZeroLimit) {
    options.only_matching = 2;
    for (auto present : {0u, 1u}) {
        options.has_max_count = present;
        Scan({0},
             "timeout",
             UnexpectedError,
             nullptr,
             {"invalid normalized grep options"});
    }
}

TEST_P(GrepScanTest, SummariesDoNotMaterializeLargeDetails) {
    Load({std::string(10000, 'x') + "timeout timeout\ntimeout"}, {true});
    options.max_result_bytes = 1024;
    EXPECT_EQ(Scan({0}, "timeout", InvalidParameter), nullptr);
    options.result_mode = 1;
    auto count = Scan({0});
    ASSERT_NE(count, nullptr);
    EXPECT_EQ(nlohmann::json::parse(
                  std::static_pointer_cast<arrow::BinaryArray>(count->column(1))
                      ->GetString(0)),
              nlohmann::json::parse(R"({"count":2})"));
    options.result_mode = 2;
    auto exists = Scan({0});
    ASSERT_NE(exists, nullptr);
    EXPECT_EQ(std::static_pointer_cast<arrow::BinaryArray>(exists->column(1))
                  ->GetString(0),
              "{}");
    options.max_result_bytes = 1;
    EXPECT_EQ(Scan({0}, "timeout", InvalidParameter), nullptr);
}

TEST_P(GrepScanTest, ContextPreservesRowsAndDetailsAcrossRoutes) {
    std::vector<std::string> texts(40, "unrelated");
    texts.back() = "before\ntimeout\nmid\ntimeout timeout\nafter\n";
    const std::vector<bool> valid(texts.size(), true);
    Load(texts, valid);
    options.before_context = 1;
    options.after_context = 1;
    options.has_max_count = 1;
    options.max_count = 1;
    options.limit = 1;
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    auto raw = Scan(offsets);
    ASSERT_NE(raw, nullptr);
    ASSERT_EQ(raw->num_rows(), 1);
    auto details = std::static_pointer_cast<arrow::BinaryArray>(raw->column(1));
    const auto lines = nlohmann::json::parse(details->GetString(0))["items"];
    ASSERT_EQ(lines.size(), 3);
    EXPECT_EQ(lines[0]["text"], "before\n");
    EXPECT_EQ(lines[0]["type"], "context");
    EXPECT_TRUE(lines[0]["starts"].empty());
    EXPECT_TRUE(lines[0]["ends"].empty());
    EXPECT_EQ(lines[1]["starts"], nlohmann::json::array({0}));
    EXPECT_EQ(lines[1]["absolute_offset"], 7);
    EXPECT_EQ(lines[2]["text"], "mid\n");
    EXPECT_EQ(lines[1]["type"], "match");
    EXPECT_EQ(lines[2]["type"], "context");
    EXPECT_TRUE(lines[2]["starts"].empty());
    EXPECT_TRUE(lines[2]["ends"].empty());
    if (!std::get<0>(GetParam())) {
        auto probe = AttachNgram(texts, valid);
        auto indexed = Scan(offsets);
        ASSERT_NE(indexed, nullptr);
        EXPECT_TRUE(raw->Equals(*indexed));
        EXPECT_EQ(probe->queries, 1);  // VARCHAR Probe->Index or TEXT Index.
        auto short_input = Scan({39});
        ASSERT_NE(short_input, nullptr);
        EXPECT_EQ(
            std::static_pointer_cast<arrow::BinaryArray>(short_input->column(1))
                ->GetString(0),
            details->GetString(0));
        EXPECT_EQ(probe->queries,
                  std::get<1>(GetParam()) == DataType::VARCHAR ? 1 : 2);
    }
    // A preceding NULL row must never supply context to a matching document.
    Load({"private", "timeout", "after"}, {false, true, true});
    options.before_context = options.after_context = 100;
    auto single = Scan({0, 1, 2});
    ASSERT_NE(single, nullptr);
    ASSERT_EQ(single->num_rows(), 1);
    EXPECT_EQ(
        nlohmann::json::parse(
            std::static_pointer_cast<arrow::BinaryArray>(single->column(1))
                ->GetString(0))["items"]
            .size(),
        1);
}

TEST_P(GrepScanTest, ContextAndLineLocalAnchorSpans) {
    Load({"starting\nerror error\nworking\nerror again\nfinished",
          "before\nerror"},
         {true, true});
    options.before_context = 1;
    options.after_context = 1;
    auto result = Scan({0}, "error");
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 1);
    auto details =
        std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
    EXPECT_EQ(
        details->GetString(0),
        nlohmann::json::parse(
            R"({"items":[{"type":"context","line_number":1,"text":"starting\n","absolute_offset":0,"starts":[],"ends":[]},{"type":"match","line_number":2,"starts":[0,6],"ends":[5,11],"text":"error error\n","absolute_offset":9},{"type":"context","line_number":3,"text":"working\n","absolute_offset":21,"starts":[],"ends":[]},{"type":"match","line_number":4,"starts":[0],"ends":[5],"text":"error again\n","absolute_offset":29},{"type":"context","line_number":5,"text":"finished","absolute_offset":41,"starts":[],"ends":[]}]})")
            .dump());

    // Absolute anchors use the selected line, independently of reader buffers.
    result = Scan({1}, R"(\Aerror)");
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 1);
    details = std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
    EXPECT_EQ(
        nlohmann::json::parse(details->GetString(0)),
        nlohmann::json::parse(
            R"({"items":[{"type":"context","line_number":1,"text":"before\n","absolute_offset":0,"starts":[],"ends":[]},{"type":"match","line_number":2,"starts":[0],"ends":[5],"text":"error","absolute_offset":7}]})"));
}

TEST_P(GrepScanTest, ContextBytesFailTheExistingOutputBudget) {
    Load({std::string(4096, 'x') + "\ntimeout\nafter"}, {true});
    options.max_result_bytes = 1024;
    ASSERT_NE(Scan({0}), nullptr);
    options.before_context = 1;
    EXPECT_EQ(Scan({0}, "timeout", InvalidParameter), nullptr);
    // Rust's logical result fits, but escaping context bytes exceeds the
    // separate JSON output budget in GrepResultBuilder.
    Load({std::string(300, '\x01') + "\ntimeout"}, {true});
    EXPECT_EQ(Scan({0}, "timeout", InvalidParameter), nullptr);
}

TEST_P(GrepScanTest, ElementQuotaPreservesPositionsAcrossRoutes) {
    const std::vector<std::string> texts = {"ordinary", "timeout", "timeout"};
    Load(texts, {true, true, true});
    element_counts = {20, 4, 1};
    options.limit = 4;
    auto raw = Scan({0, 1, 2});
    ASSERT_EQ(raw->num_rows(), 1);
    EXPECT_EQ(
        std::static_pointer_cast<arrow::Int64Array>(raw->column(0))->Value(0),
        1);
    if (!std::get<0>(GetParam())) {
        AttachNgram(texts, {true, true, true});
        auto indexed = Scan({0, 1, 2});
        EXPECT_TRUE(raw->Equals(*indexed));
    }
}

TEST_P(GrepScanTest, ElementQuotaAccumulatesAcrossReadBatches) {
    Load({"timeout A", "ordinary", "timeout B", "timeout C"},
         {true, true, true, true});
    element_counts = {2, 20, 3, 1};
    options.limit = 4;
    for (int64_t batch_size : {1, 2}) {
        options.batch_size = batch_size;
        auto result = Scan({0, 1, 2, 3});
        ASSERT_NE(result, nullptr);
        ASSERT_EQ(result->num_rows(), 2);
        auto positions =
            std::static_pointer_cast<arrow::Int64Array>(result->column(0));
        EXPECT_EQ(positions->Value(0), 0);
        EXPECT_EQ(positions->Value(1), 2);
        auto details =
            std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
        EXPECT_NE(std::string(details->GetView(1)).find("timeout B"),
                  std::string::npos);
    }
}

TEST_P(GrepScanTest, ElementQuotaUsesInputPositionsForRepeatedOffsets) {
    const std::vector<std::string> texts = {
        "ordinary", "timeout A", "timeout B"};
    Load(texts, {true, true, true});
    // The same physical row contributes one element and then four, according
    // to its immediate input position. Physical-row or compact indices are wrong.
    const std::vector<int64_t> offsets = {2, 0, 2, 1};
    element_counts = {1, 20, 4, 1};
    options.limit = 4;
    auto expected = Scan(offsets);
    ASSERT_NE(expected, nullptr);
    ASSERT_EQ(expected->num_rows(), 2);
    auto positions =
        std::static_pointer_cast<arrow::Int64Array>(expected->column(0));
    EXPECT_EQ(positions->Value(0), 0);
    EXPECT_EQ(positions->Value(1), 2);
    if (!std::get<0>(GetParam())) {
        AttachNgram(texts, {true, true, true});
        auto indexed = Scan(offsets);
        ASSERT_NE(indexed, nullptr);
        EXPECT_TRUE(expected->Equals(*indexed));
    }
}

TEST_P(GrepScanTest, ElementQuotaProbeSwitchesToIndex) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR Probe to Index route";
    std::vector<std::string> texts(66, "ordinary");
    texts[64] = "timeout A";
    texts[65] = "timeout B";
    std::vector<bool> valid(texts.size(), true);
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    Load(texts, valid);
    element_counts.assign(texts.size(), 1);
    element_counts[64] = 4;
    options.limit = 4;
    options.batch_size = 128;
    auto raw = Scan(offsets);
    ASSERT_NE(raw, nullptr);
    auto probe = AttachNgram(texts, valid);
    auto indexed = Scan(offsets);
    ASSERT_NE(indexed, nullptr);
    EXPECT_EQ(probe->queries, 1);
    EXPECT_EQ(probe->input_rows,
              (std::vector<int64_t>(offsets.begin() + 32, offsets.end())));
    ASSERT_EQ(indexed->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(indexed->column(0))
                  ->Value(0),
              64);
    EXPECT_TRUE(raw->Equals(*indexed));
}

TEST_P(GrepScanTest, ElementQuotaAvoidsMatchingUnreadSuffix) {
    Load({"ordinary", "timeout", std::string("timeout\xff")},
         {true, true, true});
    element_counts = {20, 4, 1};
    options.limit = 4;
    // Returning the final match would fail UTF-8 validation.
    auto result = Scan({0, 1, 2});
    ASSERT_EQ(result->num_rows(), 1);
    // With one more element requested, the same suffix must reach the matcher.
    options.limit = 5;
    EXPECT_EQ(Scan({0, 1, 2}, "timeout", DataFormatBroken), nullptr);
}

TEST_P(GrepScanTest, MaxCountIsPerRecordAndIndependentOfQueryLimit) {
    const std::vector<std::string> texts = {
        "skip\nerror error\nerror", "error", "error\nerror", ""};
    const std::vector<bool> valid = {true, false, true, true};
    for (bool indexed : {false, true}) {
        if (indexed && std::get<0>(GetParam()))
            continue;
        Load(texts, valid);
        if (indexed)
            AttachNgram(texts, valid);
        for (const std::string pattern : {"error", "(?i:error)"}) {
            options.has_max_count = 1;
            options.max_count = 1;
            options.limit = 2;
            options.batch_size = 2;
            auto result = Scan({0, 1, 0, 2, 3}, pattern);
            ASSERT_NE(result, nullptr);
            ASSERT_EQ(result->num_rows(), 2);
            auto positions =
                std::static_pointer_cast<arrow::Int64Array>(result->column(0));
            EXPECT_EQ(positions->Value(0), 0);
            EXPECT_EQ(positions->Value(1), 2);
            auto details =
                std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
            const auto expected = nlohmann::json::parse(
                R"({"items":[{"type":"match","line_number":2,"starts":[0,6],"ends":[5,11],"text":"error error\n","absolute_offset":5}]})");
            EXPECT_EQ(nlohmann::json::parse(details->GetString(0)), expected);
            EXPECT_EQ(nlohmann::json::parse(details->GetString(1)), expected);
            options.max_count = 0;
            ASSERT_EQ(Scan({0, 2}, pattern)->num_rows(), 0);
            options.has_max_count = 0;
            auto unlimited = Scan({0}, pattern);
            ASSERT_NE(unlimited, nullptr);
            auto all = std::static_pointer_cast<arrow::BinaryArray>(
                unlimited->column(1));
            EXPECT_EQ(nlohmann::json::parse(all->GetString(0))["items"].size(),
                      2);
        }
    }
}

TEST_P(GrepScanTest, MaxCountZeroSkipsInvalidPattern) {
    options.has_max_count = 1;
    options.max_count = 0;
    for (auto pattern : {"[", "error"}) {
        auto result = Scan({0, 2, 3}, pattern);
        ASSERT_NE(result, nullptr);
        EXPECT_EQ(result->num_rows(), 0);
        ASSERT_EQ(result->num_columns(), 2);
        EXPECT_EQ(result->column(0)->type_id(), arrow::Type::INT64);
        EXPECT_EQ(result->column(1)->type_id(), arrow::Type::BINARY);
    }
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    Scan({0}, "[", FollyCancel, &cancel);
    options.max_count = 1;
    Scan({0}, "[", InvalidParameter);
    options.has_max_count = 0;
    Scan({0}, "[", InvalidParameter);
}

TEST_P(GrepScanTest, MaxCountZeroSkipsIndexUnreadableLobAndCompilation) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed LOB";
    const uint8_t uuid[16] = {};
    const auto missing =
        milvus_storage::lob_column::EncodeLOBReference(uuid, 0);
    Load({std::string(reinterpret_cast<const char*>(missing.data()),
                      missing.size())},
         {true},
         {},
         false);
    auto probe = AttachNgram({"error"}, {true});
    probe->fail = true;
    options.has_max_count = 1;
    options.max_count = 0;
    auto result = Scan({0}, "error");
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->num_rows(), 0);
    EXPECT_EQ(probe->queries, 0);
    auto invalid_pattern = Scan({0}, "[");
    ASSERT_NE(invalid_pattern, nullptr);
    EXPECT_EQ(invalid_pattern->num_rows(), 0);
    EXPECT_EQ(probe->queries, 0);
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    Scan({0}, "error", FollyCancel, &cancel);
}

TEST_P(GrepScanTest, NgramMatchesRawPositionsAndDetails) {
    if (std::get<0>(GetParam()))
        GTEST_SKIP() << "sealed index route";
    const std::vector<std::string> texts = {"error timeout",
                                            "timeout error",
                                            "warn timeout",
                                            "ordinary",
                                            "ERROR timeout",
                                            "error\ntimeout",
                                            "",
                                            "error timeout",
                                            "中文 error timeout",
                                            "ab",
                                            "needle tail"};
    std::vector<bool> valid(texts.size(), true);
    valid[7] = false;
    const std::vector<int64_t> offsets = {
        8, 3, 1, 0, 7, 4, 2, 8, 5, 9, 10, 6, 0};
    for (bool mmap : {false, true}) {
        Load(texts, valid, {4, 7});
        std::vector<std::shared_ptr<arrow::RecordBatch>> expected;
        for (auto pattern : {"error.*timeout",
                             "(error|warn).*timeout",
                             "(?i:error).*timeout",
                             "absent_phrase",
                             "error|ab",
                             ".*"}) {
            for (auto limit : {1, 100}) {
                for (auto batch_size : {1, 3, 128}) {
                    options.limit = limit;
                    options.batch_size = batch_size;
                    expected.push_back(Scan(offsets, pattern));
                }
            }
        }
        auto probe = AttachNgram(texts, valid, mmap);
        size_t i = 0;
        for (auto pattern : {"error.*timeout",
                             "(error|warn).*timeout",
                             "(?i:error).*timeout",
                             "absent_phrase",
                             "error|ab",
                             ".*"}) {
            SCOPED_TRACE(pattern);
            for (auto limit : {1, 100}) {
                for (auto batch_size : {1, 3, 128}) {
                    options.limit = limit;
                    options.batch_size = batch_size;
                    auto actual = Scan(offsets, pattern);
                    ASSERT_NE(actual, nullptr);
                    ASSERT_NE(expected[i], nullptr);
                    EXPECT_TRUE(actual->Equals(*expected[i++]))
                        << actual->ToString();
                }
            }
        }
        // VARCHAR can finish these short inputs within its prefix budget.
        // TEXT queries the index for the four prunable conditions.
        const auto expected_queries =
            std::get<1>(GetParam()) == DataType::TEXT ? 24 : 0;
        EXPECT_EQ(probe->queries, expected_queries);
        ASSERT_EQ(Scan({})->num_rows(), 0);
        EXPECT_EQ(probe->queries, expected_queries);
    }
}

TEST_P(GrepScanTest, NgramPreservesOffsetValidationAndRefinementLimits) {
    if (std::get<0>(GetParam()))
        GTEST_SKIP() << "sealed index route";
    const std::vector<std::string> texts = {
        "timeout error", "ordinary", "error timeout"};
    Load(texts, {true, true, true});
    auto probe = AttachNgram(texts, {true, true, true});
    options.limit = 1;
    options.batch_size = 1;
    auto result = Scan({0, 1, 2, -1}, "error.*timeout");
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(result->column(0))
                  ->Value(0),
              2);
    options.batch_size = 2;
    // VARCHAR Probe can stop before the invalid suffix. TEXT validates the
    // entire read batch before matching, regardless of the result limit.
    if (std::get<1>(GetParam()) == DataType::TEXT) {
        Scan({2, -1}, "error.*timeout", UnexpectedError);
    } else {
        ASSERT_NE(Scan({2, -1}, "error.*timeout"), nullptr);
    }
    Scan({99}, "absent_phrase", UnexpectedError);
    Scan({-1}, "absent_phrase", UnexpectedError);
    options.batch_size = 1;
    ASSERT_NE(Scan({2, -1}, "error.*timeout"), nullptr);
    options.max_result_bytes = 1;
    Scan({2}, "error.*timeout", InvalidParameter);

    if (std::get<1>(GetParam()) == DataType::VARCHAR) {
        // Force Index before consuming any input. Even rejected candidates
        // must be bounds-checked before indexing the row-domain bitmap.
        const std::vector<std::string> large = {std::string(300000, 'x')};
        Load(large, {true});
        auto indexed = AttachNgram(large, {true});
        options.batch_size = 2;
        options.max_result_bytes = 1048576;
        Scan({0, -1}, "absent_phrase", UnexpectedError);
        Scan({0, 1}, "absent_phrase", UnexpectedError);
        EXPECT_EQ(indexed->queries, 2);
    }
}

TEST_P(GrepScanTest,
       NgramIncompatibleReadersFallbackAndPostingErrorsPropagate) {
    if (std::get<0>(GetParam()))
        GTEST_SKIP() << "sealed index route";
    std::vector<std::string> texts(80, "ordinary");
    texts.back() = "error timeout";
    const std::vector<bool> valid(texts.size(), true);
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    Load(texts, valid);
    auto expected = Scan(offsets, "error.*timeout");
    auto probe = AttachNgram(texts, valid);
    probe->short_coverage = true;
    ASSERT_TRUE(Scan(offsets, "error.*timeout")->Equals(*expected));
    probe->short_coverage = false;
    probe->element_domain = true;
    ASSERT_TRUE(Scan(offsets, "error.*timeout")->Equals(*expected));
    probe->element_domain = false;
    EXPECT_EQ(probe->queries, 0);
    probe->fail = true;
    Scan(offsets,
         "error.*timeout",
         DataFormatBroken,
         nullptr,
         {"injected Grep posting failure"});
    probe->fail = false;
    folly::CancellationSource cancel;
    probe->cancel = &cancel;
    Scan(offsets, "error.*timeout", FollyCancel, &cancel);
    probe->cancel = nullptr;
}

TEST_P(GrepScanTest, TextWideOrAlwaysQueriesIndexBeforeRefinement) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT index route";
    for (const bool dense : {false, true}) {
        std::vector<std::string> texts(300, dense ? "ERROR" : "ordinary");
        texts.back() = "error";
        const std::vector<bool> valid(texts.size(), true);
        std::vector<int64_t> offsets(texts.size());
        std::iota(offsets.begin(), offsets.end(), 0);
        Load(texts, valid);
        auto probe = AttachNgram(texts, valid);
        for (const int64_t limit : {1, 10, 100, 128, 129}) {
            options.limit = limit;
            const auto before = probe->queries;
            auto result = Scan(offsets, "(?i:error)");
            ASSERT_NE(result, nullptr);
            EXPECT_EQ(result->num_rows(), dense ? limit : 1);
            EXPECT_EQ(probe->queries, before + 1);
            EXPECT_EQ(probe->input_rows, offsets);
        }
    }
}

TEST_P(GrepScanTest, DenseOrProbeFinishesWithoutPostingQueries) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe route";
    const std::vector<std::string> texts = {
        "ERROR", "error", "Error", "ordinary", "error"};
    const std::vector<bool> valid = {true, true, true, true, false};
    const std::vector<int64_t> offsets = {2, 4, 0, 1, 2, 3, 3, 3, 3, 3};
    options.limit = 4;
    options.batch_size = 128;
    Load(texts, valid, {2, 3});
    auto expected = Scan(offsets, "(?i:error)");
    ASSERT_NE(expected, nullptr);
    auto probe = AttachNgram(texts, valid);
    auto actual = Scan(offsets, "(?i:error)");
    ASSERT_NE(actual, nullptr);
    EXPECT_TRUE(actual->Equals(*expected));
    EXPECT_EQ(probe->queries, 0);
    // A larger limit also uses the bounded prefix; these inputs are exhausted.
    options.limit = 129;
    ASSERT_NE(Scan(offsets, "(?i:error)"), nullptr);
    EXPECT_EQ(probe->queries, 0);
}

TEST_P(GrepScanTest, ProbeBudgetSwitchesOnceAndPreservesRepeatedPositions) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe route";
    std::vector<std::string> texts(1536, "ordinary");
    for (size_t i = 0; i < 127; ++i) {
        texts[i == 0 ? 0 : 256 + (i - 1) * 6] = "ERROR";
    }
    texts[1200] = "error";  // NULL must not supply the remaining match.
    texts[1400] = "error";
    std::vector<bool> valid(texts.size(), true);
    valid[1200] = false;
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    offsets[1300] = 0;    // Same row again, but a distinct input position.
    offsets.back() = -1;  // Unread suffix after reaching the limit.
    options.limit = 128;
    options.batch_size = 128;
    Load(texts, valid, {600, 936});
    auto expected = Scan(offsets, "(?i:error)");
    ASSERT_NE(expected, nullptr);
    auto probe = AttachNgram(texts, valid);
    auto actual = Scan(offsets, "(?i:error)");
    ASSERT_NE(actual, nullptr);
    EXPECT_TRUE(actual->Equals(*expected));
    ASSERT_EQ(actual->num_rows(), 128);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(actual->column(0))
                  ->Value(127),
              1300);
    EXPECT_EQ(probe->queries, 1);
    EXPECT_NE(std::find(probe->input_rows.begin(), probe->input_rows.end(), 0),
              probe->input_rows.end());
    EXPECT_EQ(std::find(probe->input_rows.begin(), probe->input_rows.end(), 8),
              probe->input_rows.end());
    EXPECT_NE(
        std::find(probe->input_rows.begin(), probe->input_rows.end(), 1024),
        probe->input_rows.end());
    ASSERT_GE(probe->input_rows.size(), 2);
    EXPECT_EQ(probe->input_rows[1], 256);
}

TEST_P(GrepScanTest, ProbeByteBudgetStopsDespiteHighMatchRatio) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe";
    std::vector<std::string> texts(64, "error\n" + std::string(60000, 'x'));
    std::vector<bool> valid(texts.size(), true);
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    options.limit = 64;
    options.batch_size = 128;
    Load(texts, valid);
    auto expected = Scan(offsets, "(?i:error)");
    ASSERT_NE(expected, nullptr);
    auto probe = AttachNgram(texts, valid);
    auto actual = Scan(offsets, "(?i:error)");
    ASSERT_NE(actual, nullptr);
    EXPECT_TRUE(actual->Equals(*expected));
    EXPECT_EQ(probe->queries, 1);
    ASSERT_FALSE(probe->input_rows.empty());
    EXPECT_EQ(probe->input_rows.front(), 4);
}

TEST_P(GrepScanTest, TextIndexFirstPreservesRepeatedLobRows) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT index route";
    const std::vector<std::string> texts = {
        "error\n" + std::string(2 * 1024 * 1024, 'x'), "ordinary", "ERROR"};
    const std::vector<bool> valid(texts.size(), true);
    ASSERT_NO_FATAL_FAILURE(LoadLobText(texts, valid));
    options.limit = 2;
    options.batch_size = 128;
    const std::vector<int64_t> offsets = {0, 1, 0, 2};
    auto expected = Scan(offsets, "(?i:error)");
    ASSERT_NE(expected, nullptr);
    ASSERT_EQ(expected->num_rows(), 2);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(expected->column(0))
                  ->Value(1),
              2);
    auto probe = AttachNgram(texts, valid);
    auto actual = Scan(offsets, "(?i:error)");
    ASSERT_NE(actual, nullptr);
    EXPECT_TRUE(actual->Equals(*expected))
        << "actual: " << actual->ToString()
        << " expected: " << expected->ToString();
    EXPECT_EQ(probe->queries, 1);
}

TEST_P(GrepScanTest, TextIndexFirstIncludesPrefixAfterShortInlineValue) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT index route";
    std::vector<std::string> texts(400, "ordinary");
    texts[0] = "error";
    texts[1] = std::string(400000, 'x') + "\nerror";
    texts[2] = std::string(400000, 'y') + "\nerror";
    const std::vector<bool> valid(texts.size(), true);
    ASSERT_NO_FATAL_FAILURE(LoadLobText(texts, valid));
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    options.limit = 100;
    options.batch_size = 128;
    auto expected = Scan(offsets, "(?i:error)");
    ASSERT_NE(expected, nullptr);
    auto probe = AttachNgram(texts, valid);
    auto actual = Scan(offsets, "(?i:error)");
    ASSERT_NE(actual, nullptr);
    EXPECT_TRUE(actual->Equals(*expected));
    EXPECT_EQ(probe->queries, 1);
    ASSERT_FALSE(probe->input_rows.empty());
    EXPECT_EQ(probe->input_rows, offsets);
}

TEST_P(GrepScanTest, ProbeSwitchErrorsNeverReturnPartialResults) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe route";
    std::vector<std::string> texts(80, "ordinary");
    texts[0] = texts[63] = "error";
    std::vector<bool> valid(texts.size(), true);
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    options.limit = 2;
    options.batch_size = 128;
    Load(texts, valid);
    auto probe = AttachNgram(texts, valid);
    probe->fail = true;
    Scan(offsets,
         "(?i:error)",
         DataFormatBroken,
         nullptr,
         {"injected Grep posting failure"});
    EXPECT_EQ(probe->queries, 1);
    ASSERT_FALSE(probe->input_rows.empty());
    EXPECT_EQ(probe->input_rows.front(), 32);
    probe->fail = false;
    folly::CancellationSource cancel;
    probe->cancel = &cancel;
    Scan(offsets, "(?i:error)", FollyCancel, &cancel);
    EXPECT_EQ(probe->queries, 2);
    probe->cancel = nullptr;
}

TEST_P(GrepScanTest, ProbeSampleSizeTracksLimitAndCapsAtAvailableInputs) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe route";
    std::vector<std::string> texts(600, "ordinary");
    texts.back() = "ERROR";
    std::vector<bool> valid(texts.size(), true);
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    Load(texts, valid);
    auto probe = AttachNgram(texts, valid);
    options.batch_size = 17;
    for (const auto [limit, sample] :
         {std::pair<int64_t, int64_t>{1, 32},
          {10, 32},
          {32, 64},
          {100, 200},
          {128, 256},
          {129, 256},
          {std::numeric_limits<int64_t>::max(), 256}}) {
        options.limit = limit;
        const auto before = probe->queries;
        auto result = Scan(offsets, "(?i:error)");
        ASSERT_NE(result, nullptr);
        ASSERT_EQ(result->num_rows(), 1);
        EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(result->column(0))
                      ->Value(0),
                  599);
        EXPECT_EQ(probe->queries - before, 1);
        ASSERT_FALSE(probe->input_rows.empty());
        EXPECT_EQ(probe->input_rows.front(), sample);
    }
    options.limit = 100;
    offsets.resize(40);
    const auto before = probe->queries;
    auto result = Scan(offsets, "(?i:error)");
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->num_rows(), 0);
    EXPECT_EQ(probe->queries,
              before);  // Exhausted inputs need no index lookup.
}

TEST_P(GrepScanTest, ProbeLargerLimitFindsMatchesAfterEmptyPrefix) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe route";
    std::vector<std::string> texts(300, "ERROR");
    std::fill(texts.begin(), texts.begin() + 32, "ordinary");
    std::vector<bool> valid(texts.size(), true);
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    options.limit = 100;
    options.batch_size = 128;
    Load(texts, valid);
    auto expected = Scan(offsets, "(?i:error)");
    auto probe = AttachNgram(texts, valid);
    auto result = Scan(offsets, "(?i:error)");
    ASSERT_NE(result, nullptr);
    EXPECT_TRUE(result->Equals(*expected));
    EXPECT_EQ(result->num_rows(), 100);
    EXPECT_EQ(probe->queries, 0);
}

TEST_P(GrepScanTest, ProbeAlwaysIndexesAfterRowBudget) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe route";
    for (const int64_t matches : {9, 10}) {
        std::vector<std::string> texts(300, "ordinary");
        for (int64_t i = 0; i < matches; ++i) {
            texts[1 + i * 17] = "error";
        }
        texts[250] = "ERROR";
        std::vector<bool> valid(texts.size(), true);
        std::vector<int64_t> offsets(texts.size());
        std::iota(offsets.begin(), offsets.end(), 0);
        // Both prefixes must switch after 200 rows, regardless of hit ratio.
        options.limit = 100;
        // Exhaust the row budget partway through a logical input window.
        options.batch_size = 7;
        Load(texts, valid);
        auto expected = Scan(offsets, "(?i:error)");
        auto probe = AttachNgram(texts, valid);
        auto actual = Scan(offsets, "(?i:error)");
        ASSERT_NE(actual, nullptr);
        EXPECT_TRUE(actual->Equals(*expected));
        EXPECT_EQ(actual->num_rows(), matches + 1);
        EXPECT_EQ(probe->queries, 1);
        ASSERT_FALSE(probe->input_rows.empty());
        EXPECT_EQ(probe->input_rows.front(), 200);
    }
}

TEST_P(GrepScanTest, ProbeSupportsLiteralAndConditionsAndLargeLimits) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe route";
    const std::vector<std::string> texts(300, "error timeout");
    const std::vector<bool> valid(texts.size(), true);
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    Load(texts, valid);
    auto probe = AttachNgram(texts, valid);
    for (const auto* pattern : {"error", "error.*timeout", "(?i:error)"}) {
        for (const int64_t limit : {1, 10, 100, 129, 256, 257, 10000}) {
            SCOPED_TRACE(pattern);
            SCOPED_TRACE(limit);
            options.limit = limit;
            const auto before = probe->queries;
            auto result = Scan(offsets, pattern);
            ASSERT_NE(result, nullptr);
            EXPECT_EQ(result->num_rows(), std::min<int64_t>(limit, 300));
            EXPECT_EQ(probe->queries - before, limit > 256 ? 1 : 0);
            if (limit > 256) {
                ASSERT_FALSE(probe->input_rows.empty());
                EXPECT_EQ(probe->input_rows.front(), 256);
            }
        }
    }
}

TEST_P(GrepScanTest, ProbeByteBudgetPreservesUnscannedInputSuffix) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe route";
    for (const size_t length : {size_t{65536}, size_t{60000}, size_t{300000}}) {
        for (const int64_t batch_size : {1, 17, 128}) {
            SCOPED_TRACE(length);
            SCOPED_TRACE(batch_size);
            std::vector<std::string> texts(6, std::string(length, 'x'));
            texts.back() = "error";
            const std::vector<bool> valid(texts.size(), true);
            const std::vector<int64_t> offsets = {0, 1, 2, 3, 4, 5};
            options.limit = 100;
            options.batch_size = batch_size;
            Load(texts, valid, {1, 2, 3});
            auto expected = Scan(offsets, "error");
            auto probe = AttachNgram(texts, valid);
            auto result = Scan(offsets, "error");
            ASSERT_NE(result, nullptr);
            ASSERT_TRUE(result->Equals(*expected));
            EXPECT_EQ(probe->queries, 1);
            ASSERT_FALSE(probe->input_rows.empty());
            // Exact exhaustion, a value exceeding the remaining budget, and
            // a first value exceeding the whole budget must all make progress.
            EXPECT_EQ(probe->input_rows.front(), length > 262144 ? 0 : 4);
            EXPECT_EQ(probe->input_rows.back(), 5);
        }
    }
}

TEST_P(GrepScanTest, ProbeRowBudgetCountsNullEmptyAndRepeatedInputs) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe route";
    Load({"", "", "error"}, {false, true, true});
    std::vector<int64_t> offsets;
    for (int64_t i = 0; i < 32; ++i) offsets.push_back(i % 2);
    offsets.push_back(2);
    options.limit = 1;
    auto probe = AttachNgram({"", "", "error"}, {false, true, true});
    auto result = Scan(offsets, "error");
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(result->column(0))
                  ->Value(0),
              32);
    EXPECT_EQ(probe->queries, 1);
    EXPECT_EQ(probe->input_rows, (std::vector<int64_t>{2}));
}

TEST_P(GrepScanTest, ProbeDoesNotValidateUnreadOffsets) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::VARCHAR)
        GTEST_SKIP() << "sealed VARCHAR probe route";
    Load({"error", "ordinary"}, {true, true});
    auto probe = AttachNgram({"error", "ordinary"}, {true, true});
    options.limit = 1;
    options.batch_size = 2;
    ASSERT_NE(Scan({0, -1}, "(?i:error)"), nullptr);
    EXPECT_EQ(probe->queries, 0);
    // Without an earlier match, the invalid offset must still fail.
    Scan({1, -1}, "(?i:error)", UnexpectedError);
    options.batch_size = 1;
    auto result = Scan({0, -1}, "(?i:error)");
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->num_rows(), 1);
    EXPECT_EQ(probe->queries, 0);
    options.max_result_bytes = 1;
    Scan({0}, "(?i:error)", InvalidParameter);
}

TEST_P(GrepScanTest, TextIndexPrunesUnreadableLobForWideOr) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT index read avoidance";
    using namespace milvus_storage::lob_column;
    const auto first = EncodeInlineText("error");
    const uint8_t uuid[16] = {};
    const auto missing = EncodeLOBReference(uuid, 0);
    Load(
        {std::string(reinterpret_cast<const char*>(first.data()), first.size()),
         std::string(reinterpret_cast<const char*>(missing.data()),
                     missing.size())},
        {true, true},
        {},
        false);
    auto probe = AttachNgram({"error", "ordinary"}, {true, true});
    options.limit = 1;
    options.batch_size = 128;
    auto result = Scan({0, 1}, "(?i:error)");
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->num_rows(), 1);
    EXPECT_EQ(probe->queries, 1);

    options.limit = 2;
    result = Scan({0, 1}, "(?i:error)");
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->num_rows(), 1);
    EXPECT_EQ(probe->queries, 2);
    EXPECT_EQ(probe->input_rows, (std::vector<int64_t>{0, 1}));
}

TEST_P(GrepScanTest, TextIndexFirstPreservesFullLobMatchingDetails) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT index route";
    const std::vector<std::string> texts = {
        std::string(80 * 1024, 'x') + "\nERROR file", "error inline"};
    const std::vector<bool> valid = {true, true};
    ASSERT_NO_FATAL_FAILURE(LoadLobText(texts, valid));
    options.limit = 1;
    options.batch_size = 128;
    auto expected = Scan({0, 1}, "(?i:error)");
    ASSERT_NE(expected, nullptr);
    auto probe = AttachNgram(texts, valid);
    auto actual = Scan({0, 1}, "(?i:error)");
    ASSERT_NE(actual, nullptr);
    EXPECT_TRUE(actual->Equals(*expected));
    EXPECT_EQ(probe->queries, 1);
}

TEST_P(GrepScanTest, PositionsDetailsAndOwnership) {
    auto result = Scan({3, 0, 1, 2, 4});
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 2);
    auto positions =
        std::static_pointer_cast<arrow::Int64Array>(result->column(0));
    EXPECT_EQ(positions->Value(0), 0);
    EXPECT_EQ(positions->Value(1), 3);
    segment
        .reset();  // exported Arrow arrays must not borrow segment or Rust buffers
    auto details =
        std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
    auto lines = nlohmann::json::parse(details->GetString(0))["items"];
    EXPECT_EQ(lines[0]["text"], "超时 timeout");
    EXPECT_EQ(lines[0]["starts"], nlohmann::json::array({7}));
    EXPECT_EQ(lines[0]["ends"], nlohmann::json::array({14}));
    auto logical =
        result->schema()->field(1)->metadata()->Get("milvus.data_type");
    ASSERT_TRUE(logical.ok());
    EXPECT_EQ(logical.ValueOrDie(),
              std::to_string(static_cast<int32_t>(DataType::JSON)));
}

TEST_P(GrepScanTest, OriginalLineCoordinates) {
    Load({"中文\r\n\nfoo\nskip\nfoo", "foo\n"}, {true, true});
    options.batch_size = 1;
    auto result = Scan({0, 1}, "foo");
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 2);
    auto details =
        std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
    EXPECT_EQ(
        nlohmann::json::parse(details->GetString(0)),
        nlohmann::json::parse(
            R"({"items":[{"type":"match","line_number":3,"starts":[0],"ends":[3],"text":"foo\n","absolute_offset":9},{"type":"match","line_number":5,"starts":[0],"ends":[3],"text":"foo","absolute_offset":18}]})"));
    EXPECT_EQ(
        nlohmann::json::parse(details->GetString(1)),
        nlohmann::json::parse(
            R"({"items":[{"type":"match","line_number":1,"starts":[0],"ends":[3],"text":"foo\n","absolute_offset":0}]})"));
}

TEST_P(GrepScanTest, JSONDocumentsAndSpans) {
    Load({"foo bar foo\nhello foo", "no match", "foo"}, {true, true, true});
    options.batch_size = 1;
    auto result = Scan({0, 1, 2}, "foo");
    ASSERT_NE(result, nullptr);
    ASSERT_TRUE(result->ValidateFull().ok());
    ASSERT_EQ(result->num_rows(), 2);
    ASSERT_EQ(result->column(1)->type_id(), arrow::Type::BINARY);
    auto details =
        std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
    EXPECT_EQ(
        nlohmann::json::parse(details->GetString(0)),
        nlohmann::json::parse(
            R"({"items":[{"type":"match","line_number":1,"starts":[0,8],"ends":[3,11],"text":"foo bar foo\n","absolute_offset":0},{"type":"match","line_number":2,"starts":[6],"ends":[9],"text":"hello foo","absolute_offset":12}]})"));
    EXPECT_EQ(
        nlohmann::json::parse(details->GetString(1)),
        nlohmann::json::parse(
            R"({"items":[{"type":"match","line_number":1,"starts":[0],"ends":[3],"text":"foo","absolute_offset":0}]})"));
    auto empty = Scan({1}, "foo");
    ASSERT_NE(empty, nullptr);
    EXPECT_EQ(empty->num_rows(), 0);
    EXPECT_TRUE(empty->schema()->Equals(result->schema()));
    EXPECT_TRUE(empty->ValidateFull().ok());
}

TEST_P(GrepScanTest, JSONEscapingAndEncodedBudget) {
    const std::string text = "\"foo\"\\\t";
    Load({text}, {true});
    auto result = Scan({0}, "foo");
    ASSERT_NE(result, nullptr);
    auto details =
        std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
    auto lines = nlohmann::json::parse(details->GetString(0))["items"];
    EXPECT_EQ(lines[0]["text"], text);
    EXPECT_EQ(lines[0]["starts"], nlohmann::json::array({1}));
    EXPECT_EQ(lines[0]["ends"], nlohmann::json::array({4}));
    // Each control character becomes six JSON bytes. Charge the encoded size,
    // not just the original text length or the native matching payload.
    Load({std::string(256, '\1') + "foo"}, {true});
    options.max_result_bytes = 1024;
    Scan({0},
         "foo",
         InvalidParameter,
         nullptr,
         {"maxOutputSize=1024 bytes", "actual="});
    options.max_result_bytes = 1048576;
    auto recovered = Scan({0}, "foo");
    ASSERT_NE(recovered, nullptr);
    EXPECT_EQ(recovered->num_rows(), 1);
    // Charge the complete object envelope, not only its items array.
    const auto encoded =
        std::static_pointer_cast<arrow::BinaryArray>(recovered->column(1))
            ->GetString(0);
    options.max_result_bytes = encoded.size() + 16;
    ASSERT_NE(Scan({0}, "foo"), nullptr);
    --options.max_result_bytes;
    EXPECT_EQ(Scan({0}, "foo", InvalidParameter), nullptr);
}

TEST_P(GrepScanTest, StopsBeforeUnreadInvalidOffset) {
    options.batch_size = 1;
    options.limit = 1;
    auto result = Scan({0, 1, 2, -1});
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(result->column(0))
                  ->Value(0),
              2);
}

TEST_P(GrepScanTest, ConfiguredReadBatchIsIndependentOfLimit) {
    options.limit = 1;
    options.batch_size = 1;
    auto result = Scan({2, -1});
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 1);
    options.batch_size = 2;
    if (!std::get<0>(GetParam()) &&
        std::get<1>(GetParam()) == DataType::VARCHAR) {
        // Sealed Take validates accessed offsets, not the unread suffix.
        ASSERT_NE(Scan({2, -1}), nullptr);
    } else {
        // Growing/owned reads retain their existing read-ahead validation.
        Scan({2, -1},
             "timeout",
             UnexpectedError,
             nullptr,
             {"grep offset out of range"});
    }
    options.limit = 2;
    Scan({2, -1},
         "timeout",
         UnexpectedError,
         nullptr,
         {"grep offset out of range"});
    options.batch_size = 0;
    Scan({2}, "timeout", UnexpectedError);
}

TEST_P(GrepScanTest, StopsMatchingInsidePrefetchedBatch) {
    Load({"timeout", "timeout\xff"}, {true, true});
    options.batch_size = 128;
    options.limit = 1;
    auto result = Scan({0, 1});
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 1);
    // The later prefetched text must not reach the regex engine after limit.
    options.limit = 2;
    Scan({0, 1}, "timeout", DataFormatBroken);
}

TEST_P(GrepScanTest, PrefetchPreservesEarlyStop) {
    options.batch_size = 1;
    options.limit = 1;
    // Invalid next batch must not fail an already satisfied match limit.
    auto result = Scan({2, -1});
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->num_rows(), 1);
    options.limit = 2;
    Scan({2, -1}, "timeout", UnexpectedError);
    options.max_scan_rows = 1;
    EXPECT_NE(Scan({2, -1}), nullptr);
}

TEST_P(GrepScanTest, EmptyNullAndMultipleBatches) {
    auto empty = Scan({}, "");
    ASSERT_NE(empty, nullptr);
    ASSERT_EQ(empty->num_rows(), 0);
    auto nulls = Scan({1}, "");
    ASSERT_NE(nulls, nullptr);
    ASSERT_EQ(nulls->num_rows(), 0);
    auto blank = Scan({4}, "");
    ASSERT_NE(blank, nullptr);
    ASSERT_EQ(blank->num_rows(), 0);
    auto blank_line = Scan({5}, "");
    ASSERT_NE(blank_line, nullptr);
    ASSERT_EQ(blank_line->num_rows(), 1);
    std::vector<std::string> texts(300, "no match");
    texts[270] = "timeout";
    texts[299] = "timeout";
    Load(texts, std::vector<bool>(texts.size(), true));
    std::vector<int64_t> offsets(300);
    std::iota(offsets.begin(), offsets.end(), 0);
    auto result = Scan(offsets);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 2);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(result->column(0))
                  ->Value(0),
              270);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(result->column(0))
                  ->Value(1),
              299);
}

TEST_P(GrepScanTest, SparseAndRepeatedOffsetsAcrossChunkBoundaries) {
    std::vector<std::string> texts;
    for (int i = 0; i < 200; ++i)
        texts.push_back("timeout row " + std::to_string(i));
    texts[120] = "no match";
    std::vector<bool> valid(texts.size(), true);
    valid[70] = false;
    Load(texts, valid, {64, 96, 40});
    const std::vector<int64_t> offsets = {
        199, 64, 63, 70, 65, 127, 64, 159, 160, 2, 0, 199, 120};
    options.limit = 100;
    for (auto batch_size : {1, 2, 4, 128}) {
        SCOPED_TRACE(batch_size);
        options.batch_size = batch_size;
        auto result = Scan(offsets);
        ASSERT_NE(result, nullptr);
        auto positions =
            std::static_pointer_cast<arrow::Int64Array>(result->column(0));
        auto details =
            std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
        int64_t row = 0;
        for (size_t i = 0; i < offsets.size(); ++i) {
            if (!valid[offsets[i]] || offsets[i] == 120)
                continue;
            ASSERT_LT(row, result->num_rows());
            EXPECT_EQ(positions->Value(row), i);
            auto lines =
                nlohmann::json::parse(details->GetString(row))["items"];
            ASSERT_EQ(lines.size(), 1);
            EXPECT_EQ(lines[0]["text"], texts[offsets[i]]);
            ++row;
        }
        EXPECT_EQ(result->num_rows(), row);
    }
    if (std::get<1>(GetParam()) == DataType::VARCHAR) {
        options.limit = 1;
        options.batch_size = 128;
        // Row 64 starts a new chunk. Reaching the limit in the first chunk
        // must not inspect the invalid offset in the unread next chunk.
        auto result = Scan({63, 64, -1});
        ASSERT_NE(result, nullptr);
        EXPECT_EQ(result->num_rows(), 1);
        if (std::get<0>(GetParam())) {
            Scan({63, -1}, "timeout", UnexpectedError);
        } else {
            ASSERT_NE(Scan({63, -1}), nullptr);
            options.limit = 2;
            Scan({63, -1}, "timeout", UnexpectedError);
        }
    } else {
        // Unlike VARCHAR, TEXT prefetch covers the complete configured batch,
        // even across chunk boundaries and when its first match meets limit.
        options.limit = 1;
        options.batch_size = 128;
        Scan({63, 64, -1}, "timeout", UnexpectedError);
    }
}

TEST_P(GrepScanTest, MixedTextReadWindowResumesAtFirstUnreadRow) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    const std::string lob = std::string(256, 'x') + "\ntimeout";
    const std::vector<std::string> texts = {
        "timeout 0", lob, "", lob, "timeout 4", lob, "timeout 6", lob};
    ASSERT_NO_FATAL_FAILURE(
        LoadLobText(texts, {true, true, false, true, true, true, true, true}));
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    const auto state = sealed->ToPublishedState(sealed->CaptureReadSnapshot());
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);

    ChunkedSegmentSealedImpl::TextReadWindow window{2};
    auto pending = sealed->bulk_subscript_text_views_async_from_state(
        state, nullptr, FieldId(101), offsets.data(), offsets.size(), &window);
    EXPECT_EQ(window.rows_read, 5);
    EXPECT_EQ(window.lob_rows_read, 2);
    EXPECT_EQ(window.NextReadSize(1024), 5);
    auto first = std::move(pending).get();
    ASSERT_EQ(first.payload.values.size(), 5);
    EXPECT_FALSE(first.validity[2]);
    EXPECT_EQ(first.payload.values[4], texts[4]);

    options.batch_size = 2;
    options.limit = texts.size();
    auto result = Scan(offsets);
    ASSERT_NE(result, nullptr);
    options.batch_size = 128;
    auto reference = Scan(offsets);
    ASSERT_NE(reference, nullptr);
    ASSERT_EQ(result->num_rows(), 7);
    EXPECT_TRUE(result->Equals(*reference));
}

TEST_P(GrepScanTest, WidensUnorderedDistinctTextOffsets) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    std::vector<std::string> texts(16, "quiet");
    for (auto i : {1, 5, 9, 13}) texts[i] = std::string(64, 'x') + "\ntimeout";
    ASSERT_NO_FATAL_FAILURE(LoadLobText(texts, std::vector<bool>(16, true)));
    auto cached = GetGlobalTextColumnCache().GetOrCreateReader(
        lob_files->Path() + "/lobs",
        std::make_shared<arrow::fs::LocalFileSystem>(),
        std::make_shared<const milvus_storage::api::Properties>());
    auto original = cached->reader;
    auto observed = std::make_shared<LookaheadLobReader>(original);
    observed->Release();
    cached->reader = observed;
    auto restore = folly::makeGuard([&] { cached->reader = original; });

    options.batch_size = 2;
    options.limit = 16;
    std::vector<int64_t> offsets(16);
    std::iota(offsets.begin(), offsets.end(), 0);
    std::swap(offsets[0], offsets[1]);
    auto result = Scan(offsets);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 4);
    // Begin with two rows, then widen only after seeing sparse LOBs.
    EXPECT_EQ(observed->calls, 3);
    auto positions =
        std::static_pointer_cast<arrow::Int64Array>(result->column(0));
    EXPECT_EQ(positions->Value(0), 0);
    EXPECT_EQ(positions->Value(3), 13);
}

TEST_P(GrepScanTest, WidensMixedTextWithLimitElementsThresholdAndNgram) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    std::vector<std::string> texts(32, "quiet");
    for (int i = 1; i < 32; i += 4)
        texts[i] = std::string(64, 'x') + "\ntimeout";
    ASSERT_NO_FATAL_FAILURE(LoadLobText(texts, std::vector<bool>(32, true)));
    auto cached = GetGlobalTextColumnCache().GetOrCreateReader(
        lob_files->Path() + "/lobs",
        std::make_shared<arrow::fs::LocalFileSystem>(),
        std::make_shared<const milvus_storage::api::Properties>());
    auto original = cached->reader;
    auto observed = std::make_shared<LookaheadLobReader>(original);
    observed->Release();
    cached->reader = observed;
    auto restore = folly::makeGuard([&] { cached->reader = original; });

    std::vector<int64_t> offsets(32);
    std::iota(offsets.begin(), offsets.end(), 0);

    // 1. Limited scan (limit < size) still widens sparse LOB reads.
    options.batch_size = 2;
    options.limit = 6;
    auto limited = Scan(offsets);
    ASSERT_NE(limited, nullptr);
    EXPECT_EQ(observed->calls, 5);
    options.batch_size = 128;
    auto limited_ref = Scan(offsets);
    ASSERT_NE(limited_ref, nullptr);
    EXPECT_TRUE(limited->Equals(*limited_ref));

    // 2. Element-level scan (elements != nullptr) widens and honors element quota.
    element_counts.assign(32, 1);
    element_counts[5] = 2;
    element_counts[9] = 2;
    auto calls_before = observed->calls;
    options.batch_size = 2;
    options.limit = 5;
    auto elem_result = Scan(offsets);
    ASSERT_NE(elem_result, nullptr);
    EXPECT_EQ(observed->calls - calls_before, 5);
    options.batch_size = 128;
    auto elem_ref = Scan(offsets);
    ASSERT_NE(elem_ref, nullptr);
    EXPECT_TRUE(elem_result->Equals(*elem_ref));
    element_counts.clear();

    // 3. Soft max_scan_rows stops within opt.batch_size inside a widened batch.
    options.batch_size = 2;
    options.limit = 32;
    options.max_scan_rows = 7;
    auto threshold_result = Scan(offsets);
    ASSERT_NE(threshold_result, nullptr);
    ASSERT_EQ(threshold_result->num_rows(), 2);
    auto threshold_pos = std::static_pointer_cast<arrow::Int64Array>(
        threshold_result->column(0));
    EXPECT_EQ(threshold_pos->Value(0), 1);
    EXPECT_EQ(threshold_pos->Value(1), 5);
    options.max_scan_rows = 0;

    // 4. NGRAM-filtered scan packs candidates and widens across sparse mixed
    //    candidates, including duplicate offsets, limit < size, and max_scan_rows > 0.
    AttachNgram(texts, std::vector<bool>(32, true));
    calls_before = observed->calls;
    options.batch_size = 2;
    options.limit = 6;
    auto ngram_limited = Scan(offsets);
    ASSERT_NE(ngram_limited, nullptr);
    EXPECT_EQ(observed->calls - calls_before, 4);
    EXPECT_TRUE(ngram_limited->Equals(*limited_ref));

    options.batch_size = 2;
    options.limit = 32;
    options.max_scan_rows = 3;
    auto ngram_threshold = Scan(offsets);
    ASSERT_NE(ngram_threshold, nullptr);
    EXPECT_GE(ngram_threshold->num_rows(), 3);
    EXPECT_LT(ngram_threshold->num_rows(), 3 + options.batch_size);
    options.max_scan_rows = 0;

    std::vector<int64_t> dup_offsets = {5, 1, 5};
    dup_offsets.insert(dup_offsets.end(), offsets.begin(), offsets.end());
    options.batch_size = 2;
    options.limit = 32;
    auto dup_result = Scan(dup_offsets);
    ASSERT_NE(dup_result, nullptr);
    options.batch_size = 128;
    auto dup_ref = Scan(dup_offsets);
    ASSERT_NE(dup_ref, nullptr);
    EXPECT_TRUE(dup_result->Equals(*dup_ref));

    // 5. TextReadWindow::NextReadSize overflow protection and all-NULL view read.
    ChunkedSegmentSealedImpl::TextReadWindow large_window{512};
    large_window.rows_read = std::numeric_limits<int64_t>::max() / 4;
    large_window.lob_rows_read = 1;
    EXPECT_EQ(large_window.NextReadSize(8192), 8192);

    std::vector<std::string> null_texts(4, "timeout");
    Load(null_texts, std::vector<bool>(4, false));
    auto* sealed_null = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    const auto null_state =
        sealed_null->ToPublishedState(sealed_null->CaptureReadSnapshot());
    const int64_t null_offsets[] = {0, 1, 2, 3};
    auto null_views =
        sealed_null
            ->bulk_subscript_text_views_async_from_state(
                null_state, nullptr, FieldId(101), null_offsets, 4)
            .get();
    ASSERT_EQ(null_views.payload.values.size(), 4);
    ASSERT_EQ(null_views.validity.size(), 4);
    for (size_t i = 0; i < 4; ++i) EXPECT_FALSE(null_views.validity[i]);
}

TEST_P(GrepScanTest, PacksAndWidensMixedInlineAndLobNgramCandidates) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    // Mix NGRAM-passing inline false-positives/matches with sparse LOBs.
    std::vector<std::string> texts(40, "quiet");
    for (int i : {2, 4, 6, 10, 12, 14, 18, 20, 22, 26, 28, 30})
        texts[i] = "timebox";  // triggers "tim" trigram in NGRAM, not regex
    for (int i : {8, 16, 24, 32}) texts[i] = std::string(64, 'x') + "\ntimeout";
    ASSERT_NO_FATAL_FAILURE(LoadLobText(texts, std::vector<bool>(40, true)));
    AttachNgram(texts, std::vector<bool>(40, true));
    auto cached = GetGlobalTextColumnCache().GetOrCreateReader(
        lob_files->Path() + "/lobs",
        std::make_shared<arrow::fs::LocalFileSystem>(),
        std::make_shared<const milvus_storage::api::Properties>());
    auto original = cached->reader;
    auto observed = std::make_shared<LookaheadLobReader>(original);
    observed->Release();
    cached->reader = observed;
    auto restore = folly::makeGuard([&] { cached->reader = original; });

    std::vector<int64_t> offsets(40);
    std::iota(offsets.begin(), offsets.end(), 0);
    options.batch_size = 2;
    options.limit = 40;
    auto result = Scan(offsets);
    ASSERT_NE(result, nullptr);
    EXPECT_LT(observed->calls, 4u);
    options.batch_size = 128;
    auto ref = Scan(offsets);
    ASSERT_NE(ref, nullptr);
    EXPECT_TRUE(result->Equals(*ref));
}

TEST_P(GrepScanTest, TextReadWindowBoundsInlineBytes) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    // Each encoded inline value occupies exactly 64 KiB including its tag.
    std::vector<std::string> texts(130, std::string(65535, 'x'));
    texts.back() = "timeout";
    Load(texts, std::vector<bool>(texts.size(), true));
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    const auto state = sealed->ToPublishedState(sealed->CaptureReadSnapshot());
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);

    ChunkedSegmentSealedImpl::TextReadWindow window{2};
    auto pending = sealed->bulk_subscript_text_views_async_from_state(
        state, nullptr, FieldId(101), offsets.data(), offsets.size(), &window);
    EXPECT_EQ(window.rows_read, 128);
    EXPECT_EQ(window.lob_rows_read, 0);
    EXPECT_EQ(window.NextReadSize(1024), 2);
    EXPECT_EQ(std::move(pending).get().payload.values.size(), 128);

    options.batch_size = 2;
    options.limit = texts.size();
    auto result = Scan(offsets);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(result->column(0))
                  ->Value(0),
              129);
}

TEST_P(GrepScanTest, MixedInlineAndFileTextPreservesOrder) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT) {
        GTEST_SKIP() << "sealed internal TEXT only";
    }
    using namespace milvus_storage::lob_column;
    auto directory = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "grep-text-lob-XXXXXX",
        "Grep mixed TEXT test");
    LobColumnConfig lob;
    lob.lob_base_path = directory->Path() + "/lobs";
    lob.field_id = 101;
    lob.inline_threshold = 32;
    auto manager = LobColumnManager::Create(
        std::make_shared<arrow::fs::LocalFileSystem>(), lob);
    ASSERT_TRUE(manager.ok()) << manager.status();
    auto writer = manager.ValueOrDie()->CreateWriter();
    ASSERT_TRUE(writer.ok()) << writer.status();
    const std::vector<std::string> texts = {
        "timeout inline",
        std::string(4096, 'x') + "\ntimeout file",
        "",
        "timeout null",
        "超时 timeout"};
    auto encoded = writer.ValueOrDie()->WriteBatch(texts);
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    auto files = writer.ValueOrDie()->Close();
    ASSERT_TRUE(files.ok()) << files.status();
    ASSERT_FALSE(files.ValueOrDie().empty());
    std::vector<std::string> stored;
    for (const auto& value : encoded.ValueOrDie()) {
        stored.emplace_back(reinterpret_cast<const char*>(value.data()),
                            value.size());
    }
    ASSERT_TRUE(IsInlineData(encoded.ValueOrDie()[0].data()));
    ASSERT_TRUE(IsLOBReference(encoded.ValueOrDie()[1].data()));
    Load(stored, {true, true, true, false, true}, {2, 3}, false);
    dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get())
        ->SetTextLobPathForTesting(FieldId(101), lob.lob_base_path);
    options.limit = 100;
    auto raw = Scan({4, 1, 0, 3, 2, 4});
    for (auto batch_size : {1, 2, 128}) {
        options.batch_size = batch_size;
        auto pipelined = Scan({4, 1, 0, 3, 2, 4});
        ASSERT_NE(pipelined, nullptr);
        EXPECT_TRUE(pipelined->Equals(*raw));
        options.limit = 1;
        auto limited = Scan({1, 1, 0, 4});
        ASSERT_NE(limited, nullptr);
        EXPECT_EQ(limited->num_rows(), 1);
        options.limit = 100;
    }
    auto probe = AttachNgram(texts, {true, true, true, false, true});
    for (auto batch_size : {1, 2, 128}) {
        options.batch_size = batch_size;
        auto result = Scan({4, 1, 0, 3, 2, 4});
        ASSERT_NE(result, nullptr);
        ASSERT_TRUE(result->Equals(*raw));
        auto positions =
            std::static_pointer_cast<arrow::Int64Array>(result->column(0));
        ASSERT_EQ(result->num_rows(), 4)
            << "batch_size=" << batch_size
            << " positions=" << result->column(0)->ToString()
            << " details=" << result->column(1)->ToString();
        const std::vector<int64_t> expected_positions = {0, 1, 2, 5};
        auto details =
            std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
        const std::vector<std::string> expected = {
            "超时 timeout", "timeout file", "timeout inline", "超时 timeout"};
        for (int64_t i = 0; i < result->num_rows(); ++i) {
            EXPECT_EQ(positions->Value(i), expected_positions[i]);
            auto lines = nlohmann::json::parse(details->GetString(i))["items"];
            ASSERT_EQ(lines.size(), 1);
            EXPECT_EQ(lines[0]["text"], expected[i]);
        }
    }
}

TEST_P(GrepScanTest, NgramSkipsRejectedLobReadsAndEmptyCandidates) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT read avoidance";
    using namespace milvus_storage::lob_column;
    const auto inline_value = EncodeInlineText("timeout");
    const uint8_t uuid[16] = {};
    const auto file_ref = EncodeLOBReference(uuid, 0);
    Load({std::string(reinterpret_cast<const char*>(inline_value.data()),
                      inline_value.size()),
          std::string(reinterpret_cast<const char*>(file_ref.data()),
                      file_ref.size())},
         {true, true},
         {},
         false);
    auto probe = AttachNgram({"timeout", "ordinary"}, {true, true});
    options.limit = 100;
    for (auto batch_size : {1, 2, 128}) {
        options.batch_size = batch_size;
        auto hit = Scan({1, 0, 1, 0}, "timeout");
        ASSERT_NE(hit, nullptr);
        ASSERT_EQ(hit->num_rows(), 2);
        auto positions =
            std::static_pointer_cast<arrow::Int64Array>(hit->column(0));
        EXPECT_EQ(positions->Value(0), 1);
        EXPECT_EQ(positions->Value(1), 3);
        ASSERT_EQ(Scan({1, 0, 1}, "absent_phrase")->num_rows(), 0);
    }
    EXPECT_EQ(probe->queries, 6);
    // A true condition cannot prune the missing file and must propagate its read failure.
    ArrowSchema schema{};
    ArrowArray array{};
    const int64_t offsets[] = {1};
    const std::string pattern = ".*";
    uint64_t length = pattern.size();
    auto status =
        ScanGrepByOffsets(segment.get(),
                          offsets,
                          1,
                          &options,
                          reinterpret_cast<const uint8_t*>(pattern.data()),
                          length,
                          &length,
                          1,
                          &schema,
                          &array,
                          nullptr);
    EXPECT_NE(status.error_code, Success);
    EXPECT_EQ(schema.release, nullptr);
    EXPECT_EQ(array.release, nullptr);
    free(const_cast<char*>(status.error_msg));
}

TEST_P(GrepScanTest, TextLookaheadRunsBeforeFirstBatchWithLimitOrThreshold) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT async reads";
    std::vector<std::string> texts;
    for (int i = 0; i < 21; ++i) {
        texts.push_back(std::string(4096, 'x') +
                        (i % 3 == 0 ? "\ntimeout" : "\nquiet"));
    }
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    for (bool indexed : {false, true}) {
        SCOPED_TRACE(indexed);
        LoadLobText(texts, std::vector<bool>(texts.size(), true));
        if (indexed)
            AttachNgram(texts, std::vector<bool>(texts.size(), true));
        for (int stop : {0, 1, 2}) {
            SCOPED_TRACE(stop);  // match limit, scan threshold, cancellation
            options.batch_size = 1;
            options.limit = stop == 0 ? 1 : 100;
            options.max_scan_rows = stop == 1 ? 1 : 0;
            folly::CancellationSource cancel;
            auto cached = GetGlobalTextColumnCache().GetOrCreateReader(
                lob_files->Path() + "/lobs",
                std::make_shared<arrow::fs::LocalFileSystem>(),
                std::make_shared<const milvus_storage::api::Properties>());
            auto original = cached->reader;
            auto observed = std::make_shared<LookaheadLobReader>(original);
            observed->release_on_call = stop == 0 ? 1 : stop == 1 ? 0 : 5;
            observed->cancel = stop == 2 ? &cancel : nullptr;
            cached->reader = observed;
            auto restore =
                folly::makeGuard([&] { cached->reader = std::move(original); });
            auto task = std::async(std::launch::async, [&] {
                return Scan(offsets,
                            "timeout",
                            stop == 2 ? FollyCancel : Success,
                            observed->cancel);
            });
            const auto status = task.wait_for(std::chrono::seconds(10));
            // Always unblock a broken/synchronous implementation before join.
            observed->Release();
            auto result = task.get();
            EXPECT_EQ(status, std::future_status::ready);
            EXPECT_TRUE(observed->sixth_completed.load());
            if (stop == 0) {
                // Small limit (<= batch_size) issues at most 1 lookahead batch.
                EXPECT_EQ(observed->calls, 2);
                const std::vector<int32_t> expected =
                    indexed ? std::vector<int32_t>{0, 3}
                            : std::vector<int32_t>{0, 1};
                EXPECT_EQ(observed->rows, expected);
            } else if (stop == 1) {
                // Batch 0 already covers max_scan_rows=1; no lookahead is sent.
                EXPECT_EQ(observed->calls, 1);
                EXPECT_EQ(observed->rows, (std::vector<int32_t>{0}));
            } else {
                EXPECT_EQ(observed->calls, 6);
                const std::vector<int32_t> expected =
                    indexed ? std::vector<int32_t>{0, 3, 6, 9, 12, 15}
                            : std::vector<int32_t>{0, 1, 2, 3, 4, 5};
                EXPECT_EQ(observed->rows, expected);
            }
            if (stop == 2) {
                EXPECT_EQ(result, nullptr);
            } else {
                ASSERT_NE(result, nullptr);
                ASSERT_EQ(result->num_rows(), 1);
                EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(
                              result->column(0))
                              ->Value(0),
                          0);
            }
        }
    }
}

// Force the production bulk_subscript path even with populated growing fields.
class OwnedJsonSegment : public SegmentGrowingImpl {
 public:
    using SegmentGrowingImpl::SegmentGrowingImpl;
    std::shared_ptr<ColumnInterface>
    GetColumn(FieldId) const override {
        return nullptr;
    }
};

class JsonGrepTest : public testing::Test, public GrepScanFixture {
 protected:
    using Rows = std::vector<std::string>;
    static constexpr auto reference =
        R"({"error_code":500,"message":"ok\nerror"})";
    // Same decoded keys. Escape the first 'e' to avoid a raw key match.
    static constexpr auto other = R"({"\u0065rror_code":200,"message":"ok"})";
    SchemaPtr original = std::make_shared<Schema>();

    void
    SetUp() override {
        original->AddField(FieldMeta(FieldName("pk"),
                                     FieldId(100),
                                     DataType::INT64,
                                     false,
                                     std::nullopt));
        original->set_primary_field_id(FieldId(100));
        schema = std::make_shared<Schema>();
        schema->AddField(FieldMeta((*original)[FieldId(100)]));
        schema->set_primary_field_id(FieldId(100));
        schema->AddField(FieldMeta(FieldName("payload"),
                                   FieldId(101),
                                   DataType::JSON,
                                   true,
                                   std::nullopt));
        DefaultValueType value;
        value.set_bytes_data("{}");
        schema->AddField(FieldMeta(FieldName("secondary"),
                                   FieldId(102),
                                   DataType::JSON,
                                   false,
                                   value));
        options.field_id = 101;
        options.limit = 100;
        options.batch_size = 128;
        options.max_regex_bytes = options.max_dfa_cache_bytes =
            options.max_result_bytes = 1048576;
    }

    void
    Growing(const Rows& rows,
            int null_row = -1,
            bool owned = false,
            const Rows& secondary = {}) {
        auto data = text_test::DataGen(original, rows.size());
        for (int id : {101, 102}) {
            auto* field = data.raw_->add_fields_data();
            field->set_field_id(id);
            field->set_type(
                static_cast<proto::schema::DataType>(DataType::JSON));
            auto* scalars = field->mutable_scalars();
            for (int i = 0; i < rows.size(); ++i) {
                scalars->mutable_json_data()->add_data(id == 101 ? rows[i]
                                                       : secondary.empty()
                                                           ? "{}"
                                                           : secondary[i]);
                if (id == 101)
                    scalars->add_valid_data(i != null_row);
            }
        }
        auto config = SegcoreConfig::default_config();
        config.set_chunk_rows(64);
        std::unique_ptr<SegmentGrowing> growing;
        if (owned)
            growing = std::make_unique<OwnedJsonSegment>(
                schema, empty_index_meta, config, 0);
        else
            growing = CreateGrowingSegment(schema, empty_index_meta, 0, config);
        auto start = growing->PreInsert(rows.size());
        growing->Insert(start,
                        rows.size(),
                        data.row_ids_.data(),
                        data.timestamps_.data(),
                        data.owner);
        segment = std::move(growing);
    }

    std::vector<int64_t>
    Match(const std::vector<int64_t>& offsets,
          std::string_view pointer,
          const std::string& pattern = "hit",
          int expected = Success,
          folly::CancellationSource* cancel = nullptr) {
        auto result = Scan(offsets, pattern, expected, cancel, {}, pointer);
        details.clear();
        std::vector<int64_t> positions;
        if (result) {
            auto indices =
                std::static_pointer_cast<arrow::Int64Array>(result->column(0));
            auto json =
                std::static_pointer_cast<arrow::BinaryArray>(result->column(1));
            for (int i = 0; i < result->num_rows(); ++i) {
                positions.push_back(indices->Value(i));
                details.push_back(nlohmann::json::parse(json->GetString(i)));
            }
        }
        return positions;
    }

    std::vector<nlohmann::json> details;

    void
    CheckReference() {
        for (int id : {101, 102}) {
            options.field_id = id;
            std::vector<int64_t> expected{id - 101};
            ASSERT_EQ(Match({0, 1}, "", "error"), expected);
            EXPECT_EQ(
                details.at(0),
                nlohmann::json::parse(
                    R"({"items":[{"type":"match","line_number":1,"absolute_offset":0,"starts":[2,33],"ends":[7,38],"text":"{\"error_code\":500,\"message\":\"ok\\nerror\"}"}]})"));
            options.result_mode = 1;
            ASSERT_EQ(Match({0, 1}, "", "error"), expected);
            EXPECT_EQ(details.at(0), nlohmann::json::parse(R"({"count":1})"));
            options.result_mode = 0;
            ASSERT_EQ(Match({0, 1}, "/message", "error"), expected);
            EXPECT_EQ(
                details.at(0),
                nlohmann::json::parse(
                    R"({"items":[{"type":"match","line_number":2,"absolute_offset":3,"starts":[0],"ends":[5],"text":"error"}]})"));
            EXPECT_TRUE(Match({0, 1}, "/message", "error_code").empty());
            options.only_matching = 1;
            options.max_columns = 5;
            ASSERT_EQ(Match({0, 1}, "", "error"), expected);
            const auto& items = details.at(0).at("items");
            ASSERT_EQ(items.size(), 2);
            EXPECT_EQ(items[1]["absolute_offset"], 33);
            EXPECT_EQ(items[1]["text"], "error");
            options.only_matching = 0;
            options.max_columns = 0;
        }
        options.field_id = 101;
    }

    void
    Sealed(bool vortex) {
        binlogs = storage::LocalDirectory::CreateOwned(
            TestLocalPath, "grep-json-XXXXXX", "Grep JSON test");
        auto sealed = std::make_unique<ChunkedSegmentSealedImpl>(
            schema, nullptr, SegcoreConfig::default_config(), 710202);
        for (int id : {101, 102}) {
            FieldId field(id);
            const auto& meta = (*schema)[field];
            auto name = std::to_string(id);
            auto props = std::make_shared<milvus_storage::api::Properties>();
            (*props)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
            (*props)[PROPERTY_FS_ROOT_PATH] = std::string("/");
            auto arrow_schema = arrow::schema(
                {arrow::field(name, arrow::binary(), meta.is_nullable())});
            std::vector<std::unique_ptr<Chunk>> chunks;
            std::vector<VortexColumn::FileInfo> files;
            for (int start : {0, 2}) {
                arrow::BinaryBuilder builder;
                ASSERT_TRUE(builder.Append(id == 101 ? reference : other).ok());
                ASSERT_TRUE(
                    (start && id == 101
                         ? builder.AppendNull()
                         : builder.Append(id == 101 ? other : reference))
                        .ok());
                auto array = builder.Finish().ValueOrDie();
                if (!vortex) {
                    chunks.push_back(create_chunk(meta, {array}, false));
                    continue;
                }
                const auto path = binlogs->Path() + "/" + name + "_" +
                                  std::to_string(start) + ".vx";
                auto writer =
                    milvus_storage::vortex::VortexFileWriter::Open(
                        std::make_shared<arrow::fs::LocalFileSystem>(),
                        arrow_schema,
                        path,
                        props)
                        .ValueOrDie();
                ASSERT_TRUE(writer
                                ->Write(arrow::RecordBatch::Make(
                                    arrow_schema, 2, {array}))
                                .ok());
                ASSERT_TRUE(writer->Flush().ok());
                files.push_back(writer->Close().ValueOrDie());
            }
            std::shared_ptr<ChunkStorage> column;
            if (vortex) {
                auto group = std::make_shared<VortexColumnGroup>(
                    files,
                    props,
                    Rows{name},
                    1,
                    CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                    nullptr);
                column = std::make_shared<VortexColumn>(
                    field, meta, name, std::move(group));
            } else {
                auto slot =
                    cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
                        std::make_unique<TestChunkTranslator>(
                            std::vector<int64_t>{2, 2},
                            "grep_json_" + name,
                            std::move(chunks)),
                        nullptr);
                column = std::make_shared<ChunkedVariableColumn<Json>>(
                    std::move(slot), meta);
            }
            auto current = sealed->TestGetPublishedStateSnapshot();
            auto runtime = sealed->TestCloneMutableRuntimeResourceState();
            ChunkedSegmentSealedImpl::StateDelta initial;
            initial.runtime = sealed->TestFreezeRuntimeResourceState(runtime);
            auto staged = sealed->TestBuildNextPublishedState(current, initial);
            ChunkedSegmentSealedImpl::StateDelta delta;
            sealed->TestStageLoadFieldDataThenPublish(field,
                                                      column,
                                                      4,
                                                      DataType::JSON,
                                                      schema,
                                                      runtime,
                                                      staged.get(),
                                                      current,
                                                      delta,
                                                      [] {});
        }
        segment = std::move(sealed);
    }
};

TEST_F(JsonGrepTest, InputContract) {
    std::map<std::string, std::string> params;
    schema->AddField(FieldMeta(FieldName("text"),
                               FieldId(103),
                               DataType::VARCHAR,
                               65536,
                               true,
                               false,
                               false,
                               params,
                               std::nullopt));
    segment = CreateGrowingSegment(schema, empty_index_meta);
    CGrepScanRequest request{};
    request.options = options;
    request.json_pointer_bytes = 1;
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = ScanGrep(segment.get(),
                           nullptr,
                           nullptr,
                           &request,
                           &out_schema,
                           &out_array,
                           nullptr);
    ASSERT_EQ(status.error_code, UnexpectedError);
    EXPECT_NE(std::string_view(status.error_msg).find("non-null json_pointer"),
              std::string_view::npos);
    free(const_cast<char*>(status.error_msg));

    for (bool zero : {false, true}) {
        options.has_max_count = zero;
        options.max_count = 0;
        options.field_id = 100;
        Match({0}, "", "hit", UnexpectedError);
        Match({0}, "/a", "hit", UnexpectedError);
        options.field_id = 103;
        Match({0}, "/message", "hit", UnexpectedError);
        options.field_id = 101;
        for (auto pointer : std::initializer_list<std::string_view>{
                 "message", "/a~2b", "/a~", std::string_view("/a\0b", 4)}) {
            Match({0}, pointer, "hit", UnexpectedError);
        }
    }
}

TEST(JsonPathProjectorTest, RawKeyEscapes) {
    struct Case {
        std::string_view json;
        std::string_view pointer;
        std::optional<std::string_view> expected;
    };
    const Case cases[] = {
        {R"({"a":"hit"})", R"(/a":)", std::nullopt},
        {R"({"a":"wrong","a\":":"right"})", R"(/a":)", "right"},
        {R"({"a\"b":"quoted"})", R"(/a"b)", "quoted"},
        {R"({"a\"b":"quoted"})", R"(/a\)", std::nullopt},
        {R"({"a\\":"backslash"})", R"(/a\)", "backslash"},
        {R"({"a\"b":"quoted","a\\\"b":"different"})", R"(/a\"b)", "different"},
        {R"({"items":[{"a~/\"":"ok"}]})", R"(/items/0/a~0~1")", "ok"},
        {R"({"m":"ok","a\"b":"quoted","x":184467440737095516160})",
         R"(/a"b)",
         "quoted"},
    };
    for (const auto& tc : cases) {
        SCOPED_TRACE(std::string(tc.json));
        milvus::grep::JsonPathProjector projector(tc.pointer);
        ASSERT_EQ(projector.Append(tc.json, false), tc.expected.has_value());
        std::vector<std::string_view> texts;
        projector.Finish(texts);
        if (tc.expected) {
            ASSERT_EQ(texts.size(), 1);
            EXPECT_EQ(texts.front(), *tc.expected);
        } else {
            EXPECT_TRUE(texts.empty());
        }
    }
}

TEST_F(JsonGrepTest, GrowingAndOwned) {
    for (bool owned : {false, true}) {
        Growing(
            {reference, other, reference}, 2, owned, {other, reference, other});
        CheckReference();
        EXPECT_TRUE(Match({2}, "", "error").empty());
        EXPECT_TRUE(Match({2}, "/message", "error").empty());
    }
}

TEST_F(JsonGrepTest, ChunkedAndVortex) {
    for (bool vortex : {false, true}) {
        Sealed(vortex);
        CheckReference();
        for (auto pointer : {"", "/message"}) {
            EXPECT_EQ(Match({3, 0, 2, 1, 0}, pointer, "error"),
                      (std::vector<int64_t>{1, 2, 4}));
        }
        segment.reset();
    }
}

TEST_F(JsonGrepTest, ScanIgnoresJsonNgram) {
    Sealed(false);
    uint8_t valid = 7;
    auto opened = test::expr_index::BuildIndex(
        FieldId(101),
        DataType::JSON,
        "NGRAM",
        {test::expr_index::JsonField(
            {reference, other, reference, "{}"}, true, &valid)},
        Config{{"min_gram", 3},
               {"max_gram", 4},
               {"json_path", "/message"},
               {"json_cast_type", "VARCHAR"}});
    int opens = 0;
    test::expr_index::DecorateIndex(opened,
                                    [&](index::IIndexReaderBasePtr reader) {
                                        ++opens;
                                        return reader;
                                    });
    test::expr_index::InstallIndex(
        *dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get()),
        FieldId(101),
        DataType::JSON,
        std::move(opened));
    opens = 0;
    CheckReference();
    EXPECT_EQ(opens, 0);
}

TEST_F(JsonGrepTest, PointerTokensAndObjectKeys) {
    Growing({R"({"events":[{"msg":"hit"}]})",
             R"({"0":"hit","01":"hit","-":"hit"})",
             R"(["hit","hit"])",
             R"({"a/b":{"~events":[{"msg":"hit"}]}})",
             R"({"~1":"hit","/":"miss"})",
             R"({"\u0061":"hit"})",
             R"({"m":"first","m":"second"})",
             R"({"":{"":"hit"}})",
             R"({"a\/b":{"~events":[{"msg":"hit"}]}})"});
    EXPECT_EQ(Match({0}, "/events/0/msg"), std::vector<int64_t>{0});
    EXPECT_EQ(Match({1, 2}, "/0"), (std::vector<int64_t>{0, 1}));
    for (auto pointer : {"/01", "/-"})
        EXPECT_EQ(Match({1, 2}, pointer), std::vector<int64_t>{0});
    for (auto pointer :
         {"/+0", "/-1", "/0x", "/18446744073709551616", "/2", "/"})
        EXPECT_TRUE(Match({2}, pointer).empty());
    // Json::at() uses raw find_field() matching (aligned with Raw Filter),
    // so escaped keys such as \/ or \u0061 are not unescaped during lookup.
    EXPECT_EQ(Match({3, 8}, "/a~1b/~0events/0/msg"), std::vector<int64_t>{0});
    EXPECT_EQ(Match({4}, "/~01"), std::vector<int64_t>{0});
    EXPECT_TRUE(Match({5}, "/a").empty());
    EXPECT_EQ(Match({6}, "/m", "first"), std::vector<int64_t>{0});
    EXPECT_TRUE(Match({6}, "/m", "second").empty());
    EXPECT_EQ(Match({7}, "//"), std::vector<int64_t>{0});
}

TEST_F(JsonGrepTest, NullEmptyAndWrongTypes) {
    Growing({"null",
             "",
             R"({"m":""})",
             R"({"m":null})",
             R"({"m":123})",
             R"({"m":true})",
             R"({"m":{}})",
             R"({"m":[]})",
             "{}",
             R"({"m":"hit"})",
             R"("hit")",
             "123",
             "false"},
            9);
    EXPECT_EQ(Match({0, 1, 9}, "", "null"), std::vector<int64_t>{0});
    EXPECT_TRUE(Match({0, 1, 9}, "", "^$").empty());
    for (auto pattern : {"^$", "", "^.*$"})
        EXPECT_TRUE(
            Match({0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, "/m", pattern)
                .empty());
    EXPECT_TRUE(Match({2, 3, 4, 5, 6, 7}, "/m/x", ".*").empty());

    // Like empty VARCHAR, empty input has no lines but consumes one scan row.
    Growing({"", R"({"m":""})", R"({"m":"hit"})"});
    options.batch_size = 1;
    options.max_scan_rows = 1;
    EXPECT_TRUE(Match({0, 2}, "").empty());
    EXPECT_TRUE(Match({1, 2}, "/m").empty());
    EXPECT_EQ(Match({0, 2}, "/m"), std::vector<int64_t>{1});
}

TEST_F(JsonGrepTest, DecodedByteCoordinates) {
    Growing({"{\r\n  \"m\": \"\\u4e2d文\\u0000hit\\r\\nhit\"\r\n}"});
    ASSERT_EQ(Match({0}, "/m"), std::vector<int64_t>{0});
    EXPECT_EQ(
        details.at(0),
        nlohmann::json::parse(
            R"({"items":[{"type":"match","line_number":1,"absolute_offset":0,"starts":[7],"ends":[10],"text":"中文\u0000hit\r\n"},{"type":"match","line_number":2,"absolute_offset":12,"starts":[0],"ends":[3],"text":"hit"}]})"));
    ASSERT_EQ(Match({0}, ""), std::vector<int64_t>{0});
    EXPECT_EQ(details.at(0)["items"][0]["line_number"], 2);
    EXPECT_EQ(details.at(0)["items"][0]["absolute_offset"], 3);
}

TEST_F(JsonGrepTest, SelectionAndScanThreshold) {
    Growing({"{}",
             R"({"m":"hit"})",
             R"({"m":"hit"})",
             R"({"m":"hit"})",
             R"({"m":123})"},
            2);
    EXPECT_EQ(Match({3, 0, 3, 1}, "/m"), (std::vector<int64_t>{0, 2, 3}));
    element_counts = {1, 10, 3, 1};
    options.limit = 4;
    EXPECT_EQ(Match({3, 0, 3, 1}, "/m"), (std::vector<int64_t>{0, 2}));
    element_counts.clear();
    options.batch_size = 1;
    options.max_scan_rows = 1;
    EXPECT_EQ(Match({2, 0, 4, 1, 3}, "/m"), std::vector<int64_t>{3});
}

TEST_F(JsonGrepTest, GrowingStopsAtBlockAndChecksLookahead) {
    Growing(Rows(128, reference));
    options.max_scan_rows = 1;
    for (auto pointer : {"", "/message"}) {
        EXPECT_EQ(Match({63, 64, 0}, pointer, "error"),
                  std::vector<int64_t>{0});
        Match({63, 128}, pointer, "error", UnexpectedError);
        EXPECT_EQ(Match({63, 64, 128}, pointer, "error"),
                  std::vector<int64_t>{0});
    }
}

TEST_F(JsonGrepTest, ArenaGrowthAndOversizedRow) {
    const auto large =
        R"({"m":")" + std::string(4 * 1024 * 1024, 'x') + R"(hit"})";
    Growing({R"({"m":"hit"})", large, R"({"m":"hit again"})"});
    options.result_mode = 1;
    options.max_scan_rows = 1;
    EXPECT_EQ(Match({1, 0}, "/m"), std::vector<int64_t>{0});
    EXPECT_EQ(Match({0, 1, 2}, "/m"), (std::vector<int64_t>{0, 1}));
    options.max_scan_rows = 0;
    EXPECT_EQ(Match({1, 0, 1, 2}, "/m"), (std::vector<int64_t>{0, 1, 2, 3}));
}

TEST_F(JsonGrepTest, TraversalErrorsAndUnvisitedSiblings) {
    Growing({R"({"message":"\z"})",
             R"({"message":"\uD800"})",
             R"({"message":"a)",
             R"({"message":"hit","bad":tru})",
             R"({"\uD800":"hit"})",
             R"({"\z":"hit"})",
             R"({"message":[1 2]})",
             std::string("{\"message\":\"") + char(0xff) + "\"}"});
    options.batch_size = 1;
    for (auto row : {0, 1, 2, 7})
        Match({3, row}, "/message", "hit", DataFormatBroken);
    Match({6}, "/message/1", "hit", DataFormatBroken);
    // Skipped keys are compared raw by find_field(), so their escapes stay unparsed.
    EXPECT_TRUE(Match({4, 5}, "/message", "hit").empty());
    EXPECT_EQ(Match({3}, "/message"), std::vector<int64_t>{0});
    EXPECT_EQ(Match({0}, "", "message"), std::vector<int64_t>{0});
}

TEST_F(JsonGrepTest, EscapedOutputBudget) {
    Growing({R"({"m":"hit"})",
             nlohmann::json{{"m", std::string(1024, '\\') + "hit"}}.dump()});
    options.batch_size = 1;
    options.max_result_bytes = 1800;
    Match({0, 1}, "/m", "hit", InvalidParameter);
}

TEST_F(JsonGrepTest, SparseCancellation) {
    Growing({"{}"});
    folly::CancellationSource source;
    options.batch_size = 65536;
    int batches = 0;
    auto previous = grep::SetSegmentGrepBatchObserverForTesting([&] {
        if (++batches == 2)
            source.requestCancellation();
    });
    auto restore = folly::makeGuard([&] {
        grep::SetSegmentGrepBatchObserverForTesting(std::move(previous));
    });
    Match(std::vector<int64_t>(200000, 0),
          "/missing",
          "hit",
          FollyCancel,
          &source);
    EXPECT_EQ(batches, 2);
}

// Expose an evolved read schema while the physical snapshot still contains
// only the original PK. Reopen itself installs default-filled columns.
class LegacyJsonSegment : public ChunkedSegmentSealedImpl {
 public:
    using ChunkedSegmentSealedImpl::ChunkedSegmentSealedImpl;
    SchemaPtr read_schema;
    SchemaPtr
    get_schema_snapshot() const override {
        return read_schema ? read_schema
                           : ChunkedSegmentSealedImpl::get_schema_snapshot();
    }
};

TEST_F(JsonGrepTest, SchemaEvolution) {
    auto legacy = std::make_unique<LegacyJsonSegment>(
        original, empty_index_meta, SegcoreConfig::default_config(), 710203);
    auto* sealed = legacy.get();
    ASSERT_NO_FATAL_FAILURE(LoadLegacySegment(original, std::move(legacy)));
    sealed->read_schema = schema;
    for (bool reopened : {false, true}) {
        if (reopened) {
            sealed->read_schema.reset();
            sealed->Reopen(schema);
        }
        for (int id : {101, 102}) {
            options.field_id = id;
            EXPECT_EQ(sealed->CaptureReadSnapshot()->GetColumn(FieldId(id)) !=
                          nullptr,
                      reopened);
            EXPECT_TRUE(Match({0, 1}, "/message", ".*").empty());
            if (id == 101)
                EXPECT_TRUE(Match({0, 1}, "", ".*").empty());
            else
                EXPECT_EQ(Match({0, 1}, "", R"(\{\})"),
                          (std::vector<int64_t>{0, 1}));
        }
    }
}

TEST_P(GrepScanTest, DefaultFilledTextWithoutLobPath) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    // A pre-TEXT segment has no manifest or TEXT binlog. Schema evolution
    // must fill the new column with NULLs without requiring a LOB directory.
    auto old_schema = std::make_shared<Schema>();
    old_schema->AddField(FieldMeta((*schema)[FieldId(100)]));
    old_schema->set_primary_field_id(FieldId(100));
    ASSERT_NO_FATAL_FAILURE(LoadLegacySegment(old_schema));
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    sealed->Reopen(schema);
    const auto state = sealed->ToPublishedState(sealed->CaptureReadSnapshot());
    ASSERT_FALSE(state->load_info->HasManifestPath());
    ASSERT_EQ(state->runtime->text_lob_paths.count(FieldId(101)), 0);
    ASSERT_TRUE(sealed->HasFieldData(FieldId(101)));

    const int64_t offsets[] = {0, 1, 2, 3};
    ChunkedSegmentSealedImpl::TextReadWindow window{4};
    auto batch = sealed
                     ->bulk_subscript_text_views_async_from_state(
                         state, nullptr, FieldId(101), offsets, 4, &window)
                     .get();
    EXPECT_EQ(batch.validity, (std::vector<uint8_t>{0, 0, 0, 0}));
    EXPECT_EQ(batch.payload.values.size(), 4);
    EXPECT_EQ(window.rows_read, 4);
    EXPECT_EQ(window.lob_rows_read, 0);

    options.batch_size = 2;
    auto result = Scan({0, 1, 2, 3}, ".*");
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->num_rows(), 0);
}

TEST_P(GrepScanTest, LobReferenceWithoutLobPathStillFails) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    const uint8_t uuid[16] = {};
    const auto ref = milvus_storage::lob_column::EncodeLOBReference(uuid, 0);
    auto data = text_test::DataGen(schema, 1);
    data.raw_->mutable_fields_data(1)
        ->mutable_scalars()
        ->mutable_string_data()
        ->set_data(
            0,
            std::string(reinterpret_cast<const char*>(ref.data()), ref.size()));
    segment.reset();
    binlogs = data.binlogs;
    segment = text_test::CreateSealedWithFieldDataLoaded(schema, data);
    const auto state = ChunkedSegmentSealedImpl::ToPublishedState(
        segment->CaptureReadSnapshot());
    ASSERT_EQ(state->runtime->text_lob_paths.count(FieldId(101)), 0);
    Scan({0},
         "timeout",
         ErrorCode::UnexpectedError,
         nullptr,
         {"TEXT field 101 has no LOB path"});
}

TEST_P(GrepScanTest, AllInlineTextViewsAreZeroCopyAndOutliveOffsets) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    const std::vector<std::string> texts = {
        "inline row 0 timeout",
        "",
        "inline row 2 quiet",
        "inline row 3 timeout",
    };
    const std::vector<bool> validity = {true, true, false, true};
    ASSERT_NO_FATAL_FAILURE(LoadLobText(texts, validity));

    auto cached = GetGlobalTextColumnCache().GetOrCreateReader(
        lob_files->Path() + "/lobs",
        std::make_shared<arrow::fs::LocalFileSystem>(),
        std::make_shared<const milvus_storage::api::Properties>());
    auto original = cached->reader;
    auto observed = std::make_shared<LookaheadLobReader>(original);
    observed->Release();
    cached->reader = observed;
    auto restore =
        folly::makeGuard([&] { cached->reader = std::move(original); });

    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    const auto state = sealed->ToPublishedState(sealed->CaptureReadSnapshot());
    TextReadBatch views;
    ChunkedSegmentSealedImpl::TextReadWindow window{4};
    {
        auto offsets = std::make_unique<std::vector<int64_t>>(
            std::initializer_list<int64_t>{3, 1, 2, 0});
        views = sealed
                    ->bulk_subscript_text_views_async_from_state(
                        state,
                        nullptr,
                        FieldId(101),
                        offsets->data(),
                        static_cast<int64_t>(offsets->size()),
                        &window)
                    .get();
    }
    EXPECT_EQ(observed->calls, 0);
    EXPECT_EQ(window.rows_read, 4);
    EXPECT_EQ(window.lob_rows_read, 0);
    ASSERT_EQ(views.payload.values.size(), 4);
    EXPECT_EQ(views.payload.owners.size(), 1);
    EXPECT_EQ(views.payload.values[0], texts[3]);
    EXPECT_EQ(views.payload.values[1], texts[1]);
    EXPECT_FALSE(views.validity[2]);
    EXPECT_EQ(views.payload.values[3], texts[0]);

    options.batch_size = 1;
    options.limit = 1;
    auto limited = Scan({0, 1, 2, 3});
    ASSERT_NE(limited, nullptr);
    ASSERT_EQ(limited->num_rows(), 1);
    EXPECT_EQ(observed->calls, 0);
}

TEST_P(GrepScanTest, NgramMaterializationPreservesPositionsAcrossGaps) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    std::vector<std::string> texts(96, std::string(80, 'x') + " quiet");
    // False positives precede matches separated by rejected input ranges.
    for (int i = 0; i < 16; ++i)
        texts[i] = "end " + std::string(80, 'x') + " timeout";
    for (auto i : {0, 32, 64})
        texts[i] = "timeout " + std::string(80, 'x') + " end";
    const std::vector<bool> valid(texts.size(), true);
    LoadLobText(texts, valid);
    auto probe = AttachNgram(texts, valid);
    options.batch_size = 16;
    options.limit = 3;
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    auto result = Scan(offsets, "timeout.*end");
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->num_rows(), 3);
    EXPECT_EQ(probe->queries, 1);
    auto positions =
        std::static_pointer_cast<arrow::Int64Array>(result->column(0));
    EXPECT_EQ(positions->Value(0), 0);
    EXPECT_EQ(positions->Value(1), 32);
    EXPECT_EQ(positions->Value(2), 64);
}

TEST_P(GrepScanTest, SmallNgramLimitUsesRegularReadBatches) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    for (int mode : {0, 1, 2}) {
        SCOPED_TRACE(mode);  // dense LOB, sparse NGRAM, inline prefix
        std::vector<std::string> texts(96, std::string(80, 'x') + " timeout");
        if (mode == 1) {
            for (int i = 0; i < 96; ++i)
                if (i % 4 != 0)
                    texts[i] = std::string(80, 'x') + " quiet";
        } else if (mode == 2) {
            for (int i = 0; i < 3; ++i) texts[i] = "timeout";
        }
        const std::vector<bool> valid(texts.size(), true);
        LoadLobText(texts, valid);
        auto probe = AttachNgram(texts, valid);
        auto cached = GetGlobalTextColumnCache().GetOrCreateReader(
            lob_files->Path() + "/lobs",
            std::make_shared<arrow::fs::LocalFileSystem>(),
            std::make_shared<const milvus_storage::api::Properties>());
        auto original = cached->reader;
        auto observed = std::make_shared<LookaheadLobReader>(original);
        observed->Release();
        cached->reader = observed;
        auto restore =
            folly::makeGuard([&] { cached->reader = std::move(original); });
        options.batch_size = 16;
        options.limit = 3;
        std::vector<int64_t> offsets(texts.size());
        std::iota(offsets.begin(), offsets.end(), 0);
        auto result = Scan(offsets);
        ASSERT_NE(result, nullptr);
        ASSERT_EQ(result->num_rows(), 3);
        EXPECT_EQ(probe->queries, 1);
        EXPECT_EQ(observed->calls, 2);
        // Dense: two full batches. Sparse: all 24 candidates. Inline prefix:
        // 13 LOBs in the first batch and 16 in the adaptive lookahead batch.
        EXPECT_EQ(observed->rows.size(), mode == 0 ? 32 : mode == 1 ? 24 : 29);
        auto positions =
            std::static_pointer_cast<arrow::Int64Array>(result->column(0));
        for (int i = 0; i < 3; ++i)
            EXPECT_EQ(positions->Value(i), mode == 1 ? 4 * i : i);
    }
}

TEST_P(GrepScanTest, SmallNgramLimitPipelinesPartialOrZeroHitBatches) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    for (bool partial_hit : {true, false}) {
        SCOPED_TRACE(partial_hit);
        std::vector<std::string> texts(
            128, "timeout " + std::string(80, 'x') + " end");
        // NGRAM admits these wrong-order literals; exact matching proves they miss.
        if (partial_hit) {
            for (int i : {2, 3})
                texts[i] = "end " + std::string(80, 'x') + " timeout";
        } else {
            for (int i = 0; i < 16; ++i)
                texts[i] = "end " + std::string(80, 'x') + " timeout";
        }
        const std::vector<bool> valid(texts.size(), true);
        LoadLobText(texts, valid);
        auto probe = AttachNgram(texts, valid);
        auto cached = GetGlobalTextColumnCache().GetOrCreateReader(
            lob_files->Path() + "/lobs",
            std::make_shared<arrow::fs::LocalFileSystem>(),
            std::make_shared<const milvus_storage::api::Properties>());
        auto original = cached->reader;
        auto observed = std::make_shared<LookaheadLobReader>(original);
        observed->Release();
        cached->reader = observed;
        auto restore =
            folly::makeGuard([&] { cached->reader = std::move(original); });
        options.batch_size = 16;
        options.limit = 4;
        options.max_scan_rows = 0;
        std::vector<int64_t> offsets(texts.size());
        std::iota(offsets.begin(), offsets.end(), 0);
        auto result = Scan(offsets, "timeout.*end");
        ASSERT_NE(result, nullptr);
        ASSERT_EQ(result->num_rows(), 4);
        EXPECT_EQ(probe->queries, 1);
        // A partial-hit first batch fills the quota; its lookahead is drained.
        // A zero-hit first batch expands lookahead to five batches.
        EXPECT_EQ(observed->calls, partial_hit ? 2 : 7);
        EXPECT_EQ(observed->rows.size(), partial_hit ? 2 * 16 : 7 * 16);
        auto positions =
            std::static_pointer_cast<arrow::Int64Array>(result->column(0));
        if (partial_hit) {
            EXPECT_EQ(positions->Value(0), 0);
            EXPECT_EQ(positions->Value(1), 1);
            EXPECT_EQ(positions->Value(2), 4);
            EXPECT_EQ(positions->Value(3), 5);
        } else {
            for (int i = 0; i < 4; ++i) EXPECT_EQ(positions->Value(i), 16 + i);
            const auto calls_before = observed->calls;
            const auto rows_before = observed->rows.size();
            options.max_scan_rows = 1;
            auto stopped = Scan(offsets, "timeout.*end");
            ASSERT_NE(stopped, nullptr);
            EXPECT_EQ(stopped->num_rows(), 0);
            EXPECT_EQ(observed->calls - calls_before, 1);
            EXPECT_EQ(observed->rows.size() - rows_before, 16);
        }
    }
}

TEST_P(GrepScanTest, TextReadPipelineAcrossRoutesAndLimits) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT only";

    for (int mode : {0, 1, 2, 3, 4}) {
        // No index; non-prunable pattern; limit == batch_size; limit > batch_size.
        // The last mode uses NGRAM with limit < batch_size.
        SCOPED_TRACE(mode);
        std::vector<std::string> texts(96, std::string(80, 'x') + " timeout");
        const std::vector<bool> valid(texts.size(), true);
        LoadLobText(texts, valid);
        std::shared_ptr<NgramProbe> probe;
        if (mode != 0)
            probe = AttachNgram(texts, valid);
        auto cached = GetGlobalTextColumnCache().GetOrCreateReader(
            lob_files->Path() + "/lobs",
            std::make_shared<arrow::fs::LocalFileSystem>(),
            std::make_shared<const milvus_storage::api::Properties>());
        auto original = cached->reader;
        auto observed = std::make_shared<LookaheadLobReader>(original);
        observed->Release();
        cached->reader = observed;
        auto restore =
            folly::makeGuard([&] { cached->reader = std::move(original); });
        options.batch_size = 16;
        options.limit = mode == 2 ? 16 : mode == 3 ? 17 : 3;
        std::vector<int64_t> offsets(texts.size());
        std::iota(offsets.begin(), offsets.end(), 0);
        auto result = Scan(offsets, mode == 1 ? "^" : "timeout");
        ASSERT_NE(result, nullptr);
        EXPECT_EQ(result->num_rows(), options.limit);
        EXPECT_EQ(observed->calls, mode == 3 ? 6 : 2);
        EXPECT_EQ(observed->rows.size(), mode == 3 ? 96 : 32);
        if (probe)
            EXPECT_EQ(probe->queries, mode >= 2 ? 1 : 0);
    }
}

TEST_P(GrepScanTest, SmallLimitExpandsLookaheadOnZeroMatch) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT)
        GTEST_SKIP() << "sealed TEXT async reads";

    std::vector<std::string> texts;
    for (int i = 0; i < 12; ++i) {
        texts.push_back(std::string(4096, 'x') +
                        (i >= 6 ? "\ntimeout" : "\nquiet"));
    }
    std::vector<int64_t> offsets(texts.size());
    std::iota(offsets.begin(), offsets.end(), 0);
    for (bool indexed : {false, true}) {
        SCOPED_TRACE(indexed);
        LoadLobText(texts, std::vector<bool>(texts.size(), true));
        if (indexed)
            AttachNgram(texts, std::vector<bool>(texts.size(), true));

        options.batch_size = 2;
        options.limit = 2;
        auto result = Scan(offsets);
        ASSERT_NE(result, nullptr);
        ASSERT_EQ(result->num_rows(), 2);
        auto positions =
            std::static_pointer_cast<arrow::Int64Array>(result->column(0));
        EXPECT_EQ(positions->Value(0), 6);
        EXPECT_EQ(positions->Value(1), 7);
    }
}

TEST_P(GrepScanTest, FileTextFailureStillOccursDuringPrefetch) {
    if (std::get<0>(GetParam()) || std::get<1>(GetParam()) != DataType::TEXT) {
        GTEST_SKIP() << "sealed internal TEXT only";
    }
    using namespace milvus_storage::lob_column;
    const auto inline_value = EncodeInlineText("timeout");
    const uint8_t uuid[16] = {};
    const auto file_ref = EncodeLOBReference(uuid, 0);
    const std::vector<std::string> stored = {
        {reinterpret_cast<const char*>(inline_value.data()),
         inline_value.size()},
        {reinterpret_cast<const char*>(file_ref.data()), file_ref.size()}};
    Load(stored, {true, true}, {}, false);
    const int64_t offsets[] = {0, 1};
    int expected_error = Success;
    try {
        milvus::OpContext ctx;
        const auto snapshot = segment->CaptureReadSnapshot();
        const auto schema_snapshot = segment->get_schema_snapshot();
        BulkSubscriptWithSnapshot(segment.get(),
                                  snapshot,
                                  &ctx,
                                  FieldId(101),
                                  (*schema_snapshot)[FieldId(101)],
                                  offsets,
                                  2);
    } catch (const SegcoreError& error) {
        expected_error = error.get_error_code();
    }
    ASSERT_NE(expected_error, Success);
    options.limit = 1;
    options.batch_size = 2;
    Scan({0, 1}, "timeout", expected_error);
    options.batch_size = 1;
    ASSERT_NE(Scan({0, 1}), nullptr);
    AttachNgram({"timeout", "timeout"}, {true, true});
    // The failed speculative candidate is ignored after either stopping rule,
    // but propagates with the same code when its batch is actually needed.
    ASSERT_NE(Scan({0, 1}), nullptr);
    options.limit = 100;
    options.max_scan_rows = 1;
    ASSERT_NE(Scan({0, 1}), nullptr);
    options.max_scan_rows = 0;
    Scan({0, 1}, "timeout", expected_error);
    options.batch_size = 2;
    options.limit = 1;
    // A bad LOB in the consumed batch fails even if an earlier inline row
    // would satisfy the result limit. Only unconsumed batches are ignored.
    Scan({0, 1}, "timeout", expected_error);
    // Null LOB references must not cause file reads.
    Load(stored, {true, false}, {}, false);
    options.batch_size = 2;
    ASSERT_NE(Scan({0, 1}), nullptr);
}

TEST_P(GrepScanTest, MaterializationBudgetUsesRealTextSizes) {
    if (!std::get<0>(GetParam())) {
        GTEST_SKIP() << "Legacy binlog fixture lacks size statistics; sealed "
                        "metadata is covered by TestLazyManifest";
    }
    Load({std::string(4096, 'x'), std::string(4096, 'y')}, {true, true});
    query::RetrievePlan plan(schema);
    plan.field_ids_ = {FieldId(101), TimestampFieldID};
    const auto average = segment->get_fields_avg_size(plan.field_ids_);
    ASSERT_EQ(average, 4096 + sizeof(int64_t));
    CSegmentInterface c_segment = segment.get();
    int32_t index = 0;
    int64_t offset = 0;
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    auto status = FillRetrieveFieldsOrdered(&c_segment,
                                            1,
                                            &plan,
                                            &index,
                                            &offset,
                                            1,
                                            512,
                                            &out_schema,
                                            &out_array,
                                            nullptr);
    EXPECT_EQ(status.error_code, InvalidParameter);
    EXPECT_EQ(out_schema.release, nullptr);
    EXPECT_EQ(out_array.release, nullptr);
    if (status.error_code != Success) {
        free(const_cast<char*>(status.error_msg));
    }
    // Only the selected row counts, not all rows in this segment.
    status = FillRetrieveFieldsOrdered(&c_segment,
                                       1,
                                       &plan,
                                       &index,
                                       &offset,
                                       1,
                                       average,
                                       &out_schema,
                                       &out_array,
                                       nullptr);
    ASSERT_EQ(status.error_code, Success) << status.error_msg;
    auto imported = arrow::ImportRecordBatch(&out_array, &out_schema);
    ASSERT_TRUE(imported.ok()) << imported.status().ToString();
    EXPECT_EQ((*imported)->num_rows(), 1);
}

TEST_P(GrepScanTest, ReadsTextLargerThanFormerInputBudget) {
    if (std::get<1>(GetParam()) != DataType::TEXT) {
        GTEST_SKIP() << "VARCHAR retains its schema length constraint";
    }
    Load({std::string(9 << 20, 'x') + "\ntimeout"}, {true});
    auto result = Scan({0});
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->num_rows(), 1);
}

TEST_P(GrepScanTest, ErrorsHaveNoPartialOutputs) {
    Scan({2}, "[", InvalidParameter);
    Scan({-1}, "timeout", UnexpectedError);
    options.max_result_bytes = 16;
    Scan({2}, "timeout", InvalidParameter);
    options.max_result_bytes = 1048576;
    folly::CancellationSource cancel;
    cancel.requestCancellation();
    Scan({2}, "timeout", FollyCancel, &cancel);
    // A failure must not poison later calls on the same segment.
    auto recovered = Scan({2});
    ASSERT_NE(recovered, nullptr);
    ASSERT_EQ(recovered->num_rows(), 1);
}

TEST_P(GrepScanTest, BudgetErrorsCarryConfigurationAndCause) {
    options.max_regex_bytes = 1;
    Scan({2},
         "[a-z]+",
         InvalidParameter,
         nullptr,
         {"function.grep.maxRegexBytes=1 bytes",
          "compiled regex exceeds size limit of 1"});
    options.max_regex_bytes = 1048576;
    options.max_result_bytes = 1;
    Scan({2},
         "timeout",
         InvalidParameter,
         nullptr,
         {"quotaAndLimits.limits.maxOutputSize=1 bytes",
          "resource limit exceeded: ResultBytes"});
    options.max_result_bytes = 128;
    Scan({2},
         "timeout",
         InvalidParameter,
         nullptr,
         {"quotaAndLimits.limits.maxOutputSize=128 bytes",
          "resource limit exceeded: ResultBytes"});
}

TEST_P(GrepScanTest, CumulativeResultBudget) {
    options.limit = 100;
    options.max_result_bytes = 1024;
    Scan(std::vector<int64_t>(100, 2), "timeout", InvalidParameter);
}

TEST_P(GrepScanTest, CancellationDuringExecution) {
    Load(std::vector<std::string>(20000, std::string(512, 'x')),
         std::vector<bool>(20000, true));
    std::vector<int64_t> offsets(20000);
    std::iota(offsets.begin(), offsets.end(), 0);
    folly::CancellationSource source;
    int batches = 0;
    auto previous = milvus::grep::SetSegmentGrepBatchObserverForTesting([&] {
        if (++batches == 2) {
            source.requestCancellation();
        }
    });
    auto restore = folly::makeGuard([&] {
        milvus::grep::SetSegmentGrepBatchObserverForTesting(
            std::move(previous));
    });
    Scan(offsets, "timeout", FollyCancel, &source);
    EXPECT_EQ(batches, 2);
}

TEST_P(GrepScanTest, OnlyReturnedDetailsRequireValidUtf8) {
    Load({"bad\xff\ntimeout", "bad\xff timeout"}, {true, true});
    auto normal = Scan({0});
    ASSERT_NE(normal, nullptr);
    ASSERT_EQ(normal->num_rows(), 1);
    auto lines = nlohmann::json::parse(
        std::static_pointer_cast<arrow::BinaryArray>(normal->column(1))
            ->GetString(0))["items"];
    ASSERT_EQ(lines.size(), 1);
    EXPECT_EQ(lines[0]["text"], "timeout");
    EXPECT_EQ(lines[0]["absolute_offset"], 5);
    auto miss = Scan({0, 1}, "absent");
    ASSERT_NE(miss, nullptr);
    EXPECT_EQ(miss->num_rows(), 0);
    Scan({0, 1}, "timeout", DataFormatBroken);
    options.before_context = 1;
    Scan({0}, "timeout", DataFormatBroken);
    for (uint32_t mode : {1u, 2u}) {
        options.result_mode = mode;
        auto summary = Scan({0, 1});
        ASSERT_NE(summary, nullptr);
        ASSERT_EQ(summary->num_rows(), 2);
        auto values =
            std::static_pointer_cast<arrow::BinaryArray>(summary->column(1));
        EXPECT_EQ(values->GetString(1), mode == 1 ? R"({"count":1})" : "{}");
    }
}
}  // namespace
}  // namespace milvus::segcore

namespace milvus::grep {
TEST(GrepBatchReader, StartsCurrentAndFiveReadAheadBatchesInOrder) {
    std::array<folly::Promise<int>, 6> promises;
    std::promise<void> started;
    size_t submissions = 0;
    GrepBatchReader<int> reader(
        [&]() -> std::optional<GrepBatchReader<int>::SubmittedBatch> {
            if (submissions == promises.size())
                return std::nullopt;
            const auto index = submissions++;
            return GrepBatchReader<int>::SubmittedBatch{
                folly::makeSemiFuture().deferValue([&, index](folly::Unit) {
                    auto future = promises[index].getSemiFuture();
                    if (index == 5)
                        started.set_value();
                    return future;
                }),
                true};
        });
    auto next = std::async(std::launch::async, [&] { return reader.Next(); });
    const auto status = started.get_future().wait_for(std::chrono::seconds(5));
    for (int i = 5; i >= 0; --i) promises[i].setValue(i);
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_EQ(next.get(), 0);
    for (int i = 1; i < 6; ++i) EXPECT_EQ(reader.Next(), i);
    EXPECT_FALSE(reader.Next());
}

TEST(GrepBatchReader, CapsLookaheadAtFiveBatches) {
    for (size_t budget : {size_t{6}, std::numeric_limits<size_t>::max()}) {
        SCOPED_TRACE(budget);
        int submissions = 0;
        GrepBatchReader<int> reader(
            [&]() -> std::optional<GrepBatchReader<int>::SubmittedBatch> {
                if (submissions == 10)
                    return std::nullopt;
                return GrepBatchReader<int>::SubmittedBatch{
                    folly::makeSemiFuture(submissions++), true};
            });
        EXPECT_EQ(reader.Next(budget), 0);
        EXPECT_EQ(submissions, 6);
        EXPECT_EQ(reader.Next(budget), 1);
        EXPECT_EQ(submissions, 7);
    }
}

TEST(GrepBatchReader, DefersSpeculativeFailureAndPreservesTypedErrors) {
    for (bool consume : {false, true}) {
        int submissions = 0;
        GrepBatchReader<int> reader(
            [&]() -> std::optional<GrepBatchReader<int>::SubmittedBatch> {
                if (++submissions == 1)
                    return GrepBatchReader<int>::SubmittedBatch{
                        folly::makeSemiFuture(1), true};
                throw SegcoreError(ErrorCode::StorageTransientError,
                                   "injected timeout");
            });
        EXPECT_EQ(reader.Next(), 1);
        if (consume) {
            try {
                reader.Next();
                FAIL() << "expected storage failure";
            } catch (const SegcoreError& e) {
                EXPECT_EQ(e.get_error_code(), ErrorCode::StorageTransientError);
            }
        }
        EXPECT_NO_THROW(reader.Close());
        EXPECT_FALSE(reader.Next());
    }
}

TEST(GrepBatchReader, CloseDrainsOutstandingRead) {
    folly::Promise<int> pending;
    int submissions = 0;
    GrepBatchReader<int> reader(
        [&]() -> std::optional<GrepBatchReader<int>::SubmittedBatch> {
            if (submissions == 2)
                return std::nullopt;
            if (++submissions == 1)
                return GrepBatchReader<int>::SubmittedBatch{
                    folly::makeSemiFuture(1), true};
            return GrepBatchReader<int>::SubmittedBatch{pending.getSemiFuture(),
                                                        true};
        });
    EXPECT_EQ(reader.Next(), 1);
    std::promise<void> entering;
    auto close = std::async(std::launch::async, [&] {
        entering.set_value();
        reader.Close();
    });
    entering.get_future().wait();
    EXPECT_EQ(close.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    pending.setException(
        SegcoreError(ErrorCode::FollyCancel, "injected cancel"));
    close.get();
    EXPECT_FALSE(reader.Next());
    EXPECT_EQ(submissions, 2);
}

TEST(GrepBatchReader, StopsLookaheadWhenBatchDisallowsMore) {
    int submissions = 0;
    GrepBatchReader<int> reader(
        [&]() -> std::optional<GrepBatchReader<int>::SubmittedBatch> {
            if (submissions == 3)
                return std::nullopt;
            const int value = submissions++;
            return GrepBatchReader<int>::SubmittedBatch{
                folly::makeSemiFuture(value), false};
        });
    EXPECT_EQ(reader.Next(), 0);
    EXPECT_EQ(submissions, 1);
    EXPECT_EQ(reader.Next(), 1);
    EXPECT_EQ(submissions, 2);
    EXPECT_EQ(reader.Next(), 2);
    EXPECT_EQ(submissions, 3);
    EXPECT_FALSE(reader.Next());
}

TEST(GrepBatchReader, RespectsDynamicPrefetchBudget) {
    int submissions = 0;
    GrepBatchReader<int> reader(
        [&]() -> std::optional<GrepBatchReader<int>::SubmittedBatch> {
            if (submissions == 6)
                return std::nullopt;
            const int value = submissions++;
            return GrepBatchReader<int>::SubmittedBatch{
                folly::makeSemiFuture(value), true};
        });
    EXPECT_EQ(reader.Next(1), 0);
    EXPECT_EQ(submissions, 2);
    EXPECT_EQ(reader.Next(0), 1);
    EXPECT_EQ(submissions, 2);
    EXPECT_EQ(reader.Next(0), 2);
    EXPECT_EQ(submissions, 3);
    EXPECT_EQ(reader.Next(5), 3);
    EXPECT_EQ(submissions, 6);
    EXPECT_EQ(reader.Next(), 4);
    EXPECT_EQ(reader.Next(), 5);
    EXPECT_FALSE(reader.Next());
}
}  // namespace milvus::grep
