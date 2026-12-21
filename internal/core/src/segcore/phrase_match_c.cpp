#include "segcore/phrase_match_c.h"

#include <exception>
#include <memory>

#include "common/EasyAssert.h"
#include "tantivy/phrase_match.h"

CStatus
compute_phrase_match_slop_with_len_c(const char* params,
                                     const char* query,
                                     size_t query_len,
                                     const char* data,
                                     size_t data_len,
                                     uint32_t* slop) {
    try {
        *slop = milvus::tantivy::compute_phrase_match_slop(
            params, {query, query_len}, {data, data_len});
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}
