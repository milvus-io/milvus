#include "milvus_grep.h"
#include <assert.h>
#include <stdlib.h>
#include <string.h>

/* Independently checked against the Rust layout test on 64-bit targets. */
#if UINTPTR_MAX == UINT64_MAX
_Static_assert(sizeof(MgGrepError) == 512, "error layout");
_Static_assert(sizeof(MgGrepBytes) == 16 && offsetof(MgGrepBytes, len) == 8, "bytes layout");
_Static_assert(sizeof(MgGrepMatchOptions) == 56 && offsetof(MgGrepMatchOptions, boundary) == 8 && offsetof(MgGrepMatchOptions, has_max_count) == 12 && offsetof(MgGrepMatchOptions, max_count) == 16 && offsetof(MgGrepMatchOptions, before_context) == 24 && offsetof(MgGrepMatchOptions, after_context) == 32 && offsetof(MgGrepMatchOptions, result_mode) == 40 && offsetof(MgGrepMatchOptions, only_matching) == 44 && offsetof(MgGrepMatchOptions, max_columns) == 48, "options layout");
_Static_assert(sizeof(MgGrepSpecView) == 72 && offsetof(MgGrepSpecView, options) == 16, "spec layout");
_Static_assert(sizeof(MgGrepCompileLimits) == 16 && offsetof(MgGrepCompileLimits, max_regex_bytes) == 0 && offsetof(MgGrepCompileLimits, max_dfa_cache_bytes) == 8, "compile limits layout");
_Static_assert(sizeof(MgGrepSpan) == 16 && offsetof(MgGrepSpan, end) == 8, "span layout");
_Static_assert(sizeof(MgGrepLine) == 56 && offsetof(MgGrepLine, spans) == 16 && offsetof(MgGrepLine, span_count) == 24 && offsetof(MgGrepLine, line_number) == 32 && offsetof(MgGrepLine, line_start_offset) == 40 && offsetof(MgGrepLine, is_match) == 48, "line layout");
_Static_assert(sizeof(MgGrepTextResult) == 32 && offsetof(MgGrepTextResult, line_count) == 8 && offsetof(MgGrepTextResult, count) == 16 && offsetof(MgGrepTextResult, matched) == 24 && offsetof(MgGrepTextResult, complete) == 25, "text layout");
_Static_assert(sizeof(MgGrepBatchView) == 16 && offsetof(MgGrepBatchView, text_count) == 8, "batch layout");
#endif

static MgGrepBytes bytes(const char *s) {
    MgGrepBytes b = {(const uint8_t *)s, strlen(s)};
    return b;
}

int main(void) {
    MgGrepCompileLimits cl = {1048576, 1048576};
    uint64_t el = {200000000};
    MgGrepBytes p = bytes("error");
    MgGrepSpecView spec = {&p, 1, {0}};
    MgGrepError error; /* Output storage does not need caller initialization. */
    MgGrepPlan *plan = NULL;
    MgGrepSession *session = NULL;
    MgGrepResult *result = NULL;

    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_OK);
    assert(error.message[0] == 0 && plan != NULL);
    MgGrepBytes condition; /* Getter also accepts uninitialized output storage. */
    MgGrepBytes condition_again;
    assert(mg_grep_plan_condition(plan, &condition, &error) == MG_GREP_OK);
    assert(condition.data != NULL && condition.len > 0 && error.message[0] == 0);
    assert(mg_grep_plan_condition(plan, &condition_again, NULL) == MG_GREP_OK);
    assert(condition.data == condition_again.data && condition.len == condition_again.len);
    assert(mg_grep_plan_condition(plan, NULL, &error) == MG_GREP_INVALID_ARGUMENT);
    assert(mg_grep_session_create(plan, &session, &error) == MG_GREP_OK);
    mg_grep_plan_free(plan);
    char *input = (char *)malloc(32);
    assert(input != NULL);
    strcpy(input, "skip\nerror: error\r\nnext");
    MgGrepBytes batch[] = {bytes("done"), bytes(input), {NULL, 0}};
    assert(mg_grep_execute_batch(session, batch, 3, el, &result, &error) == MG_GREP_OK);
    free(input);
    mg_grep_session_free(session);
    const MgGrepBatchView *view = mg_grep_result_view(result);
    assert(view == mg_grep_result_view(result));
    assert(view->text_count == 3 && view->texts[0].lines == NULL);
    assert(view->texts[2].line_count == 0 && view->texts[2].lines == NULL);
    const MgGrepLine *line = view->texts[1].lines;
    assert(view->texts[1].line_count == 1);
    assert(line->content.len == 14 && memcmp(line->content.data, "error: error\r\n", 14) == 0);
    assert(line->line_number == 2 && line->line_start_offset == 5);
    assert(line->span_count == 2 && line->spans[0].start == 0 && line->spans[0].end == 5);
    assert(line->spans[1].start == 7 && line->spans[1].end == 12);
    mg_grep_result_free(result);

    /* Summary results select inputs without returning line arrays. */
    for (uint32_t mode = MG_GREP_RESULT_COUNT; mode <= MG_GREP_RESULT_EXISTS; ++mode) {
        MgGrepBytes pattern = bytes("error");
        MgGrepSpecView summary_spec = {&pattern, 1, {0}};
        summary_spec.options.result_mode = mode;
        summary_spec.options.only_matching = 1;
        summary_spec.options.max_columns = 1;
        summary_spec.options.before_context = 100;
        summary_spec.options.after_context = 100;
        assert(mg_grep_compile(&summary_spec, &cl, &plan, &error) == MG_GREP_OK);
        assert(mg_grep_session_create(plan, &session, &error) == MG_GREP_OK);
        MgGrepBytes input = bytes("error error\nmiss\nerror");
        assert(mg_grep_execute_batch(session, &input, 1, el, &result, &error) == MG_GREP_OK);
        view = mg_grep_result_view(result);
        assert(view->texts[0].matched);
        assert(view->texts[0].line_count == 0 && view->texts[0].lines == NULL);
        assert(view->texts[0].count == (mode == MG_GREP_RESULT_COUNT ? 3 : 1));
        assert(view->texts[0].complete == (mode == MG_GREP_RESULT_COUNT));
        mg_grep_result_free(result);
        mg_grep_session_free(session);
        mg_grep_plan_free(plan);
    }

    /* Absolute anchors enumerate spans on the selected logical line. */
    MgGrepBytes anchor_pattern = bytes("\\Aerror");
    MgGrepSpecView anchor_spec = {&anchor_pattern, 1, {0}};
    assert(mg_grep_compile(&anchor_spec, &cl, &plan, &error) == MG_GREP_OK);
    assert(mg_grep_session_create(plan, &session, &error) == MG_GREP_OK);
    mg_grep_plan_free(plan);
    MgGrepBytes anchor_input = bytes("prefix\nerror\nlast\n");
    assert(mg_grep_execute_batch(session, &anchor_input, 1, el, &result, &error) == MG_GREP_OK);
    mg_grep_session_free(session);
    view = mg_grep_result_view(result);
    assert(view->texts[0].line_count == 1);
    line = view->texts[0].lines;
    assert(line->line_number == 2 && line->line_start_offset == 7);
    assert(line->content.len == 6 && memcmp(line->content.data, "error\n", 6) == 0);
    assert(line->is_match && line->span_count == 1);
    assert(line->spans[0].start == 0 && line->spans[0].end == 5);
    mg_grep_result_free(result);

    /* Spans may address an individual byte inside a valid UTF-8 character. */
    MgGrepBytes byte_pattern = bytes("(?-u:\\xA9)");
    MgGrepSpecView byte_spec = {&byte_pattern, 1, {0}};
    assert(mg_grep_compile(&byte_spec, &cl, &plan, &error) == MG_GREP_OK);
    assert(mg_grep_session_create(plan, &session, &error) == MG_GREP_OK);
    mg_grep_plan_free(plan);
    MgGrepBytes byte_input = bytes("\xC3\xA9");
    assert(mg_grep_execute_batch(session, &byte_input, 1, el, &result, &error) == MG_GREP_OK);
    mg_grep_session_free(session);
    view = mg_grep_result_view(result);
    assert(view->texts[0].line_count == 1);
    line = view->texts[0].lines;
    assert(line->content.len == 2 && memcmp(line->content.data, "\xC3\xA9", 2) == 0);
    assert(line->span_count == 1 && line->spans[0].start == 1 && line->spans[0].end == 2);
    mg_grep_result_free(result);

    /* Presence distinguishes -m 0 from the zero-initialized unlimited default. */
    spec.options.has_max_count = 1;
    spec.options.max_count = 1;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_OK);
    assert(mg_grep_session_create(plan, &session, &error) == MG_GREP_OK);
    mg_grep_plan_free(plan);
    MgGrepBytes capped[] = {bytes("error error\nerror"), bytes("skip\nerror\nerror")};
    assert(mg_grep_execute_batch(session, capped, 2, el, &result, &error) == MG_GREP_OK);
    view = mg_grep_result_view(result);
    assert(view->texts[0].line_count == 1 && view->texts[0].lines[0].span_count == 2);
    assert(view->texts[1].line_count == 1 && view->texts[1].lines[0].line_number == 2);
    mg_grep_result_free(result);
    mg_grep_session_free(session);
    spec.options.only_matching = 1;
    spec.options.max_columns = 4;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_OK);
    assert(mg_grep_session_create(plan, &session, &error) == MG_GREP_OK);
    mg_grep_plan_free(plan);
    assert(mg_grep_execute_batch(session, capped, 2, el, &result, &error) == MG_GREP_OK);
    view = mg_grep_result_view(result);
    assert(view->texts[0].matched && view->texts[0].line_count == 2);
    line = &view->texts[0].lines[1];
    assert(line->is_match && line->line_number == 1 && line->line_start_offset == 6);
    assert(line->content.len == 0 && !line->content.data && !line->span_count && !line->spans);
    mg_grep_result_free(result);
    mg_grep_session_free(session);
    spec.options.max_count = 0;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_OK);
    assert(mg_grep_session_create(plan, &session, &error) == MG_GREP_OK);
    mg_grep_plan_free(plan);
    assert(mg_grep_execute_batch(session, capped, 2, el, &result, &error) == MG_GREP_OK);
    view = mg_grep_result_view(result);
    assert(view->texts[0].line_count == 0 && view->texts[1].line_count == 0);
    mg_grep_result_free(result);
    mg_grep_session_free(session);
    spec.options.only_matching = 2;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_INVALID_ARGUMENT && plan == NULL);
    spec.options.only_matching = 0;
    spec.options.max_columns = 0;
    spec.options.has_max_count = 2;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_INVALID_ARGUMENT && plan == NULL);
    spec.options.has_max_count = 0;

    /* All handle-producing failures must clear an otherwise valid output slot. */
    plan = (MgGrepPlan *)(uintptr_t)1;
    assert(mg_grep_compile(NULL, &cl, &plan, &error) == MG_GREP_INVALID_ARGUMENT);
    assert(plan == NULL && error.message[0] != 0);
    condition.data = (const uint8_t *)(uintptr_t)1;
    condition.len = 123;
    assert(mg_grep_plan_condition(NULL, &condition, &error) == MG_GREP_INVALID_ARGUMENT);
    assert(condition.data == NULL && condition.len == 0);
    assert(mg_grep_compile(&spec, &cl, NULL, &error) == MG_GREP_INVALID_ARGUMENT);
    session = (MgGrepSession *)(uintptr_t)1;
    assert(mg_grep_session_create(NULL, &session, &error) == MG_GREP_INVALID_ARGUMENT && session == NULL);
    spec.options.case_mode = 99;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_INVALID_ARGUMENT && plan == NULL);
    spec.options.case_mode = 0;
    p = bytes("[");
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_INVALID_PATTERN);
    p = bytes("[a-z]+");
    cl.max_regex_bytes = 1;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_ENGINE_BUILD_ERROR && plan == NULL);
    cl.max_regex_bytes = 1048576;
    p.data = NULL; p.len = 1;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_INVALID_ARGUMENT);

    /* Empty-pattern matches, UTF-8 byte coordinates, and NULL empty content. */
    p.data = NULL; p.len = 0;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_OK && error.message[0] == 0);
    assert(mg_grep_plan_condition(plan, &condition, NULL) == MG_GREP_OK);
    assert(condition.data != NULL && condition.len > 0); /* Explicit True, not empty. */
    assert(mg_grep_session_create(plan, &session, NULL) == MG_GREP_OK);
    mg_grep_plan_free(plan);
    MgGrepBytes unicode_batch[] = {bytes("\xc3\xa9"), bytes("\n"), {NULL, 0}};
    assert(mg_grep_execute_batch(session, unicode_batch, 3, el, &result, &error) == MG_GREP_OK);
    view = mg_grep_result_view(result);
    line = view->texts[0].lines;
    assert(line->span_count == 3 && line->spans[0].start == 0 && line->spans[1].start == 1 && line->spans[2].start == 2);
    assert(view->texts[1].lines[0].content.len == 1 && view->texts[1].lines[0].content.data[0] == '\n');
    assert(view->texts[1].lines[0].span_count == 1);
    assert(view->texts[2].lines == NULL);
    mg_grep_result_free(result);
    assert(mg_grep_execute_batch(session, NULL, 0, el, &result, &error) == MG_GREP_OK);
    view = mg_grep_result_view(result);
    assert(view->text_count == 0 && view->texts == NULL);
    mg_grep_result_free(result);

    const uint8_t invalid[] = {255};
    MgGrepBytes bad = {invalid, sizeof(invalid)};
    p = bad;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_INVALID_UTF8 && plan == NULL);
    result = (MgGrepResult *)(uintptr_t)1;
    assert(mg_grep_execute_batch(session, &bad, 1, el, &result, &error) == MG_GREP_INVALID_UTF8 && result == NULL);
    assert(mg_grep_execute_batch(session, NULL, 0, 0, &result, &error) == MG_GREP_INVALID_ARGUMENT && result == NULL);
    el = 1;
    assert(mg_grep_execute_batch(session, NULL, 0, el, &result, &error) == MG_GREP_RESOURCE_LIMIT && result == NULL);
    el = 200000000;
    MgGrepBytes good = bytes("ok");
    assert(mg_grep_execute_batch(session, &good, 1, el, &result, &error) == MG_GREP_OK);
    mg_grep_result_free(result);

    /* Use a nonmatching pattern so this exercises input size, not the
       result budget for millions of empty-pattern spans. */
    mg_grep_session_free(session);
    p = bytes("needle");
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_OK);
    assert(mg_grep_session_create(plan, &session, &error) == MG_GREP_OK);
    mg_grep_plan_free(plan);

    /* Large input has no separate byte cap; cancellation still applies. */
    const size_t large_size = 9 * 1024 * 1024;
    char *large = (char *)malloc(large_size);
    assert(large != NULL);
    memset(large, 'x', large_size);
    MgGrepBytes long_input = {(const uint8_t *)large, large_size};
    assert(mg_grep_execute_batch(session, &long_input, 1, el, &result, &error) == MG_GREP_OK);
    mg_grep_result_free(result);
    free(large);
    mg_grep_session_cancel(session);
    mg_grep_session_cancel(session);
    assert(mg_grep_execute_batch(session, NULL, 0, el, &result, &error) == MG_GREP_CANCELLED && result == NULL);
    mg_grep_session_free(session);

    /* Binary payloads are length-delimited, not C strings. */
    p = bytes("a\\x00b");
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_OK);
    assert(mg_grep_plan_condition(plan, &condition, &error) == MG_GREP_OK);
    const size_t payload_len = condition.len;
    uint8_t *owned = (uint8_t *)malloc(payload_len);
    assert(owned != NULL);
    memcpy(owned, condition.data, payload_len);
    mg_grep_plan_free(plan);
    int found = 0;
    for (size_t i = 0; i + 2 < payload_len; ++i) {
        if (owned[i] == 'a' && owned[i + 1] == 0 && owned[i + 2] == 'b') found = 1;
    }
    assert(found);
    free(owned);

    /* Context lines have empty spans. -m counts hits, not emitted lines. */
    p = bytes("hit");
    spec.options.has_max_count = 1;
    spec.options.max_count = 1;
    spec.options.before_context = 1;
    spec.options.after_context = 2;
    assert(mg_grep_compile(&spec, &cl, &plan, &error) == MG_GREP_OK);
    assert(mg_grep_session_create(plan, &session, &error) == MG_GREP_OK);
    mg_grep_plan_free(plan);
    MgGrepBytes contextual[] = {bytes("before\nhit\nhit\nafter\nignored"), bytes("miss")};
    assert(mg_grep_execute_batch(session, contextual, 2, el, &result, &error) == MG_GREP_OK);
    view = mg_grep_result_view(result);
    assert(view->texts[0].line_count == 4 && view->texts[1].line_count == 0);
    assert(!view->texts[0].lines[0].is_match && view->texts[0].lines[1].is_match);
    assert(view->texts[0].lines[2].is_match && !view->texts[0].lines[3].is_match);
    assert(view->texts[0].lines[0].span_count == 0 && view->texts[0].lines[0].spans == NULL);
    assert(view->texts[0].lines[1].span_count == 1 && view->texts[0].lines[1].line_start_offset == 7);
    assert(view->texts[0].lines[2].span_count == 1 && view->texts[0].lines[3].span_count == 0);
    mg_grep_result_free(result);
    assert(mg_grep_execute_batch(session, contextual, 2, 1, &result, &error) == MG_GREP_RESOURCE_LIMIT && result == NULL);
    mg_grep_session_cancel(session);
    assert(mg_grep_execute_batch(session, contextual, 2, el, &result, &error) == MG_GREP_CANCELLED && result == NULL);
    mg_grep_session_free(session);

    mg_grep_plan_free(NULL);
    mg_grep_session_cancel(NULL);
    mg_grep_session_free(NULL);
    mg_grep_result_free(NULL);
    assert(mg_grep_result_view(NULL) == NULL);
    return 0;
}
