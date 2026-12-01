/* idx_err_text: the indexed-path error reply names the real cause. Unit test of
 * the helper's mapping. (A wire-level ENOBUFS cannot be forced at the four
 * reply sites: an over-budget candidate KeySet degrades to a scan by design.) */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "query_internal.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MEMMSG "query memory buffer exceeded; narrow the query or raise QUERY_BUFFER_MB"

static int test_idx_err_text_unit(void) {
    ASSERT_EQ_STR(idx_err_text(ENOBUFS), MEMMSG, "ENOBUFS maps to the query-memory message");
    ASSERT_TRUE(strstr(idx_err_text(EIO), strerror(EIO)) != NULL, "EIO prints strerror");
    ASSERT_TRUE(strstr(idx_err_text(0), "index storage error") != NULL, "no errno keeps the generic text");
    ASSERT_TRUE(strstr(idx_err_text(EIO), "index storage error") != NULL, "prefix preserved");
    const char *a = idx_err_text(EIO);
    char first[256]; snprintf(first, sizeof(first), "%s", a);
    (void)idx_err_text(ENOENT);
    ASSERT_TRUE(strcmp(first, idx_err_text(EIO)) == 0, "stable across calls on one thread");
    /* The returned text is never empty. */
    ASSERT_TRUE(a && a[0] != '\0', "text is non-empty");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-idx-err-text-unit", test_idx_err_text_unit)
