/* src/test/cases/test_kfcache_sync_range.c
 * kfcache_sync_slots_locked with header_changed syncs the header page plus the
 * touched-slot range, not [0, hi]. Asserted on bytes msync'd (a test counter),
 * since the header page and a distant slot take two msync calls.
 */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"

#include <limits.h>
#include <stdlib.h>
#include <unistd.h>

static int test_kfcache_sync_range_run(void) {
    char dir[] = "/tmp/shard-db-kfsyncrange-XXXXXX";
    ASSERT_NOT_NULL(mkdtemp(dir), "scratch dir");
    char kf_path[PATH_MAX];
    snprintf(kf_path, sizeof(kf_path), "%s/000.kf", dir);
    size_t page = (size_t)sysconf(_SC_PAGESIZE);
    size_t cap = 16384;                       /* ~ 24 + 16384*entry bytes: many pages */

    slotcask_shutdown();
    slotcask_init(16, 16);
    SlotcaskKfHandle kh;
    ASSERT_EQ_INT(kfcache_acquire(&kh, kf_path, cap, 1), 0, "acquire kf writer");
    size_t far = kh.capacity - 1;
    size_t whole = kh.map_size;
    ASSERT_TRUE(whole > 16 * page, "mapping spans many pages");

    kh.hdr->total = 1;
    size_t slots[] = { far };
    slotcask_test_kf_sync_bytes_reset();
    ASSERT_EQ_INT(kfcache_sync_slots_locked(&kh, slots, 1, 1), 0, "sync far slot + header");
    uint64_t b = slotcask_test_kf_sync_bytes();
    ASSERT_TRUE(b >= page, "header page synced");
    ASSERT_TRUE(b <= 3 * page, "only header page + touched-slot pages synced, not [0, hi]");

    slotcask_test_kf_sync_bytes_reset();
    ASSERT_EQ_INT(kfcache_sync_slots_locked(&kh, slots, 1, 0), 0, "sync far slot, no header");
    b = slotcask_test_kf_sync_bytes();
    ASSERT_TRUE(b >= 1 && b <= 2 * page, "slot pages only without header");

    size_t near_slots[] = { 0, 1 };
    slotcask_test_kf_sync_bytes_reset();
    ASSERT_EQ_INT(kfcache_sync_slots_locked(&kh, near_slots, 2, 1), 0, "sync low slots + header");
    b = slotcask_test_kf_sync_bytes();
    ASSERT_TRUE(b >= page && b <= 2 * page, "low slots share the header page");

    slotcask_test_kf_sync_bytes_reset();
    ASSERT_EQ_INT(kfcache_sync_slots_locked(&kh, NULL, 0, 1), 0, "header only");
    b = slotcask_test_kf_sync_bytes();
    ASSERT_EQ_INT((int)(b == page), 1, "header-only sync is one page");

    kfcache_release(&kh);
    slotcask_shutdown();
    char cmd[PATH_MAX + 16];
    snprintf(cmd, sizeof(cmd), "rm -rf '%s'", dir);
    if (system(cmd) != 0) { /* best effort */ }
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-kfcache-sync-range", test_kfcache_sync_range_run)
