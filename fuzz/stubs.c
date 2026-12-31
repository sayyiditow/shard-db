/* fuzz/stubs.c — symbol stubs for fuzzer builds.
 *
 * query.c, objlock.c, and parallel.c reference g_db (the thread-local
 * ShardDb pointer) and g_shard_db_instance, which are normally defined
 * in embedded.c and server.c.
 *
 * g_db must point at a real struct, not NULL: parse_criteria_tree seeds
 * its CriterionBudget from g_query_buffer_max_bytes (i.e.
 * g_db->query_buffer_max_bytes) before it looks at a single input byte,
 * so a NULL g_db crashes the fuzz_criteria harness on its very first
 * execution. 256 MiB mirrors the daemon's QUERY_BUFFER_MB default so the
 * parser sees the same budget semantics it does in production. Nothing
 * else in the struct is read by the parser-only harness.
 */

#include "types.h"

static struct ShardDb fuzz_db;

__thread struct ShardDb *g_db                = &fuzz_db;
struct ShardDb          *g_shard_db_instance = (struct ShardDb *)0;

__attribute__((constructor))
static void fuzz_stubs_init(void) {
    fuzz_db.query_buffer_max_bytes = (size_t)256 * 1024 * 1024;
}

/* durability.c's sync thread checks server_running; set to 0 so the
   thread function exits immediately if the linker ever pulls it in. */
_Atomic int server_running = 0;

/* config.c's dirs_add (slice 7) applies startup's object-registration rule
   via embedded.c's startup_read_schema / startup_find_schema. embedded.c is
   not linked into the fuzzers and the parser harnesses never reach dirs_add,
   so these resolve the link only. */
int startup_read_schema(const char *db_root, StartupSchemaEntry **out_entries,
                        size_t *out_count) {
    (void)db_root;
    if (out_entries) *out_entries = (StartupSchemaEntry *)0;
    if (out_count) *out_count = 0;
    return -1;
}

int startup_find_schema(const StartupSchemaEntry *entries, size_t count,
                        const char *dir, const char *object) {
    (void)entries; (void)count; (void)dir; (void)object;
    return 0;
}

/* btheal.c's upgrade check reads the root's .version through embedded.c; the
   parser harnesses never run startup. */
int shard_db_version_file_read(const char *db_root, char *out, size_t out_sz) {
    (void)db_root; (void)out; (void)out_sz;
    return SHARD_DB_VERSION_FILE_ERROR;
}
