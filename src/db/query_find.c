#include "schema_wire.h"
#include "types.h"
#include "slotcask.h"
#include "io_direct.h"
#include "query_internal.h"
#include "typed_row.h"
#include "packed_csv_command.h"
#include "typed_read_command.h"
#include <dirent.h>
#include <fnmatch.h>
#include <signal.h>

/* ========== Probing helpers ========== */

/* Check if slot at given offset matches our key. Returns:
   1 = exact match (same key, active)
   0 = empty slot (can write here)
  -1 = tombstone (deleted, can write here on insert, skip on get)
  -2 = occupied by different key (continue probing) */
/* ========== v2 (slotcask) scan bridge ========== */

/* The engine's scan_callback signature predates slotcask. To keep all
   existing find/count/aggregate/keys/fetch callbacks working unchanged
   on v2 objects, we adapt slotcask_walk_live to that signature here.
   Synthesizes a SlotHeader (hash, flag=1, klen, vlen) and passes the
   key-bytes pointer as `block` — slotcask stores key + value contiguously
   in the segment slot, which is exactly the v1 Zone B layout the cb
   expects (block[0..klen]=key, block[klen..klen+vlen]=value). */

typedef struct {
    SlotcaskDb  *db;
    int          kf_shard_id;
    SlotcaskScanCb scb;
    void        *sctx;
    int         *stop_flag;
    FILE        *parent_out;
    int          scan_errno;   /* nonzero: this shard's scan failed (rows are missing) */
} V2ShardArg;

static int v2_scan_wrap_cb(const uint8_t hash[16],
                            const void *key, size_t klen,
                            const void *value, size_t vlen,
                            uint8_t hdr2, void *wrap_ctx) {
    (void)value;  /* contiguous with key; cb derives via klen */
    V2ScanWrap *w = (V2ScanWrap *)wrap_ctx;
    SlotHeader hdr;
    memcpy(hdr.hash, hash, 16);
    /* §2.8: generation byte rides the synthesized u16 flag's high byte;
       consumers normalize (& 0xFF) and extract (>> 8). */
    hdr.flag      = (uint16_t)(1 | ((uint16_t)hdr2 << 8));
    hdr.key_len   = (uint16_t)klen;
    hdr.value_len = (uint32_t)vlen;
    return w->cb(&hdr, (const uint8_t *)key, w->ctx);
}

/* Per-shard worker: sets thread-local g_out (otherwise OUT() in the
   callback writes to stdout instead of the connection's stream), then
    calls the storage primitive for one kf shard. The shared stop_flag
    lets one shard's "abort" return halt the rest. */

/* Forward declarations — defined below after the O_DIRECT helper block. */
int scan_shards_v2_o_direct(SlotcaskDb *db, scan_callback cb, void *ctx);
int scan_shards_v2_o_direct_match_checked(SlotcaskDb *db,
                                    FieldSchema *fs,
                                    const CompiledCriterion *single_cc,
                                    const CriteriaNode *tree,
                                    QueryDeadline *dl,
                                    int64_t *out_count);

/* Streaming variant of scan_shards_v2 — routes through the Kf-driven
   per-shard scan bridge (slotcask_scan_live_kf_one). Early-stop
   semantics are preserved via the shared stop_flag. */
int scan_shards_v2_streaming(SlotcaskDb *db, scan_callback cb, void *ctx) {
    return scan_shards_v2_o_direct(db, cb, ctx);
}

/* ========== Kf-driven full-scan path (FP_FULL_SCAN / Phase 1e.4) ==========
 *
 * scan_shards_v2_o_direct: per-kf-shard fan-out over
 * slotcask_scan_live_kf_one. Each worker owns its Kf shard read handle,
 * snapshots the shard's live addresses, and fetches/validates exactly
 * those locations before releasing the handle — segment flags are never
 * the source of truth for query scans. The caller's scan_callback is
 * invoked via v2_scan_wrap_cb, which reconstructs the (SlotHeader *,
 * block) shape the callback expects.
 *
 * od_seg_record_cb below remains for the aggregate seg-file fan-out
 * (query_aggregate.c) and maintenance-only raw segment scans.
 */

/* Adapter: od_record_cb → v2_scan_wrap_cb (SlotcaskScanCb) → scan_callback.
 * rec layout: [0..16) hash16  [16..18) klen LE  [19] flag  [19] rsv  [20..24) vlen LE
 *             [24..24+klen) key  [24+klen..) value
 * od_record_cb is called only for flag==1 records, so we skip the flag check. */

int od_seg_record_cb(const uint8_t *rec, size_t vlen,
                             const uint8_t hash16[16], void *raw_ctx)
{
    OdSegAdapterCtx *actx = (OdSegAdapterCtx *)raw_ctx;
    if (actx->stop_flag &&
        __atomic_load_n(actx->stop_flag, __ATOMIC_RELAXED)) return 1;

    uint16_t klen_le;
    memcpy(&klen_le, rec + 16, 2);
    uint16_t klen = klen_le;   /* already native-endian LE on x86/ARM LE */
    const uint8_t *key = rec + 24;
    const uint8_t *val = rec + 24 + klen;
    /* Delegate to the existing v2_scan_wrap_cb which synthesises a
       SlotHeader and fires the real scan_callback. */
    int rc = v2_scan_wrap_cb(hash16, key, klen, val, (size_t)vlen,
                             rec[19], actx->wrap);
    if (rc != 0 && actx->stop_flag)
        __atomic_store_n(actx->stop_flag, 1, __ATOMIC_RELEASE);
    return rc;
}

/* Per-kf-shard worker for the Kf-driven scan bridge. */
static void *v2_kf_shard_worker(void *raw) {
    V2ShardArg *arg = (V2ShardArg *)raw;
    g_out = arg->parent_out ? arg->parent_out : stdout;
    if (__atomic_load_n(arg->stop_flag, __ATOMIC_RELAXED)) return NULL;
    if (slotcask_scan_live_kf_one(arg->db, arg->kf_shard_id,
                                  arg->scb, arg->sctx, arg->stop_flag) != 0)
        arg->scan_errno = errno ? errno : EIO;
    return NULL;
}

/* Returns 0 when every kf shard scanned clean (or a callback asked to stop),
   -1 with errno set when any shard's scan failed: the rows of that shard are
   then missing from the callback stream, so the caller must fail the request
   instead of presenting a partial result as complete. */
int scan_shards_v2_o_direct(SlotcaskDb *db, scan_callback cb, void *ctx) {
    if (!db || db->num_shards <= 0) return 0;

    V2ScanWrap wrap = { cb, ctx };
    int stop_flag = 0;
    FILE *parent_out = g_out;

    V2ShardArg *args = calloc((size_t)db->num_shards, sizeof(*args));
    if (!args) {
        /* Allocation failure — run shards sequentially, one at a time. */
        for (int s = 0; s < db->num_shards && !stop_flag; s++)
            if (slotcask_scan_live_kf_one(db, s, v2_scan_wrap_cb, &wrap,
                                          &stop_flag) != 0) {
                if (!errno) errno = EIO;
                return -1;
            }
        return 0;
    }
    for (int s = 0; s < db->num_shards; s++) {
        args[s].db = db;
        args[s].kf_shard_id = s;
        args[s].scb = v2_scan_wrap_cb;
        args[s].sctx = &wrap;
        args[s].stop_flag = &stop_flag;
        args[s].parent_out = parent_out;
    }
    g_scan_stop = 0;
    parallel_for_io(v2_kf_shard_worker, args, db->num_shards, sizeof(*args));
    int scan_errno = 0;
    for (int s = 0; s < db->num_shards && !scan_errno; s++)
        scan_errno = args[s].scan_errno;
    free(args);
    if (scan_errno) { errno = scan_errno; return -1; }
    return 0;
}

/* ── scan for joins: copy a chunk of rows, release, then visit ── */

#ifdef TEST_BUILD
static void (*g_join_chunk_hook)(void *);
static void *g_join_chunk_ctx;

void shard_db_test_set_join_chunk_hook(void (*fn)(void *), void *ctx) {
    g_join_chunk_hook = fn;
    g_join_chunk_ctx = ctx;
}
#endif

typedef struct { size_t off; uint32_t vlen; uint16_t klen; uint8_t hdr2; uint8_t hash[16]; } JoinRow;

typedef struct {
    JoinRow *rows;
    size_t n;
    uint8_t *data;
    size_t len, cap;
    int error;
} JoinChunk;

static int join_copy_cb(size_t idx, const uint8_t hash[16], const void *key,
                        size_t klen, const void *value, size_t vlen,
                        uint8_t hdr2, void *raw) {
    (void)idx;
    JoinChunk *c = raw;
    size_t need = klen + vlen;
    if (need > c->cap - c->len) {
        size_t cap = c->cap ? c->cap : 4096;
        while (need > cap - c->len) cap *= 2;
        uint8_t *nd = realloc(c->data, cap);
        if (!nd) { c->error = ENOMEM; return 1; }
        c->data = nd;
        c->cap = cap;
    }
    JoinRow *r = &c->rows[c->n++];
    r->off = c->len;
    r->klen = (uint16_t)klen;
    r->vlen = (uint32_t)vlen;
    r->hdr2 = hdr2;
    memcpy(r->hash, hash, 16);
    /* Key and value stay contiguous: the visitor derives one from the other. */
    memcpy(c->data + c->len, key, klen);
    memcpy(c->data + c->len + klen, value, vlen);
    c->len += need;
    return 0;
}

typedef struct {
    SlotcaskDb *db;
    int kf_shard_id;
    size_t chunk;
    V2ScanWrap *wrap;
    int *stop_flag;
    FILE *parent_out;
    int scan_errno;
} JoinScanArg;

static void *join_scan_worker(void *raw) {
    JoinScanArg *a = raw;
    g_out = a->parent_out ? a->parent_out : stdout;
    if (__atomic_load_n(a->stop_flag, __ATOMIC_ACQUIRE)) return NULL;
    uint8_t (*hashes)[16] = NULL;
    size_t nh = 0;
    JoinChunk c = {0};
    if (slotcask_kf_shard_live_hashes(a->db, a->kf_shard_id, &hashes, &nh) != 0)
        goto failed;
    if (nh == 0) return NULL;
    c.rows = malloc(a->chunk * sizeof(*c.rows));
    if (!c.rows) { errno = ENOMEM; goto failed; }
    for (size_t at = 0; at < nh; at += a->chunk) {
        if (__atomic_load_n(a->stop_flag, __ATOMIC_ACQUIRE)) break;
        size_t n = nh - at < a->chunk ? nh - at : a->chunk;
        c.n = 0;
        c.len = 0;
        if (slotcask_kf_shard_fetch_checked(a->db, a->kf_shard_id,
                (const uint8_t (*)[16])(hashes + at), n, join_copy_cb, &c) != 0)
            goto failed;
        if (c.error) { errno = c.error; goto failed; }
#ifdef TEST_BUILD
        if (g_join_chunk_hook) g_join_chunk_hook(g_join_chunk_ctx);
#endif
        /* No handle is held here, so the visitor may look up other records. */
        for (size_t i = 0; i < c.n; i++) {
            const JoinRow *r = &c.rows[i];
            if (v2_scan_wrap_cb(r->hash, c.data + r->off, r->klen,
                                c.data + r->off + r->klen, r->vlen, r->hdr2,
                                a->wrap) != 0) {
                __atomic_store_n(a->stop_flag, 1, __ATOMIC_RELEASE);
                break;
            }
        }
    }
    goto done;
failed:
    a->scan_errno = errno ? errno : EIO;
    __atomic_store_n(a->stop_flag, 1, __ATOMIC_RELEASE);
done:
    free(c.rows);
    free(c.data);
    free(hashes);
    return NULL;
}

int scan_shards_v2_join(SlotcaskDb *db, scan_callback cb, void *ctx) {
    if (!db || db->num_shards <= 0) return 0;

    V2ScanWrap wrap = { cb, ctx };
    int stop_flag = 0;
    int workers = parallel_io_pool_size();
    if (workers > db->num_shards) workers = db->num_shards;
    if (workers < 1) workers = 1;
    /* The copied rows of all workers stay within about an eighth of the query
       budget (one row per worker at the least). The shard's list of record
       hashes comes on top. */
    size_t chunk = g_query_buffer_max_bytes / 8 / (size_t)workers /
                   (size_t)(db->slot_size > 0 ? db->slot_size : 1);
    if (chunk < 1) chunk = 1;
    if (chunk > 1024) chunk = 1024;

    JoinScanArg *args = calloc((size_t)db->num_shards, sizeof(*args));
    if (!args) { errno = ENOMEM; return -1; }
    for (int s = 0; s < db->num_shards; s++)
        args[s] = (JoinScanArg){ .db = db, .kf_shard_id = s, .chunk = chunk,
                                 .wrap = &wrap, .stop_flag = &stop_flag,
                                 .parent_out = g_out };
    parallel_for_io(join_scan_worker, args, db->num_shards, sizeof(*args));
    int scan_errno = 0;
    for (int s = 0; s < db->num_shards && !scan_errno; s++)
        scan_errno = args[s].scan_errno;
    free(args);
    if (scan_errno) { errno = scan_errno; return -1; }
    return 0;
}

/* ── inline-match scan dispatcher (zero-callback, direct match_typed) ── */

/* Match callback for the Kf-driven inline-match scan. The value pointer
   comes validated from the Kf-address fetch, so this only runs the
   criteria. A nonzero return stops the shard scan (deadline trip). */
typedef struct {
    FieldSchema             *fs;
    const CompiledCriterion *single_cc;
    const CriteriaNode      *tree;
    QueryDeadline           *dl;
    int                      dl_counter;
    int64_t                  count;
    int predicate_error;
} KfMatchCtx;

static int kf_live_match_cb(const uint8_t hash16[16],
                            const void *key, size_t klen,
                            const void *value, size_t vlen,
                            uint8_t hdr2, void *raw) {
    (void)hash16; (void)key; (void)klen;
    KfMatchCtx *mc = (KfMatchCtx *)raw;
    if (query_deadline_tick(mc->dl, &mc->dl_counter)) return 1;
    int matched=0;
    int rc=mc->single_cc?match_typed_checked(value,vlen,mc->single_cc,mc->fs,hdr2,&matched):
        criteria_match_tree_checked(value,vlen,mc->tree,mc->fs,hdr2,&matched);
    if(rc){mc->predicate_error=errno?errno:EILSEQ;return 1;}
    if (matched) mc->count++;
    return 0;
}

typedef struct {
    SlotcaskDb             *db;
    int                     kf_shard_id;
    int                    *stop_flag;
    FILE                   *parent_out;
    FieldSchema            *fs;
    const CompiledCriterion *single_cc;
    const CriteriaNode      *tree;
    QueryDeadline          *dl;
    int64_t                *out_count;
    int predicate_error;
    int scan_errno;            /* nonzero: this shard's scan failed (rows are missing) */
} KfMatchShardArg;

static void *kf_match_shard_worker(void *raw) {
    KfMatchShardArg *arg = (KfMatchShardArg *)raw;
    g_out = arg->parent_out ? arg->parent_out : stdout;
    if (__atomic_load_n(arg->stop_flag, __ATOMIC_RELAXED)) return NULL;
    KfMatchCtx mc = {
        .fs = arg->fs, .single_cc = arg->single_cc, .tree = arg->tree,
        .dl = arg->dl, .dl_counter = 0, .count = 0,
    };
    if (slotcask_scan_live_kf_one(arg->db, arg->kf_shard_id,
                                  kf_live_match_cb, &mc, arg->stop_flag) != 0)
        arg->scan_errno = errno ? errno : EIO;
    arg->predicate_error=mc.predicate_error;
    if (mc.count > 0)
        __atomic_add_fetch(arg->out_count, mc.count, __ATOMIC_RELAXED);
    return NULL;
}

/* Kf-driven inline-match count: one worker per Kf shard, matches the
   criteria against validated values, sums per-shard counts. */
int scan_shards_v2_o_direct_match_checked(SlotcaskDb *db,
                                    FieldSchema *fs,
                                    const CompiledCriterion *single_cc,
                                    const CriteriaNode *tree,
                                    QueryDeadline *dl,
                                    int64_t *out_count)
{
    if(!db||db->num_shards<=0||!out_count){errno=EINVAL;return -1;}
    *out_count = 0;

    int stop_flag = 0;
    FILE *parent_out = g_out;

    KfMatchShardArg *args = calloc((size_t)db->num_shards, sizeof(*args));
    if (!args) {
        for (int s = 0; s < db->num_shards && !stop_flag; s++) {
            KfMatchCtx mc = {
                .fs = fs, .single_cc = single_cc, .tree = tree,
                .dl = dl, .dl_counter = 0, .count = 0,
            };
            int src = slotcask_scan_live_kf_one(db, s, kf_live_match_cb, &mc, &stop_flag);
            int serr = errno ? errno : EIO;
            if(mc.predicate_error){*out_count=0;errno=mc.predicate_error;return -1;}
            if(src!=0){*out_count=0;errno=serr;return -1;}
            *out_count += mc.count;
        }
        return 0;
    }
    for (int s = 0; s < db->num_shards; s++) {
        args[s].db = db;
        args[s].kf_shard_id = s;
        args[s].stop_flag = &stop_flag;
        args[s].parent_out = parent_out;
        args[s].fs = fs;
        args[s].single_cc = single_cc;
        args[s].tree = tree;
        args[s].dl = dl;
        args[s].out_count = out_count;
    }
    parallel_for_io(kf_match_shard_worker, args, db->num_shards,
                    sizeof(*args));
    int error=0;for(int i=0;i<db->num_shards;i++){if(args[i].predicate_error)error=args[i].predicate_error;else if(!error&&args[i].scan_errno)error=args[i].scan_errno;}
    free(args);
    if(error){*out_count=0;errno=error;return -1;}
    return 0;
}

/* Dispatch helper: callers that have a Schema in scope use this to pick
   the right scan path. Returns 0 on success, -1 if v2 dispatch failed
   (caller can fall back to the legacy path or report no rows). */
int scan_dispatch(const char *db_root, const char *object,
                  const Schema *sc, const char *data_dir,
                  scan_callback cb, void *ctx) {
    SlotcaskSchemaInfo info = {
        .splits = sc->splits, .slot_size = sc->slot_size,
        .streams = sc->streams,
    };
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(db_root, object, &info);
    if (!sdb) {
        LOG_WARN(LOG_SUB_SLOTCASK, "scan_dispatch: slotcask_registry_get failed for %s/%s", db_root, object);
        return -1;
    }
    return scan_shards_v2_o_direct(sdb, cb, ctx);
}

/* ========== Index-driven record lookup dispatch ==========
 *
 * Indexed query paths (PRIMARY_LEAF / INTERSECT / KEYSET) get a list of
 * 16-byte hashes from the btree and need to fetch the underlying record.
 * slotcask_lookup_by_hash gives transient pointers under the segcache
 * rdlock — we copy key+value into a malloc'd buffer that outlives the
 * cb so callers can hold the reference past release_record_ref.
 *
 * The (key, val) pointers are laid out contiguously so callers using
 * the historical (key followed by val) layout still work unchanged.
 */

static int v2_record_capture_cb(const uint8_t hash[16],
                                 const void *key, size_t klen,
                                 const void *value, size_t vlen,
                                 uint8_t hdr2, void *ctx) {
    (void)hash;
    RecordRef *r = (RecordRef *)ctx;
    size_t total = klen + vlen + 1;
    r->v2_buf = (total <= sizeof(r->inline_buf)) ? r->inline_buf : malloc(total);
    if (!r->v2_buf) { errno = ENOMEM; return 1; }
    memcpy(r->v2_buf, key, klen);
    if (vlen) memcpy(r->v2_buf + klen, value, vlen);
    r->v2_buf[klen + vlen] = 0;
    r->key = r->v2_buf;
    r->klen = klen;
    r->val = r->v2_buf + klen;
    r->vlen = vlen;
    r->hdr2 = hdr2;
    return 1;  /* found; stop */
}

/* Three-way lookup: 0 = found, 1 = not found, -1 = error (errno set: registry
   or keyfile open failure, or ENOMEM copying the record). read_record_ref
   below folds 1 and -1 together for callers that only need "got a record". */
int read_record_ref_status(const char *db_root, const char *object,
                          const Schema *sch, const uint8_t hash[16],
                          RecordRef *out) {
    memset(out, 0, sizeof(*out));
    SlotcaskSchemaInfo info = {
        .splits = sch->splits, .slot_size = sch->slot_size,
        .streams = sch->streams,
    };
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(db_root, object, &info);
    if (!sdb) {
        LOG_WARN(LOG_SUB_SLOTCASK, "read_record_ref: slotcask_registry_get failed for %s/%s", db_root, object);
        errno = EIO;
        return -1;
    }
    errno = 0;
    if (slotcask_lookup_by_hash(sdb, hash, v2_record_capture_cb, out) != 0) {
        if (!errno) errno = EIO;
        return -1;
    }
    if (out->v2_buf) return 0;
    /* The capture callback stops the scan after allocating; a miss leaves
       v2_buf NULL. An allocation failure also leaves it NULL but sets ENOMEM. */
    if (errno == ENOMEM) return -1;
    return 1;
}

int read_record_ref(const char *db_root, const char *object,
                    const Schema *sch, const uint8_t hash[16],
                    RecordRef *out) {
    return read_record_ref_status(db_root, object, sch, hash, out) == 0 ? 0 : -1;
}

/* Non-blocking counterpart. Returns 0 (found), 1 (not found / registry
   lookup failed), or 2 (would block on the kfcache rdlock — caller must
   release whatever else it holds and retry with the blocking
   read_record_ref). See slotcask_lookup_by_hash_try. */
int read_record_ref_try(const char *db_root, const char *object,
                        const Schema *sch, const uint8_t hash[16],
                        RecordRef *out) {
    memset(out, 0, sizeof(*out));
    SlotcaskSchemaInfo info = {
        .splits = sch->splits, .slot_size = sch->slot_size,
        .streams = sch->streams,
    };
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(db_root, object, &info);
    if (!sdb) {
        LOG_WARN(LOG_SUB_SLOTCASK, "read_record_ref_try: slotcask_registry_get failed for %s/%s", db_root, object);
        errno = EIO;
        return -1;
    }
    int rc = slotcask_lookup_by_hash_try(sdb, hash, v2_record_capture_cb, out);
    if (rc == 2) return 2;
    if (rc < 0) { if (!errno) errno = EIO; return -1; }
    if (out->v2_buf) return 0;
    return errno == ENOMEM ? -1 : 1;
}

void release_record_ref(RecordRef *r) {
    if (!r) return;
    /* Only free the malloc'd fallback — inline_buf is part of the
       caller's own RecordRef and needs no explicit release. */
    if (r->v2_buf && r->v2_buf != r->inline_buf) free(r->v2_buf);
    r->v2_buf = NULL;
    r->key = r->val = NULL;
    r->klen = r->vlen = 0;
}

/* ========== FIELD DECODE ========== */

void init_field_schema(FieldSchema *fs, const char *db_root, const char *object) {
    fs->ts = load_typed_schema(db_root, object);
    fs->nfields = 0;
    Schema sc = load_schema(db_root, object);
    fs->auto_key = sc.auto_key;
    fs->auto_key_schema_snapshot = sc;
}

/* Extract a field value from stored data as string.
   Returns malloc'd string. Caller must free. */
char *decode_field(const char *raw, size_t raw_len, const char *field, FieldSchema *fs, uint8_t hdr2) {
    if (fs && fs->ts) {
        /* Typed binary: handle composite fields */
        if (strchr(field, '+')) {
            char fb[256]; strncpy(fb, field, 255); fb[255] = '\0';
            /* Grows (doubling) to fit the full concatenation -- never
               truncates. decode_field's composite path also feeds
               criteria matching (query_plan.c), ordering (query.c), and
               aggregate grouping (query_aggregate.c); truncating here
               would silently collapse distinct values sharing a common
               prefix into the same match/sort-key/group-bucket. */
            size_t cap = 256;
            char *cat = malloc(cap);
            if (!cat) return NULL;
            int cp = 0;
            char *_tok_save = NULL; char *tok = strtok_r(fb, "+", &_tok_save);
            while (tok) {
                int idx = typed_field_index(fs->ts, tok);
                if (idx >= 0) {
                    char *v = typed_get_field_str(fs->ts, (const uint8_t *)raw, (int)raw_len, idx, hdr2);
                    if (v) {
                        int sl = strlen(v);
                        if ((size_t)cp + (size_t)sl + 1 > cap) {
                            size_t need = (size_t)cp + (size_t)sl + 1;
                            size_t new_cap = cap;
                            while (new_cap < need) new_cap *= 2;
                            char *ncat = realloc(cat, new_cap);
                            if (!ncat) { free(cat); free(v); return NULL; }
                            cat = ncat; cap = new_cap;
                        }
                        memcpy(cat + cp, v, sl); cp += sl;
                        free(v);
                    }
                }
                tok = strtok_r(NULL, "+", &_tok_save);
            }
            cat[cp] = '\0';
            if (cp == 0) { free(cat); return NULL; }
            return cat;
        }
        int idx = typed_field_index(fs->ts, field);
        return typed_get_field_str(fs->ts, (const uint8_t *)raw, (int)raw_len, idx, hdr2);
    }
    return NULL;
}

char *json_escape_field(char *v) {
    if (!v) return NULL;
    size_t len = strlen(v);
    char *esc = malloc(len * 6 + 1);
    if (!esc) {
        LOG_ERROR(LOG_SUB_QUERY, "json_escape_field: malloc %zu bytes failed", len * 6 + 1);
        free(v); return NULL;
    }
    int n = json_escape_into(esc, len * 6 + 1, v, len);
    free(v);
    if (n < 0) {
        LOG_ERROR(LOG_SUB_QUERY, "json_escape_field: json_escape_into overflowed a %zu-byte buffer", len * 6 + 1);
        free(esc); return NULL;
    }
    esc[n] = '\0';
    return esc;
}

char *json_projected_field(const char *raw, size_t raw_len, const char *field,
                           FieldSchema *fs, uint8_t hdr2) {
    if(fs&&fs->ts)
        return typed_packed_named_json(fs->ts,(const uint8_t*)raw,raw_len,hdr2,field,SIZE_MAX);
    return NULL;
}

/* Unprojected rows-format cell for typed field idx: the JSON-quoted
   value, or the bare literal null when the field is NULL on a nullmap
   record (§2.3 — same rendering json_projected_field applies to the
   projected path). Legacy absent fields and corrupt flagged records
   (EILSEQ) keep the caller's "" cell fallback. Consumes nothing the
   caller owns; returns a malloc'd string or NULL. */
char *json_typed_row_cell(const TypedSchema *ts, const uint8_t *raw,
                          int raw_len, int idx, uint8_t hdr2) {
    if (!ts || idx < 0 || idx >= ts->nfields) return NULL;
    if(raw_len<0){errno=EILSEQ;return NULL;}
    return typed_packed_projected_cell(ts,raw,(size_t)raw_len,hdr2,(size_t)idx,SIZE_MAX);
}

char *json_escape_const(const char *v) {
    if (!v) return NULL;
    size_t len = strlen(v);
    char *esc = malloc(len * 6 + 1);
    if (!esc) {
        LOG_ERROR(LOG_SUB_QUERY, "json_escape_const: malloc %zu bytes failed", len * 6 + 1);
        return NULL;
    }
    int n = json_escape_into(esc, len * 6 + 1, v, len);
    if (n < 0) {
        LOG_ERROR(LOG_SUB_QUERY, "json_escape_const: json_escape_into overflowed a %zu-byte buffer", len * 6 + 1);
        free(esc); return NULL;
    }
    esc[n] = '\0';
    return esc;
}

/* CompiledCriterion is now defined in types.h — visible to io_direct.c's
   batch matchers.  Keep only the LikeKind forward decl for code that still
   references the name directly. */

/* ========== Parallel fetch: collect hashes → group by shard → parallel fetch ========== */

/* Shared hash entry for collected B+ tree results (used by find) */
int cmp_by_shard(const void *a, const void *b) {
    return ((const CollectedHash *)a)->shard_id - ((const CollectedHash *)b)->shard_id;
}

/* Sort `batch` in place by shard_id and split into per-shard groups. The
   group_starts[i]/group_sizes[i] pair describes a contiguous run of entries
   with the same shard_id, suitable for fan-out to per-shard workers.
   Returns the number of groups emitted (≤ max_groups). Excess shards beyond
   max_groups fold into the final group — same behavior the inline copies
   shipped before this was extracted. */
int shard_group_batch(CollectedHash *batch, int batch_count,
                             int *group_starts, int *group_sizes,
                             int max_groups) {
    if (batch_count == 0) return 0;
    qsort(batch, batch_count, sizeof(CollectedHash), cmp_by_shard);
    int n = 0;
    int prev_sid = -1;
    for (int i = 0; i < batch_count && n < max_groups; i++) {
        if (batch[i].shard_id != prev_sid) {
            group_starts[n] = i;
            if (n > 0) group_sizes[n - 1] = i - group_starts[n - 1];
            prev_sid = batch[i].shard_id;
            n++;
        }
    }
    if (n > 0) group_sizes[n - 1] = batch_count - group_starts[n - 1];
    return n;
}

/* Tenant-root form of schema_conf_edit(SCO_UPDATE_SPLITS_STREAMS): `db_root`
   is the effective (tenant) root <real root>/<dir>. Returns 0 on success,
   -1 on failure, including a visible-but-unsynced publish (rc 1). */
int update_schema_conf_splits_streams(const char *db_root, const char *object,
                                             int new_splits, int new_streams) {
    char root[PATH_MAX];
    const char *dir;
    if (schema_conf_split_root(db_root, root, sizeof(root), &dir) != 0) return -1;
    SchemaConfSpec spec = { .splits = new_splits, .streams = new_streams };
    return schema_conf_edit(root, SCO_UPDATE_SPLITS_STREAMS, dir, object, &spec) == 0
               ? 0 : -1;
}


/* Defined in config.c — see header doc-comment there. Declared locally
   because config.c's helpers live across the layering boundary and the
   project's convention is to forward-declare at the point of use rather
   than introduce a cross-cutting header for two functions. */
extern int parse_default_modifier(char *type_spec_inout, TypedField *tf);
extern int gen_uuid4_raw(uint8_t out[16]);
extern long long seq_next_val_batch(const char *db_root, const char *object,
                                     const char *seq_name, int n);
extern void encode_field(const TypedField *f, const char *val, uint8_t *out);

/* Parse a single fields.conf-style line "name:type[:param][:default=...]"
   into a TypedField. Returns 1 on success, 0 on failure (bad line). Does
   NOT set offset. Default-modifier suffix is captured on out->default_kind
   / default_val so both add-field's rebuild append and edit-field carry
   the new default through end-to-end. */
int parse_field_line(const char *line, TypedField *out) {
    const char *colon = strchr(line, ':');
    if (!colon || colon == line) return 0;
    size_t nlen = colon - line;
    if (nlen >= sizeof(out->name)) return 0;
    out->name_len=(int)nlen;
    memcpy(out->name, line, nlen);
    out->name[nlen] = '\0';
    /* Strip default-modifier suffix into out->default_kind/default_val so
       both add-field's rebuild append AND edit-field carry computed
       defaults through end-to-end. Without this, parse_field_type would
       see "int:default=99" and return FT_NONE (no exact-match), making
       cmd_edit_fields reject every :default= edit. Heap copy: the type
       portion can be up to MAX_FIELD_DEF bytes (enum value lists) and
       parse_default_modifier mutates the buffer — the caller reuses the
       original line verbatim for the fields.conf write. */
    char *clean_spec = strdup(colon + 1);
    if (!clean_spec) return 0;
    if (parse_default_modifier_checked(clean_spec, out) < 0) {
        /* Invalid modifier structure — reject the line; the caller
           emits "Invalid field line". */
        free(clean_spec);
        return 0;
    }
    if(typed_legacy_decl_size(clean_spec)<=0){free(clean_spec);return 0;}
    parse_field_type(clean_spec,out);
    free(clean_spec);
    return out->type != FT_NONE && out->size > 0 && !typed_default_validate(out);
}

int parse_field_line_packed(const char *line, TypedField *out, PkrField *pf_out) {
    const char *colon = strchr(line, ':');
    if (!colon || colon == line) return 0;
    size_t nlen = colon - line;
    if (nlen >= sizeof(out->name)) return 0;
    if (validate_packed_field_type(line) <= 0) return 0;   /* the single packed-grammar authority */
    out->name_len = (int)nlen;
    memcpy(out->name, line, nlen);
    out->name[nlen] = '\0';
    char *clean_spec = strdup(colon + 1);
    if (!clean_spec) return 0;
    if (parse_default_modifier_checked(clean_spec, out) < 0) { free(clean_spec); return 0; }
    PkrField pf = {0};
    int ok = 0;
    if (!strncmp(clean_spec, "varchar", 7) || !strncmp(clean_spec, "numeric", 7) ||
        !strcmp(clean_spec, "currency")) {
        if (pkr_field_parse(clean_spec, &pf) == DEC_OK) {
            out->type = pf.kind == PKR_VARCHAR ? FT_VARCHAR : FT_NUMERIC;
            out->size = (int)pf.width;
            out->numeric_scale = pf.scale;
            ok = 1;
        }
    } else {
        parse_field_type(clean_spec, out);
        ok = out->type != FT_NONE && out->size > 0 && pkr_field_fixed((uint32_t)out->size, &pf) == DEC_OK &&
             !typed_default_validate(out);
    }
    free(clean_spec);
    if (ok && pf_out) *pf_out = pf;
    return ok;
}

int packed_read_decl_lines(const char *obj_dir, char ***lines_out, size_t *n_out) {
    *lines_out = NULL;
    *n_out = 0;
    char path[PATH_MAX];
    if (snprintf(path, sizeof(path), "%s/fields.conf", obj_dir) >= (int)sizeof(path)) return -1;
    FILE *f = fopen_shed(path, "r");
    if (!f) return -1;
    char **v = calloc(MAX_FIELDS, sizeof(char *));
    size_t n = 0;
    if (!v) { fclose(f); return -1; }
    for (;;) {
        int rderr = 0;
        char *line = conf_read_line(f, MAX_FIELD_DEF, &rderr);
        if (!line) {
            if (rderr) goto fail;   /* any read failure (EBADMSG NUL byte, EOVERFLOW, I/O) -> -1 */
            break;
        }
        if (line[0] == '\0' || line[0] == '#' || !strchr(line, ':')) { free(line); continue; }
        if (n >= MAX_FIELDS) { free(line); goto fail; }
        v[n++] = line;
    }
    fclose(f);
    *lines_out = v;
    *n_out = n;
    return 0;
fail:
    fclose(f);
    packed_free_decl_lines(v, n);
    return -1;
}

void packed_free_decl_lines(char **lines, size_t n) {
    if (!lines) return;
    for (size_t i = 0; i < n; i++) free(lines[i]);
    free(lines);
}



/* === v2 (slotcask) rebuild path ===
 *
 * Used by add-fields, vacuum --compact, and vacuum --splits when the object
 * is storage_version=2. Caller holds objlock_wrlock — no concurrent ops can
 * race with the rebuild.
 *
 * Strategy: stage the object's current slotcask data files into a
 * `.legacy/` subdir, open a read-only slotcask handle against that dir,
 * open a fresh write handle in the object root with the new schema, walk
 * legacy via slotcask_walk_live, transform each record (memcpy by
 * new_to_old field map; new fields stay zero from calloc), insert into
 * new. fields.conf and schema.conf rewrites mirror v1. .legacy/ is
 * removed on success; on crash mid-rebuild the operator restores
 * the .legacy contents back into the object root. */
/* Per-new-field backfill state for the rebuild walk. Only populated for
   fields with new_to_old==-1 AND default_kind not in {DK_NONE, DK_AUTO_*}.
   DK_AUTO_CREATE / DK_AUTO_UPDATE stay inert during backfill — they're
   insert/update-time generators, not "stamp on every existing record"
   semantics. (Existing records' creation time is unknown; setting it to
   "now" would lie about history.) */
typedef struct {
    int kind;              /* DK_LITERAL / DK_SEQ / DK_UUID / DK_RANDOM */
    /* DK_SEQ pre-allocated range [seq_start, seq_start+seq_count-1].
       Walk worker atomically claims via fetch_add on seq_next. */
    _Atomic int64_t seq_next;
    int64_t         seq_start;
    int64_t         seq_count;
    /* DK_RANDOM byte count (parsed from default_val once up-front). */
    int random_bytes;
} BackfillSpec;

typedef struct RebuildBatch RebuildBatch;

typedef struct {
    SlotcaskDb        *new_db;
    const TypedSchema *old_ts;
    TypedSchema       *new_ts;
    int               *new_to_old;
    int                slot_changed;
    uint64_t           live_count;
    int                error;
    /* Per-new-field backfill state; indexed by new_ts field index.
       Entries for fields that don't need backfill have kind=DK_NONE. */
    BackfillSpec      *backfill;     /* malloc'd in rebuild_object_v2; size = new_ts->nfields */
    const char        *db_root;       /* for seq_next_val_batch (DK_SEQ pre-reserve) */
    const char        *object;
    char               why[192];      /* packed recompose: first failure, JSON-safe */
    RebuildBatch      *batch;         /* bounded per-kf-shard insert batches */
} V2RebuildCtx;

/* Re-encode one field's bytes from old size/scale to new. Same-type only;
   caller (cmd_edit_fields) refuses cross-type edits up front.

     FT_VARCHAR  — copy [uint16 BE length][content], clamp to new capacity.
                   varchar shrink that would clip content is rejected
                   pre-flight; here we trust caller.
     FT_INT/LONG/SHORT — decode BE signed, re-encode at new size with sign
                   extension on widen, truncation on narrow. Narrow
                   overflow caught pre-flight.
     FT_NUMERIC  — int64 BE scaled by 10^S. Rescale on S change.
     FT_FLOAT/DOUBLE — natural widen by IEEE 754 cast (caller validates).
     FT_DATETIME  — 6B → 7B widen only: zero-extend the 2-byte BE
                   seconds-of-day into 3 bytes. Other size pairs take the
                   defensive prefix copy.
     other types — same size required; defensive memcpy. */
void transform_field_value(const TypedField *old_f,
                                   const TypedField *new_f,
                                   const uint8_t *src,
                                   uint8_t *dst) {
    /* No-op if size + scale identical (transform shouldn't have been
       called, but be defensive). */
    if (old_f->size == new_f->size &&
        old_f->numeric_scale == new_f->numeric_scale) {
        memcpy(dst, src, old_f->size);
        return;
    }

    switch (old_f->type) {
    case FT_VARCHAR: {
        uint16_t old_clen = ((uint16_t)src[0] << 8) | (uint16_t)src[1];
        uint16_t new_cap  = (uint16_t)(new_f->size >= 2 ? new_f->size - 2 : 0);
        uint16_t copy_len = old_clen <= new_cap ? old_clen : new_cap;
        dst[0] = (uint8_t)(copy_len >> 8);
        dst[1] = (uint8_t)(copy_len & 0xFF);
        if (copy_len > 0) memcpy(dst + 2, src + 2, copy_len);
        /* trailing slack in dst remains zero from caller's calloc */
        return;
    }
    case FT_INT:
    case FT_LONG:
    case FT_SHORT: {
        uint64_t u = 0;
        for (int i = 0; i < old_f->size; i++) u = (u << 8) | src[i];
        unsigned sext = (unsigned)(64 - old_f->size * 8);
        int64_t v = (int64_t)(u << sext) >> sext;  /* sign extend (arith >>) */
        for (int i = new_f->size; i-- > 0; ) {
            dst[i] = (uint8_t)(v & 0xFF);
            v >>= 8;
        }
        return;
    }
    case FT_NUMERIC: {
        uint64_t u = 0;
        for (int i = 0; i < old_f->size; i++) u = (u << 8) | src[i];
        unsigned sext = (unsigned)(64 - old_f->size * 8);
        int64_t v = (int64_t)(u << sext) >> sext;  /* sign extend (arith >>) */
        int delta = new_f->numeric_scale - old_f->numeric_scale;
        if (delta > 0) {
            int64_t mult = 1;
            for (int i = 0; i < delta; i++) mult *= 10;
            v *= mult;
        } else if (delta < 0) {
            int64_t div = 1;
            for (int i = 0; i < -delta; i++) div *= 10;
            v /= div;  /* truncates toward zero, matches Postgres */
        }
        for (size_t i = new_f->size; i-- > 0; ) {
            dst[i] = (uint8_t)(v & 0xFF);
            v >>= 8;
        }
        return;
    }
    case FT_FLOAT: {
        /* float → double widen. Other float edits not supported. */
        if (new_f->type == FT_DOUBLE && new_f->size == 8) {
            /* Stored float bytes are native-order (written by memcpy in
               encode_field); widen with memcpy in both directions so the
               exact stored binary32 becomes its exact binary64. The old
               big-endian reinterpretation destroyed every widened value
               (for example, 3.25 became 5.34788e-318). */
            float fv;
            memcpy(&fv, src, 4);
            double dv = (double)fv;
            memcpy(dst, &dv, 8);
            return;
        }
        memcpy(dst, src, old_f->size < new_f->size ? old_f->size : new_f->size);
        return;
    }
    case FT_ENUM:
        /* 1B → 2B widen: zero-extend the byte index. The existing index
           value stays unchanged (record at byte 0x05 in 1B becomes
           0x00 0x05 in 2B). 2B → 1B narrow is rejected by the enum diff
           validator above; same-width edits short-circuit via
           field_needs_transform=0 before we get here. */
        if (new_f->size == 2 && old_f->size == 1) {
            dst[0] = 0x00;
            dst[1] = src[0];
            return;
        }
        memcpy(dst, src, old_f->size < new_f->size ? old_f->size : new_f->size);
        return;
    case FT_DATETIME: {
        /* 6 → 7 widen: zero-extend the 2-byte BE seconds-of-day into 3
           bytes. Values already truncated by the old encoder keep their
           stored meaning. */
        if (old_f->size == 6 && new_f->size == 7) {
            uint32_t seconds = ((uint32_t)src[4] << 8) | (uint32_t)src[5];
            memcpy(dst, src, 4);
            dst[4] = (uint8_t)(seconds >> 16);
            dst[5] = (uint8_t)(seconds >> 8);
            dst[6] = (uint8_t)seconds;
            return;
        }
        memcpy(dst, src, old_f->size < new_f->size ? old_f->size : new_f->size);
        return;
    }
    default:
        /* Same-size paths fell through above. Anything else: best-effort
           prefix copy. Caller should have refused. */
        memcpy(dst, src, old_f->size < new_f->size ? old_f->size : new_f->size);
        return;
    }
}

/* True if old_f → new_f requires byte-level re-encoding (not just memcpy). */
inline int field_needs_transform(const TypedField *old_f,
                                         const TypedField *new_f) {
    if (old_f->size != new_f->size) return 1;
    if (old_f->type == FT_NUMERIC &&
        old_f->numeric_scale != new_f->numeric_scale) return 1;
    return 0;
}

/* ===================== Packed recompose (R5b) ===================== */

static void layout_diag_key(char *out, size_t cap, const void *key, size_t klen);
static void layout_diag_key(char *out, size_t cap, const void *key, size_t klen) {
    const uint8_t *k = (const uint8_t *)key;
    size_t n = klen < 32 ? klen : 32;
    int printable = 1;
    for (size_t i = 0; i < n; i++) if (k[i] < 0x20 || k[i] > 0x7e) printable = 0;
    size_t o = 0;
    for (size_t i = 0; i < n && o + 3 < cap; i++)
        SB_APPEND(out, o, cap, printable ? "%c" : "%02x", k[i]);
    if (klen > n && o + 4 < cap) snprintf(out + o, cap - o, "...");
    else if (o < cap) out[o] = '\0';
}

/* Replace every byte that could break the {"error":"..."} envelope. */
static void packed_json_safe(char *s) {
    for (; *s; s++)
        if (*s == '"' || *s == '\\' || (unsigned char)*s < 0x20 || (unsigned char)*s > 0x7e) *s = '?';
}

typedef struct {
    const TypedSchema *old_ts;
    const TypedSchema *new_ts;
    const int         *new_to_old;   /* new index -> old index; -1 = added field */
    BackfillSpec      *backfill;     /* per NEW field; NULL when nothing is added */
} PackedRowCtx;

static int64_t packed_be_signed(const uint8_t *p, uint32_t w) {
    uint64_t u = 0;
    for (uint32_t i = 0; i < w; i++) u = (u << 8) | p[i];
    unsigned sh = 64u - 8u * w;
    return (int64_t)(u << sh) >> sh;   /* arithmetic shift, same as decode_be_signed */
}

/* Exact decimal text of a numeric payload. 0 ok (*text malloc'd), -1 error. */
static int packed_numeric_text(const uint8_t *payload, size_t n, char **text, size_t *tlen) {
    dec_t d;
    dec_init(&d);
    if (dec_unpack(payload, n, &d) != DEC_OK) { dec_free(&d); return -1; }
    size_t need = dec_text_len(&d), used = 0;
    char *buf = malloc(need ? need : 1);
    if (!buf || dec_to_text(&d, buf, need, &used) != DEC_OK) { free(buf); dec_free(&d); return -1; }
    dec_free(&d);
    *text = buf;
    *tlen = strlen(buf);
    return 0;
}

/* Convert one present OLD cell to the NEW field's declaration.
   0 ok, 1 the value does not fit (why), -1 hard error (why).
   Borrowed cells point into the OLD record, which outlives the TypedPrepared
   (the row is composed before the caller returns). Owned buffers are handed to
   p->owned[k] and released by typed_prepared_free. */
static int packed_convert_cell(const TypedField *of, const PkrField *opf,
                               const TypedField *nf, const PkrField *npf,
                               const TypedRowSpan *sp, TypedPrepared *p, int k,
                               char *why, size_t whysz) {
    if (opf->kind != npf->kind) {
        snprintf(why, whysz, "unsupported transition between field kinds");
        return -1;
    }
    if (npf->kind == PKR_VARCHAR) {
        if (sp->len > npf->payload_max) {
            snprintf(why, whysz, "varchar: value of length %zu exceeds new cap %u",
                     sp->len, npf->payload_max);
            return 1;
        }
        p->cells[k] = (PkrCell){sp->data, sp->len, 0};
        return 0;
    }
    if (npf->kind == PKR_NUMERIC) {
        if (opf->bare == npf->bare && opf->precision == npf->precision &&
            opf->scale == npf->scale) {
            p->cells[k] = (PkrCell){sp->data, sp->len, 0};   /* currency<->numeric(19,4): same bytes */
            return 0;
        }
        char *text = NULL;
        size_t tlen = 0;
        if (packed_numeric_text(sp->data, sp->len, &text, &tlen) != 0) {
            snprintf(why, whysz, "malformed numeric payload");
            return -1;
        }
        TypedInput in = {text, tlen, 1, 0, 0};
        char err[96] = {0};
        errno = 0;   /* classify ENOMEM only if the callee set it */
        int rc = typed_prepared_set(p, (size_t)k, &in, err, sizeof(err));
        int en = errno;
        if (rc) {
            if (npf->bare)
                snprintf(why, whysz, "numeric: value %.60s is not representable: %s", text, err);
            else
                snprintf(why, whysz, "numeric: value %.60s does not fit numeric(%d,%d): %s",
                         text, npf->precision, npf->scale, err);
        }
        free(text);
        return rc ? (en == ENOMEM ? -1 : 1) : 0;
    }
    /* PKR_FIXED */
    if (opf->width == npf->width) {   /* same width ⇒ same encoding (cross-type edits were refused earlier) */
        p->cells[k] = (PkrCell){sp->data, sp->len, 0};
        return 0;
    }
    int oint = of->type == FT_SHORT || of->type == FT_INT || of->type == FT_LONG;
    int nint = nf->type == FT_SHORT || nf->type == FT_INT || nf->type == FT_LONG;
    uint8_t *b = NULL;
    if (oint && nint) {
        int64_t v = packed_be_signed(sp->data, opf->width);
        if (npf->width < opf->width) {
            int64_t lo = -(INT64_C(1) << (npf->width * 8 - 1));
            int64_t hi = (INT64_C(1) << (npf->width * 8 - 1)) - 1;
            if (v < lo || v > hi) {
                snprintf(why, whysz, "integer narrow: value %lld out of range [%lld, %lld]",
                         (long long)v, (long long)lo, (long long)hi);
                return 1;
            }
        }
        b = malloc(npf->width);
        if (!b) { snprintf(why, whysz, "out of memory"); return -1; }
        for (uint32_t i = npf->width; i-- > 0; ) { b[i] = (uint8_t)(v & 0xFF); v >>= 8; }
    } else if (of->type == FT_FLOAT && nf->type == FT_DOUBLE &&
               opf->width == 4 && npf->width == 8) {
        float fv;
        double dv;
        memcpy(&fv, sp->data, 4);       /* stored native-order by encode_field */
        dv = (double)fv;
        b = malloc(8);
        if (!b) { snprintf(why, whysz, "out of memory"); return -1; }
        memcpy(b, &dv, 8);
    } else if (of->type == FT_ENUM && nf->type == FT_ENUM &&
               opf->width == 1 && npf->width == 2) {
        b = malloc(2);
        if (!b) { snprintf(why, whysz, "out of memory"); return -1; }
        b[0] = 0;
        b[1] = sp->data[0];
    } else {
        snprintf(why, whysz, "unsupported fixed-width transition (%u -> %u bytes)",
                 opf->width, npf->width);
        return -1;
    }
    free(p->owned[k]);
    p->owned[k] = b;
    p->cells[k] = (PkrCell){b, npf->width, 0};
    return 0;
}

/* Encode `text` as field k's value (strict packed grammar). 0 ok, -1 + err. */
static int packed_set_text(TypedPrepared *p, int k, const char *text, char *err, size_t errsz) {
    TypedInput in = {text, strlen(text), 1, 0, 0};
    return typed_prepared_set(p, (size_t)k, &in, err, errsz) == 0 ? 0 : -1;
}

/* Value for a field that did not exist in OLD. 0 ok, 1 unstorable, -1 hard. */
static int packed_fill_added(const PackedRowCtx *ctx, TypedPrepared *p, int k,
                             char *why, size_t whysz) {
    const TypedField *nf = &ctx->new_ts->fields[k];
    BackfillSpec *bf = ctx->backfill ? &ctx->backfill[k] : NULL;
    char text[600];
    const char *src = NULL;
    switch (bf ? bf->kind : DK_NONE) {
    case DK_LITERAL:
        src = nf->default_val;
        break;
    case DK_SEQ: {
        int64_t v = atomic_fetch_add_explicit(&bf->seq_next, 1, memory_order_relaxed);
        snprintf(text, sizeof(text), "%lld", (long long)v);
        src = text;
        break;
    }
    case DK_UUID: {
        uint8_t raw[16];
        if (gen_uuid4_raw(raw) != 0) { snprintf(why, whysz, "uuid generator failed"); return -1; }
        snprintf(text, sizeof(text),
                 "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
                 raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
                 raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15]);
        src = text;
        break;
    }
    case DK_RANDOM: {
        int n = bf->random_bytes;
        uint8_t raw[256];
        if (n <= 0 || n > 256 || fill_random(raw, (size_t)n) != 0) {
            snprintf(why, whysz, "random generator failed");
            return -1;
        }
        for (int i = 0; i < n; i++) snprintf(text + i * 2, 3, "%02x", raw[i]);
        src = text;
        break;
    }
    default:   /* DK_NONE, DK_AUTO_CREATE, DK_AUTO_UPDATE: inert during backfill (A-2) */
        break;
    }
    if (!src) {
        /* No usable default (A-1): NULL for a nullable field, refusal for NOT NULL. */
        if (nf->not_null) {
            snprintf(why, whysz, "Field '%s' is NOT NULL and has no default; existing rows cannot be backfilled", nf->name);
            return 1;
        }
        p->cells[k] = (PkrCell){NULL, 0, 1};
        return 0;
    }
    char err[96] = {0};
    errno = 0;   /* classify ENOMEM only if the callee set it */
    int rc = packed_set_text(p, k, src, err, sizeof(err));
    if (rc) {
        int en = errno;
        snprintf(why, whysz, "default for field '%s' cannot be stored: %s",
                 nf->name, err[0] ? err : "invalid value");
        return en == ENOMEM ? -1 : 1;
    }
    return 0;
}

/* Re-compose one OLD packed record under the NEW packed schema.
   0 ok (*out malloc'd), 1 value does not fit (*bad_field, why), -1 hard error. */
static int packed_recompose_record(const PackedRowCtx *ctx, size_t klen,
                                   const void *value, size_t vlen, uint8_t hdr2,
                                   uint8_t **out, size_t *outlen,
                                   int *bad_field, char *why, size_t whysz) {
    const TypedSchema *ots = ctx->old_ts, *nts = ctx->new_ts;
    *out = NULL; *outlen = 0; *bad_field = -1;
    TypedRowView view;
    if (typed_row_open(ots, (const uint8_t *)value, vlen, hdr2, &view) != 0) {
        snprintf(why, whysz, "malformed source record (hdr2=%u vlen=%zu)", hdr2, vlen);
        return -1;
    }
    TypedPrepared p;
    typed_prepared_init(&p);
    typed_prepared_bind(&p, nts);
    int rc = -1;
    for (int k = 0; k < nts->nfields; k++) {
        const TypedField *nf = &nts->fields[k];
        int oi = ctx->new_to_old[k];
        if (nf->removed) { p.cells[k] = (PkrCell){NULL, 0, 1}; continue; }
        if (oi < 0) {
            rc = packed_fill_added(ctx, &p, k, why, whysz);
            if (rc) { *bad_field = k; goto done; }
            continue;
        }
        const TypedField *of = &ots->fields[oi];
        if (of->removed) { p.cells[k] = (PkrCell){NULL, 0, 1}; continue; }
        TypedRowSpan sp;
        if (typed_row_span(&view, (size_t)oi, &sp) != 0) {
            snprintf(why, whysz, "malformed source field '%s'", of->name);
            rc = -1;
            goto done;
        }
        if (sp.is_null) { p.cells[k] = (PkrCell){NULL, 0, 1}; continue; }   /* NULL stays NULL */
        rc = packed_convert_cell(of, &ots->packed.fields[oi], nf, &nts->packed.fields[k],
                                 &sp, &p, k, why, whysz);
        if (rc) { *bad_field = k; goto done; }
    }
    uint8_t *buf = NULL;
    size_t len = 0;
    char err[160] = {0};
    errno = 0;   /* classify ENOMEM only if the callee set it */
    if (typed_prepared_alloc(&p, &buf, &len, err, sizeof(err)) != 0) {
        int en = errno;
        snprintf(why, whysz, "%s", err[0] ? err : "record composition failed");
        rc = en == ENOMEM ? -1 : 1;
        goto done;
    }
    size_t record_bytes = 0;
    if (pkr_record_fits(&nts->packed, len, klen, SLOTCASK_SEG_MAX_BYTES, &record_bytes) != DEC_OK) {
        free(buf);
        snprintf(why, whysz, "record exceeds the segment limit under the new layout");
        rc = 1;
        goto done;
    }
    *out = buf;
    *outlen = len;
    rc = 0;
done:
    typed_prepared_free(&p);
    return rc;
}

static void packed_fail_text(V2RebuildCtx *ctx, int bad_field, size_t klen,
                             const void *key, const char *why) {
    char k[128];
    layout_diag_key(k, sizeof(k), key, klen);
    snprintf(ctx->why, sizeof(ctx->why), "field '%s' key '%s': %s",
             bad_field >= 0 ? ctx->new_ts->fields[bad_field].name : "-", k, why);
    packed_json_safe(ctx->why);
}

/* R-2: the failing errno of a rebuild re-insert, as operator text. */
static void rebuild_insert_fail_text(V2RebuildCtx *ctx, int e) {
    if (e == KF_ECAP)
        snprintf(ctx->why, sizeof(ctx->why), "%s", SHARD_FULL_MSG);
    else
        snprintf(ctx->why, sizeof(ctx->why),
                 "insert into the rebuilt object failed: %s",
                 strerror(e ? e : EIO));
    packed_json_safe(ctx->why);
}

/* Bounded rebuild insert queue. A full rebuild used to call the single-record
   insert path once per live row: one durable KFM2 marker + segment/kf sync per
   record. The staged new tree is private to the rebuild transaction, but
   grouping records into per-kf-shard bulk windows cuts marker/sync calls by
   the batch size while keeping the existing bulk commit path unchanged. Keys
   and values are copied into per-shard arenas because the legacy walk's span
   lifetimes end when the callback returns. */
#define REBUILD_BATCH_TOTAL_RECORDS ((size_t)32768)
#define REBUILD_BATCH_TOTAL_BYTES   ((size_t)32 << 20)
#define REBUILD_BATCH_MAX_RECORDS   ((size_t)4096)
#define REBUILD_BATCH_MIN_RECORDS   ((size_t)32)
#define REBUILD_FLUSH_SHARD 1
#define REBUILD_FLUSH_ALL   2

typedef struct {
    size_t   key_off, val_off;
    uint16_t klen;
    uint32_t vlen;
    uint8_t  hdr2;
    uint8_t  hash[16];
} RebuildQueued;

typedef struct {
    RebuildQueued    *q;
    size_t            n, qcap;
    uint8_t          *data;
    size_t            dlen, dcap;
    SlotcaskBulkRec  *view;
    size_t            vcap;
} RebuildShardBatch;

struct RebuildBatch {
    SlotcaskDb       *db;
    RebuildShardBatch *shards;
    size_t            nshards;
    size_t            per_shard_cap;
    size_t            total_bytes;
    int               failed;
    uint64_t          inserted;
    int               pending;        /* REBUILD_FLUSH_*, set while walking */
    size_t            pending_shard;
};

static size_t rebuild_batch_cap_for(size_t nshards) {
    if (nshards == 0) return REBUILD_BATCH_MAX_RECORDS;
    size_t cap = REBUILD_BATCH_TOTAL_RECORDS / nshards;
    if (cap < REBUILD_BATCH_MIN_RECORDS) cap = REBUILD_BATCH_MIN_RECORDS;
    if (cap > REBUILD_BATCH_MAX_RECORDS) cap = REBUILD_BATCH_MAX_RECORDS;
    return cap;
}

static int rebuild_batch_init(RebuildBatch *b, SlotcaskDb *db) {
    memset(b, 0, sizeof(*b));
    b->db = db;
    b->nshards = (size_t)db->num_shards;
    b->per_shard_cap = rebuild_batch_cap_for(b->nshards);
    b->shards = calloc(b->nshards, sizeof(*b->shards));
    if (!b->shards) { b->nshards = 0; return -1; }
    return 0;
}

static void rebuild_batch_free(RebuildBatch *b) {
    if (!b) return;
    if (b->shards) {
        for (size_t s = 0; s < b->nshards; s++) {
            free(b->shards[s].q);
            free(b->shards[s].data);
            free(b->shards[s].view);
        }
        free(b->shards);
    }
    memset(b, 0, sizeof(*b));
}

static int rebuild_batch_flush_shard(V2RebuildCtx *ctx, size_t shard) {
    RebuildBatch *b = ctx->batch;
    if (!b || !b->shards || shard >= b->nshards) return -1;
    RebuildShardBatch *sb = &b->shards[shard];
    if (sb->n == 0) return 0;
    size_t n = sb->n;
    if (n > sb->vcap) {
        size_t ncap = sb->vcap ? sb->vcap * 2 : 16;
        while (ncap < n) ncap *= 2;
        SlotcaskBulkRec *nv = realloc(sb->view, ncap * sizeof(*nv));
        if (!nv) {
            rebuild_insert_fail_text(ctx, ENOMEM);
            ctx->error = 1;
            b->failed = 1;
            return -1;
        }
        sb->view = nv;
        sb->vcap = ncap;
    }
    for (size_t i = 0; i < n; i++) {
        RebuildQueued *q = &sb->q[i];
        SlotcaskBulkRec *r = &sb->view[i];
        memset(r, 0, sizeof(*r));
        r->key = sb->data + q->key_off;
        r->klen = q->klen;
        r->value = sb->data + q->val_off;
        r->vlen = q->vlen;
        r->hdr2 = q->hdr2;
        r->has_hash = 1;
        memcpy(r->hash, q->hash, sizeof(r->hash));
    }
    /* Pre-grow this shard for the whole batch; legacy bulk windows plan
       all inserts before committing, so an under-sized table (especially
       under the test tier seams or after a reshard) would otherwise fail
       mid-window even though growth is allowed. Best-effort: if growth
       is refused the planner below reports KF_ECAP per record. */
    (void)slotcask_pregrow_kf_shard(b->db, (int)shard, n);
    SlotcaskBulkOpts o;
    memset(&o, 0, sizeof(o));
    o.if_not_exists = 1;
    errno = 0;
    int rc = slotcask_bulk_upsert_in_kfshard(b->db, (int)shard,
                                             sb->view, n, &o);
    int err = (rc != 0) ? (errno ? errno : EIO) : 0;
    for (size_t i = 0; i < n && err == 0; i++) {
        SlotcaskBulkRec *r = &sb->view[i];
        if (r->status == 0) continue;
        if (r->cap_reached) err = KF_ECAP;
        else if (r->stage_errno) err = r->stage_errno;
        else if (r->status == -2) err = EEXIST;
        else err = EIO;
    }
    size_t used = sb->dlen;
    sb->n = 0;
    sb->dlen = 0;
    if (b->total_bytes >= used) b->total_bytes -= used;
    else b->total_bytes = 0;
    /* Keep a shard's arena only up to its share of the pending budget, so
       retained arenas stay within that budget across all shards. */
    if (sb->dcap > REBUILD_BATCH_TOTAL_BYTES / b->nshards) {
        free(sb->data);
        sb->data = NULL;
        sb->dcap = 0;
    }
    if (err != 0) {
        LOG_ERROR(LOG_SUB_CONFIG,
                  "rebuild: batch insert failed on kf shard %zu (%zu records, errno=%d)",
                  shard, n, err);
        rebuild_insert_fail_text(ctx, err);
        ctx->error = 1;
        b->failed = 1;
        return -1;
    }
    b->inserted += (uint64_t)n;
    return 0;
}

static int rebuild_batch_flush_all(V2RebuildCtx *ctx) {
    RebuildBatch *b = ctx->batch;
    if (!b || !b->shards) return 0;
    for (size_t s = 0; s < b->nshards; s++) {
        if (b->shards[s].n == 0) continue;
        if (rebuild_batch_flush_shard(ctx, s) != 0) return -1;
    }
    return 0;
}

static int rebuild_paced_flush(void *raw) {
    V2RebuildCtx *ctx = raw;
    RebuildBatch *b = ctx->batch;
    int what = b->pending;
    b->pending = 0;
    if (what == REBUILD_FLUSH_SHARD)
        return rebuild_batch_flush_shard(ctx, b->pending_shard);
    return rebuild_batch_flush_all(ctx);
}

static int rebuild_batch_add(V2RebuildCtx *ctx, const void *key, size_t klen,
                             const void *value, size_t vlen, uint8_t hdr2) {
    RebuildBatch *b = ctx->batch;
    if (!b || !b->db || !b->shards) {
        rebuild_insert_fail_text(ctx, ENOMEM);
        ctx->error = 1;
        return -1;
    }
    if ((klen != 0 && !key) || (vlen != 0 && !value) ||
        klen > UINT16_MAX || vlen > UINT32_MAX ||
        (size_t)24 + klen + (size_t)vlen > (size_t)b->db->slot_size) {
        rebuild_insert_fail_text(ctx, EINVAL);
        ctx->error = 1;
        b->failed = 1;
        return -1;
    }
    uint8_t hash[16];
    compute_hash_raw((const char *)key, klen, hash);
    int shard = compute_record_shard(hash, b->db->num_shards);
    size_t need = klen + (size_t)vlen;
    RebuildShardBatch *sb = &b->shards[shard];
    if (sb->n >= sb->qcap) {
        size_t ncap = sb->qcap ? sb->qcap * 2 : 16;
        if (ncap > b->per_shard_cap) ncap = b->per_shard_cap;
        if (ncap <= sb->qcap) ncap = sb->qcap + 1;
        RebuildQueued *nq = realloc(sb->q, ncap * sizeof(*nq));
        if (!nq) {
            rebuild_insert_fail_text(ctx, ENOMEM);
            ctx->error = 1;
            b->failed = 1;
            return -1;
        }
        sb->q = nq;
        sb->qcap = ncap;
    }
    if (need > SIZE_MAX - sb->dlen) {
        rebuild_insert_fail_text(ctx, EOVERFLOW);
        ctx->error = 1;
        b->failed = 1;
        return -1;
    }
    if (sb->dlen + need > sb->dcap) {
        size_t ncap = sb->dcap ? sb->dcap : 4096;
        while (ncap < sb->dlen + need) {
            if (ncap > SIZE_MAX / 2) { ncap = sb->dlen + need; break; }
            ncap *= 2;
        }
        uint8_t *nd = realloc(sb->data, ncap);
        if (!nd) {
            rebuild_insert_fail_text(ctx, ENOMEM);
            ctx->error = 1;
            b->failed = 1;
            return -1;
        }
        sb->data = nd;
        sb->dcap = ncap;
    }
    RebuildQueued *q = &sb->q[sb->n];
    q->key_off = sb->dlen;
    q->val_off = sb->dlen + klen;
    q->klen = (uint16_t)klen;
    q->vlen = (uint32_t)vlen;
    q->hdr2 = hdr2;
    memcpy(q->hash, hash, sizeof(q->hash));
    if (klen) memcpy(sb->data + q->key_off, key, klen);
    if (vlen) memcpy(sb->data + q->val_off, value, (size_t)vlen);
    sb->n++;
    sb->dlen += need;
    b->total_bytes += need;
    /* The write-out runs later, with no handle on the old files held. */
    if (b->total_bytes > REBUILD_BATCH_TOTAL_BYTES) {
        b->pending = REBUILD_FLUSH_ALL;
    } else if (sb->n >= b->per_shard_cap ||
               b->total_bytes >= REBUILD_BATCH_TOTAL_BYTES) {
        b->pending = REBUILD_FLUSH_SHARD;
        b->pending_shard = (size_t)shard;
    } else {
        return 0;
    }
    return 2;
}

/* v2_rebuild_walk_cb's slot_changed branch for packed objects. */
static int packed_rebuild_walk(V2RebuildCtx *ctx, const void *key, size_t klen,
                               const void *value, size_t vlen, uint8_t hdr2) {
    PackedRowCtx row = { ctx->old_ts, ctx->new_ts, ctx->new_to_old, ctx->backfill };
    uint8_t *out = NULL;
    size_t outlen = 0;
    int bad = -1;
    char why[160] = {0};
    int rc = packed_recompose_record(&row, klen, value, vlen, hdr2, &out, &outlen,
                                     &bad, why, sizeof(why));
    if (rc != 0) {
        packed_fail_text(ctx, bad, klen, key, why);
        ctx->error = 1;
        return 1;
    }
    uint8_t new_hdr2 = typed_schema_hdr2(ctx->new_ts);
    int qrc = rebuild_batch_add(ctx, key, klen, out, outlen, new_hdr2);
    free(out);
    if (qrc < 0) return 1;
    ctx->live_count++;
    return qrc;
}

/* Read-only walk used by edit-field's pre-flight and dry_run. */
typedef struct {
    PackedRowCtx row;
    int          failed;      /* 1 = a row does not fit, -1 = hard error */
    char         field[128];
    char         reason[192];
} PackedPreflightCtx;

static int packed_preflight_cb(const uint8_t hash16[16], const void *key, size_t klen,
                               const void *value, size_t vlen, uint8_t hdr2, void *ud) {
    (void)hash16;
    PackedPreflightCtx *c = (PackedPreflightCtx *)ud;
    if (c->failed) return 1;
    uint8_t *out = NULL;
    size_t outlen = 0;
    int bad = -1;
    char why[160] = {0};
    int rc = packed_recompose_record(&c->row, klen, value, vlen, hdr2, &out, &outlen,
                                     &bad, why, sizeof(why));
    free(out);
    if (rc == 0) return 0;
    char k[128];
    layout_diag_key(k, sizeof(k), key, klen);
    snprintf(c->field, sizeof(c->field), "%s",
             bad >= 0 ? c->row.new_ts->fields[bad].name : "-");
    snprintf(c->reason, sizeof(c->reason), "key '%s': %s", k, why);
    packed_json_safe(c->field);
    packed_json_safe(c->reason);
    c->failed = rc;
    return 1;
}

/* 0 every row converts, 1 a row does not fit (field/reason filled), -1 hard error. */
int packed_preflight_walk(SlotcaskDb *sdb, const TypedSchema *old_ts,
                          const TypedSchema *new_ts, const int *new_to_old,
                          char *field, size_t fsz, char *reason, size_t rsz) {
    PackedPreflightCtx c;
    memset(&c, 0, sizeof(c));
    c.row = (PackedRowCtx){ old_ts, new_ts, new_to_old, NULL };
    /* Strict (caller holds the object write lock): an unreadable live entry
       must not be skipped, or dry_run could promise a rebuild that then fails
       on its live-count check. */
    int wrc = slotcask_walk_live_strict(sdb, packed_preflight_cb, &c);
    if (wrc < 0 && !c.failed) {
        snprintf(field, fsz, "-");
        snprintf(reason, rsz, "unreadable live record; run vacuum-check/reindex first");
        return -1;
    }
    if (c.failed) {
        snprintf(field, fsz, "%s", c.field);
        snprintf(reason, rsz, "%s", c.reason);
    }
    return c.failed;
}

/* Encode `text` as field k of `nts` to prove it is storable. 0 ok, -1 + err.
   Shared by add-field's probe (below), rebuild_object_v2's seq-range probe,
   and cmd_edit_fields' packed default probe (review fix: an edit that swaps
   in an unstorable computed default must refuse, like add-field does). */
int packed_probe_text(const TypedSchema *nts, int k, const char *text,
                      char *err, size_t errsz) {
    TypedPrepared p;
    typed_prepared_init(&p);
    typed_prepared_bind(&p, nts);
    char e[128] = {0};
    int rc = packed_set_text(&p, k, text, e, sizeof(e));
    typed_prepared_free(&p);
    if (rc) snprintf(err, errsz, "default for field '%s' cannot be stored: %s",
                     nts->fields[k].name, e[0] ? e : "invalid value");
    return rc;
}

/* Pre-transaction proof that every added field's default is storable (A-3).
   Literal: the literal itself. seq: "1" (type compatibility; the last value of
   the reserved range is probed again after reservation). uuid(): a sample
   UUID. random(N): 2N hex characters. */
int packed_probe_added(const TypedSchema *nts, const int *new_to_old,
                       char *err, size_t errsz) {
    for (int k = 0; k < nts->nfields; k++) {
        if (new_to_old[k] >= 0 || nts->fields[k].removed) continue;
        const TypedField *nf = &nts->fields[k];
        char buf[600];
        const char *sample = NULL;
        switch (nf->default_kind) {
        case DK_LITERAL: sample = nf->default_val; break;
        case DK_SEQ:     sample = "1"; break;
        case DK_UUID:    sample = "00000000-0000-4000-8000-000000000000"; break;
        case DK_RANDOM: {
            int n = atoi(nf->default_val);
            if (n < 1 || n > 256) {
                snprintf(err, errsz, "random(N) requires 1 <= N <= 256 in field '%s'", nf->name);
                return -1;
            }
            memset(buf, 'a', (size_t)n * 2);
            buf[n * 2] = '\0';
            sample = buf;
            break;
        }
        default: continue;   /* none / auto_*: NULL (or a NOT NULL refusal in the walk) */
        }
        if (packed_probe_text(nts, k, sample, err, errsz) != 0) return -1;
    }
    return 0;
}

/* ================================================================== */


int v2_rebuild_walk_cb(const uint8_t hash16[16],
                                const void *key, size_t klen,
                                const void *value, size_t vlen,
                                uint8_t hdr2, void *ctxp) {
    (void)hash16;
    V2RebuildCtx *ctx = (V2RebuildCtx *)ctxp;
    if (ctx->error) return 1;

    if (!ctx->slot_changed) {
        /* Layout unchanged (e.g., splits-only resplit/compact with no
           tombstoned fields). Re-insert the record bytes verbatim — the
           generation flag travels with the record in byte 19. */
        int qrc = rebuild_batch_add(ctx, key, klen, value, vlen, hdr2);
        if (qrc < 0) return 1;
        ctx->live_count++;
        return qrc;
    }

    return packed_rebuild_walk(ctx, key, klen, value, vlen, hdr2);
}

void rebuild_test_pause(const char *obj_dir, const char *phase) {
    if (!g_db || g_rebuild_test_pause_ms <= 0 ||
        strcmp(g_rebuild_test_pause_phase, phase) != 0) return;
    char marker[PATH_MAX];
    int n = snprintf(marker, sizeof(marker), "%s/.rebuild-test-%s.active",
                     obj_dir, phase);
    if (n < 0 || n >= (int)sizeof(marker)) return;
    int fd = open_shed(marker, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd >= 0) close(fd);
    int remaining = g_rebuild_test_pause_ms;
    while (remaining > 0) {
        int slice = remaining > 100 ? 100 : remaining;
        struct timespec ts = { slice / 1000, (long)(slice % 1000) * 1000000L };
        while (nanosleep(&ts, &ts) != 0 && errno == EINTR) {}
        remaining -= slice;
    }
    unlink(marker);
}

int packed_schema_same(const PkrSchema *a, const PkrSchema *b) {
    if (a->nfields != b->nfields || a->prefix != b->prefix ||
        a->directory != b->directory || a->maximum != b->maximum) return 0;
    for (uint32_t i = 0; i < a->nfields; i++) {
        const PkrField *x = &a->fields[i], *y = &b->fields[i];
        if (x->kind != y->kind || x->width != y->width || x->payload_max != y->payload_max ||
            x->offset != y->offset || x->precision != y->precision || x->scale != y->scale ||
            x->bare != y->bare || x->currency != y->currency) return 0;
    }
    return 1;
}

/* Bitmap bits are keyfile slot numbers. A recompose re-inserts every record
   into a fresh keyfile, so probe order and shard capacity — and therefore slot
   numbers — can differ from the old files; every bitmap must be rebuilt
   afterwards (btree/trigram entries key on (value, hash), not slots, and are
   untouched). Rebuilds exactly the bitmap specs of index.conf (explicit
   `:bitmap`, or a bare bool/enum auto-promoted to bitmap) through the forced
   index builder. *out_rebuilt = number of bitmap specs rebuilt.
   0 ok (also when there is none), -1 failure. */
static int rebuild_bitmap_indexes(const char *db_root, const char *object,
                                  const TypedSchema *ts, RebuildTxn *txn,
                                  int *out_rebuilt) {
    *out_rebuilt = 0;
    char ic_path[PATH_MAX];
    if (snprintf(ic_path, sizeof(ic_path), "%s/%s/indexes/index.conf",
                 db_root, object) >= (int)sizeof(ic_path)) return -1;
    FILE *ic = fopen_shed(ic_path, "r");
    if (!ic) return errno == ENOENT ? 0 : -1;
    size_t cap = (size_t)MAX_FIELDS * 520 + 8;
    char *json = malloc(cap);
    if (!json) { fclose(ic); return -1; }
    size_t pos = 0;
    int n = 0, rc = 0;
    SB_APPEND(json, pos, cap, "[");
    char line[INDEX_CONF_LINE_MAX + 1];
    int lineno = 0;
    for (;;) {
        int overlong = 0;
        int rrc = index_conf_read_line(ic, line, sizeof(line), &overlong);
        if (rrc == 0) break;
        if (rrc < 0) {
            LOG_ERROR(LOG_SUB_CONFIG, "rebuild bitmaps: cannot read %s: %s",
                      ic_path, strerror(errno ? errno : EIO));
            rc = -1;
            break;
        }
        lineno++;
        if (overlong) {
            /* D15: skipped, never split into garbage specs. */
            LOG_ERROR(LOG_SUB_CONFIG,
                      "rebuild bitmaps: %s line %d: index spec %s skipped",
                      ic_path, lineno, index_conf_invalid_reason(overlong));
            continue;
        }
        if (!line[0]) continue;
        ParsedIndexSpec ps;
        if (parse_index_spec(line, &ps) != 0) continue;
        int is_bm = ps.type == IT_BITMAP;
        if (!is_bm && !ps.is_composite) {
            int fi = typed_field_index(ts, ps.name);
            is_bm = fi >= 0 &&
                    idx_should_auto_bitmap(ps.had_explicit_type, ts->fields[fi].type);
        }
        if (!is_bm) continue;
        /* A stale spec for a field that no longer exists is not ours to
           rebuild (cmd_add_indexes would refuse the whole request). */
        if (!ps.is_composite && typed_field_index(ts, ps.name) < 0) continue;
        /* pos is bounded by construction (MAX_FIELDS appends of at most
           sizeof(line) bytes each never reach cap), but re-check it here so
           `cap - pos` cannot underflow if a size above ever changes — and so
           the size argument is not seen as derived-from-return-value. */
        if (n >= MAX_FIELDS || pos + sizeof(line) + 4 > cap ||
            strchr(line, '"') || strchr(line, '\\')) { rc = -1; break; }
        SB_APPEND(json, pos, cap, "%s\"%s\"", n ? "," : "", line);
        n++;
    }
    fclose(ic);
    if (rc == 0 && n > 0) {
        /* Durable BEFORE the first bitmap file is touched: a crash or failure
           from here on makes abort/recovery rebuild the bitmaps again against
           the restored keyfile. No bitmap => nothing is marked. */
        if (rebuild_txn_set_indexes_may_change(txn) != 0) {
            free(json);
            return -1;
        }
        snprintf(json + pos, cap - pos, "]");
        FILE *saved_out = g_out;
        FILE *devnull = fopen_shed("/dev/null", "w");
        if (!devnull) {   /* never let the helper's own reply reach the client */
            free(json);
            return -1;
        }
        g_out = devnull;
        rc = cmd_add_indexes(db_root, object, json, 1) == 0 ? 0 : -1;
        g_out = saved_out;
        fclose(devnull);
        if (rc == 0) *out_rebuilt = n;
    }
    free(json);
    return rc;
}

int rebuild_object_v2(const char *db_root, const char *object,
                      const Schema *old_sch, const TypedSchema *old_ts,
                      const Schema *new_sch, TypedSchema *new_ts,
                      int *new_to_old, int slot_changed,
                      int splits_changed, int drop_tombstoned,
                      char (*added_lines)[MAX_FIELD_DEF], int n_added,
                      const RebuildFinalizeOps *finalize) {
    char obj_dir[PATH_MAX];
    if (snprintf(obj_dir, sizeof(obj_dir), "%s/%s", db_root, object) >=
        (int)sizeof(obj_dir)) {
        OUT("{\"error\":\"Object path too long\"}\n");
        return 1;
    }

    /* Every object is packed: the slot bound must be the one the loader will
       derive (load_schema: 24 + max_key + maximum, aligned). */
    {
        size_t bound = 0;
        if (pkr_slot_bound(&new_ts->packed, (size_t)old_sch->max_key, &bound) != DEC_OK ||
            bound > INT_MAX || (int)bound != new_sch->slot_size) {
            OUT("{\"error\":\"packed schema exceeds the maximum slot size\"}\n");
            return 1;
        }
    }
    /* A-1: a :not_null field with no usable default cannot be backfilled into
       existing rows. Refuse before the transaction stages anything (the
       per-row refusal in packed_fill_added stays as defence in depth). */
    if (n_added > 0 && get_live_count_ll(db_root, object) > 0) {
        for (int k = 0; k < new_ts->nfields; k++) {
            if (new_to_old[k] != -1) continue;
            const TypedField *nf = &new_ts->fields[k];
            if (nf->removed || !nf->not_null) continue;
            if (nf->default_kind == DK_NONE || nf->default_kind == DK_AUTO_CREATE ||
                nf->default_kind == DK_AUTO_UPDATE) {
                char fname[128];
                snprintf(fname, sizeof(fname), "%s", nf->name);
                packed_json_safe(fname);
                OUT("{\"error\":\"Field '%s' is NOT NULL and has no default; existing rows cannot be backfilled\"}\n", fname);
                return 1;
            }
        }
    }
    /* indexes_may_change must be durable from BEGIN, not from the first
       explicit index write: the walk re-inserts every record into a fresh
       keyfile whose shards grow in place (small initial tier), and every
       kf growth runs kfcache_resplit_locked, which remaps the object's
       live .bm files to the new slot numbering. A crash (or txn_fail)
       before rebuild_bitmap_indexes runs would otherwise roll the kf back
       while leaving those remapped bitmaps in place — recovery skipped
       the rebuild against the restored keyfile and finds via bitmap
       returned wrong rows (found via SIGKILL-during-walk repro: meta
       showed indexes_may_change=0, .bm 000/001 already remapped, kf
       restored byte-identical, post-recovery bitmap finds short).
       Recovery cost is paid only on the abort path, where a full reindex
       of the restored object is cheap relative to the rebuild itself. */
    /* A stale index.conf spec (a field fields.conf does not declare) fails
       every index build — including the rollback reindex of an aborted
       rebuild. Refuse before the transaction begins. */
    if (index_conf_preflight_reply(db_root, object, old_ts) != 0)
        return 1;
    {
        /* T9 R-1: refuse a rebuild that would likely run out of space hours
           in, before anything is staged (the noop early-return in
           rebuild_object_packed runs first). */
        long long need = 0, avail = 0;
        if (!rebuild_space_check(db_root, object, &need, &avail)) {
            OUT("{\"error\":\"insufficient free space for rebuild: need about %lld bytes, %lld available\"}\n",
                need, avail);
            return 1;
        }
    }
    RebuildTxn *txn = rebuild_txn_begin(db_root, object,
                                        old_sch->splits, old_sch->streams, 1);
    if (!txn) {
        OUT("{\"error\":\"Failed to begin rebuild transaction\"}\n");
        return 1;
    }
    rebuild_test_pause(obj_dir, "after-stage");

    SlotcaskDb legacy_db, new_db;
    V2RebuildCtx walk_ctx = {0};
    RebuildBatch rebuild_batch = {0};
    walk_ctx.batch = &rebuild_batch;
    int legacy_open = 0, new_open = 0;
    char *failure = "Rebuild transaction failed";
    char failure_buf[320];
    legacy_open = slotcask_open(&legacy_db, rebuild_txn_legacy_root(txn),
                                old_sch->splits, old_sch->streams,
                                old_sch->slot_size) == 0;
    new_open = slotcask_open(&new_db, obj_dir, new_sch->splits,
                             new_sch->streams, new_sch->slot_size) == 0;
    if (!legacy_open || !new_open) {
        failure = "Failed to open slotcask handles for rebuild";
        goto txn_fail;
    }

    uint64_t invalid_refs = 0;
    int validate_rc = slotcask_validate_live_refs(&legacy_db, &invalid_refs);
    if (validate_rc != 0) {
        if (validate_rc < 0) {
            failure = "Failed to validate live kf references";
        } else {
            snprintf(failure_buf, sizeof(failure_buf),
                     "Rebuild aborted: %llu invalid live kf reference%s",
                     (unsigned long long)invalid_refs,
                     invalid_refs == 1 ? "" : "s");
            failure = failure_buf;
        }
        goto txn_fail;
    }

    walk_ctx.new_db        = &new_db;
    walk_ctx.old_ts        = old_ts;
    walk_ctx.new_ts        = new_ts;
    walk_ctx.new_to_old    = new_to_old;
    walk_ctx.slot_changed  = slot_changed;
    walk_ctx.db_root       = db_root;
    walk_ctx.object        = object;

    /* Read the authoritative source count for every rebuild. */
    uint64_t source_total = 0, source_deleted = 0;
    if (slotcask_sum_kf_totals(&legacy_db, &source_total, &source_deleted) != 0 ||
        source_deleted > source_total || source_total - source_deleted > INT64_MAX) {
        failure = "Failed to read a valid source live count";
        goto txn_fail;
    }
    uint64_t expected_live = source_total - source_deleted;
    long long pf_live = (long long)expected_live;

    /* Allocate per-new-field backfill specs. Only fields with new_to_old==-1
       AND a computed default kind need anything; the rest stay DK_NONE. */
    walk_ctx.backfill = NULL;
    if (slot_changed && new_ts->nfields > 0) {
        walk_ctx.backfill = (BackfillSpec *)calloc((size_t)new_ts->nfields,
                                                    sizeof(BackfillSpec));
        if (!walk_ctx.backfill) {
            failure = "Failed to allocate backfill state";
            goto txn_fail;
        }
        for (int k = 0; k < new_ts->nfields; k++) {
            if (new_to_old[k] != -1) continue;  /* not a new field */
            const TypedField *nf = &new_ts->fields[k];
            walk_ctx.backfill[k].kind = nf->default_kind;
            if (nf->default_kind == DK_SEQ && pf_live > 0) {
                if (pf_live > INT_MAX) {
                    failure = "Sequence backfill exceeds batch API limit";
                    goto txn_fail;
                }
                long long start = seq_next_val_batch(db_root, object,
                                                      nf->default_val,
                                                      (int)pf_live);
                if (start < 0) {
                    failure = "Sequence unavailable for field backfill";
                    goto txn_fail;
                }
                walk_ctx.backfill[k].seq_start = start;
                walk_ctx.backfill[k].seq_count = pf_live;
                atomic_store_explicit(&walk_ctx.backfill[k].seq_next,
                                       start, memory_order_relaxed);
                {
                    /* A-3: the reserved range is already consumed (documented);
                       prove its LAST value is storable before any row is written. */
                    char last[32], perr[160] = {0};
                    snprintf(last, sizeof(last), "%lld", (long long)(start + pf_live - 1));
                    if (packed_probe_text(new_ts, k, last, perr, sizeof(perr)) != 0) {
                        snprintf(failure_buf, sizeof(failure_buf), "Sequence values do not fit field: %s", perr);
                        packed_json_safe(failure_buf);
                        failure = failure_buf;
                        goto txn_fail;
                    }
                }
            } else if (nf->default_kind == DK_RANDOM) {
                walk_ctx.backfill[k].random_bytes = atoi(nf->default_val);
            }
        }
    }

    if (rebuild_batch_init(&rebuild_batch, &new_db) != 0) {
        failure = "Failed to allocate rebuild batch state";
        goto txn_fail;
    }
    if (slotcask_walk_live_paced(&legacy_db, v2_rebuild_walk_cb,
                                 rebuild_paced_flush, &walk_ctx) != 0 &&
        !walk_ctx.error) {
        rebuild_insert_fail_text(&walk_ctx, errno);
        walk_ctx.error = 1;
    }
    if (!walk_ctx.error && rebuild_batch_flush_all(&walk_ctx) != 0)
        walk_ctx.error = 1;
    if (!walk_ctx.error && rebuild_batch.inserted != walk_ctx.live_count) {
        LOG_ERROR(LOG_SUB_CONFIG, "rebuild: %llu records queued, %llu committed",
                  (unsigned long long)walk_ctx.live_count,
                  (unsigned long long)rebuild_batch.inserted);
        rebuild_insert_fail_text(&walk_ctx, EIO);
        walk_ctx.error = 1;
    }
    uint64_t live_count = walk_ctx.live_count;
    int walk_err   = walk_ctx.error;
    free(walk_ctx.backfill);
    walk_ctx.backfill = NULL;
    rebuild_batch_free(&rebuild_batch);

    slotcask_close(&legacy_db);
    legacy_open = 0;
    slotcask_close(&new_db);
    new_open = 0;
    rebuild_test_pause(obj_dir, "after-walk");

    if (walk_err) {
        if (walk_ctx.why[0]) {
            snprintf(failure_buf, sizeof(failure_buf), "Rebuild walk failed: %s", walk_ctx.why);
            failure = failure_buf;
        } else {
            failure = "Rebuild walk failed";
        }
        goto txn_fail;
    }
    if (live_count != expected_live) {
        failure = "Rebuild copied record count does not match source";
        goto txn_fail;
    }

    /* Stage fields.conf rewrite (drop :removed lines if compact, append
       n_added at the end) — mirrors the v1 fields_changed branch. */
    int fields_changed = drop_tombstoned || n_added > 0;
    if (fields_changed) {
        char fpath[PATH_MAX], fpath_new[PATH_MAX];
        snprintf(fpath,     sizeof(fpath),     "%s/fields.conf", obj_dir);
        snprintf(fpath_new, sizeof(fpath_new), "%s/fields.conf.new", obj_dir);

        FILE *fin = fopen_shed(fpath, "r");
        FILE *fout = fopen_shed(fpath_new, "w");
        if (!fin || !fout) {
            if (fin) fclose(fin);
            if (fout) fclose(fout);
            failure = "Failed to stage fields.conf.new";
            goto txn_fail;
        }
        for (;;) {
            int rderr = 0;
            char *line = conf_read_line(fin, MAX_FIELD_DEF, &rderr);
            if (!line) {
                if (rderr) {
                    /* Fail closed: an existing field definition we cannot
                       read whole would be written back as fragments. */
                    fclose(fin);
                    fclose(fout);
                    unlink(fpath_new);
                    failure = rderr == EBADMSG
                        ? "fields.conf contains a NUL byte; refusing to rewrite"
                        : "fields.conf line exceeds limit; refusing to rewrite";
                    goto txn_fail;
                }
                break;   /* EOF */
            }
            if (line[0] == '\0' || line[0] == '#') {
                fputs(line, fout);
                fputc('\n', fout);   /* conf_read_line strips the newline */
                free(line);
                continue;
            }
            if (drop_tombstoned && fields_line_is_removed(line)) {
                free(line);
                continue;
            }
            fputs(line, fout);
            fputc('\n', fout);   /* conf_read_line strips the newline */
            free(line);
        }
        for (int a = 0; a < n_added; a++) fprintf(fout, "%s\n", added_lines[a]);
        fclose(fin);
        if (fflush(fout) != 0 || ferror(fout)) {
            fclose(fout);
            unlink(fpath_new);
            failure = "Failed to write fields.conf";
            goto txn_fail;
        }
        if (fclose(fout) != 0) {
            unlink(fpath_new);
            failure = "Failed to write fields.conf";
            goto txn_fail;
        }
        /* shard_fsync(tmp) -> rename -> shard_fsync(parent). prc==1 (renamed, parent sync
           failed) is a failure too: txn_fail restores fields.conf from the
           rollback copy while the transaction is still active. */
        int fprc = durability_publish_replace(fpath, fpath_new, NULL, NULL);
        if (fprc != 0) {
            if (fprc < 0) unlink(fpath_new);
            failure = "Failed to swap fields.conf";
            goto txn_fail;
        }
    }

    int streams_changed = (new_sch->streams != old_sch->streams);
    if ((splits_changed || streams_changed) &&
        update_schema_conf_splits_streams(
            db_root, object, splits_changed ? new_sch->splits : 0,
            streams_changed ? new_sch->streams : 0) != 0) {
        failure = "Failed to update schema.conf";
        goto txn_fail;
    }
    if (finalize && finalize->apply_metadata &&
        finalize->apply_metadata(finalize->ctx) != 0) {
        failure = "Failed to apply rebuild metadata";
        goto txn_fail;
    }
    rebuild_test_pause(obj_dir, "after-metadata");

    invalidate_schema_caches(db_root, object);
    invalidate_idx_cache(db_root, object);
    slotcask_registry_invalidate(db_root, object);

    {
        /* F5: the schema the walk composed against must be exactly what the
           loader now reads from the swapped fields.conf. old_ts may alias a
           cache slot that this load can reuse — it is not touched below. */
        Schema chk_sch = load_schema(db_root, object);
        TypedSchema *chk = load_typed_schema(db_root, object);
        int same = chk && chk->nfields == new_ts->nfields &&
                   chk->packed.nfields == new_ts->packed.nfields &&
                   chk_sch.slot_size == new_sch->slot_size &&
                   packed_schema_same(&chk->packed, &new_ts->packed);
        for (int i = 0; same && i < new_ts->nfields; i++)
            same = strcmp(chk->fields[i].name, new_ts->fields[i].name) == 0 &&
                   chk->fields[i].removed == new_ts->fields[i].removed;
        if (!same) {
            failure = "Rebuilt fields.conf does not match the in-memory packed schema";
            goto txn_fail;
        }
        invalidate_schema_caches(db_root, object);
        invalidate_idx_cache(db_root, object);
        slotcask_registry_invalidate(db_root, object);
    }

    int idx_rebuilt = 0;
    /* Strict (I-2): a reshard whose new index set is not durably published
       rolls back instead of committing over unconfirmed index files. */
    if (splits_changed &&
        reindex_object_durable_checked_ex(db_root, object, 0, &idx_rebuilt,
                                          NULL, NULL) != 0) {
        failure = "Failed to rebuild indexes";
        goto txn_fail;
    }
    if (!splits_changed) {
        /* Slot numbers changed: rebuild every bitmap against the new keyfile
           (names resolve against the post-metadata schema). */
        int bm_rebuilt = 0;
        if (rebuild_bitmap_indexes(db_root, object, new_ts, txn, &bm_rebuilt) != 0) {
            failure = "Failed to rebuild bitmap indexes";
            goto txn_fail;
        }
        if (!(finalize && finalize->rebuild_indexes)) idx_rebuilt += bm_rebuilt;
    }
    if (finalize && finalize->rebuild_indexes) {
        int finalized_count = 0;
        if (finalize->rebuild_indexes(finalize->ctx, &finalized_count) != 0) {
            failure = "Failed to rebuild affected indexes";
            goto txn_fail;
        }
        idx_rebuilt += finalized_count;
    }
    rebuild_test_pause(obj_dir, "after-indexes");
    invalidate_schema_caches(db_root, object);
    invalidate_idx_cache(db_root, object);
    slotcask_registry_invalidate(db_root, object);
    if (rebuild_txn_commit(txn) != 0) {
        failure = "Failed to commit rebuild transaction";
        goto txn_fail;
    }
    rebuild_test_pause(obj_dir, "after-commit");
    rebuild_txn_cleanup_committed(txn);
    rebuild_txn_free(txn);
    txn = NULL;

    LOG_AUDIT(LOG_SUB_CONFIG, "REBUILD-V2 %s/%s: live=%llu, splits=%d→%d, streams=%d→%d, slot_size=%d→%d, compact=%d, idx_rebuilt=%d",
            db_root, object, (unsigned long long)live_count, old_sch->splits, new_sch->splits,
            old_sch->streams, new_sch->streams,
            old_sch->slot_size, new_sch->slot_size, drop_tombstoned, idx_rebuilt);
    if (!(finalize && finalize->quiet_status))
        OUT("{\"status\":\"rebuilt\",\"live\":%llu,\"splits\":%d,\"streams\":%d,\"slot_size\":%d,\"compact\":%s,\"indexes_rebuilt\":%d}\n",
            (unsigned long long)live_count, new_sch->splits, new_sch->streams, new_sch->slot_size,
            drop_tombstoned ? "true" : "false", idx_rebuilt);
    return 0;

txn_fail:
    if (legacy_open) slotcask_close(&legacy_db);
    if (new_open) slotcask_close(&new_db);
    rebuild_batch_free(&rebuild_batch);
    free(walk_ctx.backfill);
    slotcask_registry_invalidate(db_root, object);
    /* D18: returns only when the rollback completed; otherwise the process
       fail-stops and startup recovery finishes the rollback. */
    (void)rebuild_txn_abort_or_fail_stop(txn, "rebuild", failure);
    rebuild_txn_free(txn);
    OUT("{\"error\":\"%s; original data restored\"}\n", failure);
    return 1;
}

/* Packed-layout rebuild. Verbatim copy (splits/streams only) is unchanged from
   R5; add-field / vacuum compact recompose every record (R5b). */
static int rebuild_object_packed(const char *db_root, const char *object,
                                 const Schema *old_sch, const TypedSchema *old_ts,
                                 int new_splits, int splits_changed, int new_streams,
                                 int drop_tombstoned,
                                 char (*added_lines)[MAX_FIELD_DEF], int n_added) {
    int streams_changed = (new_streams != old_sch->streams);
    if (!drop_tombstoned && n_added == 0) {
        if (!splits_changed && !streams_changed) {
            OUT("{\"status\":\"noop\",\"reason\":\"no change requested\"}\n");
            return 0;
        }
        TypedSchema same = *old_ts;
        int identity[MAX_FIELDS];
        for (int i = 0; i < old_ts->nfields; i++) identity[i] = i;
        Schema same_sch = *old_sch;
        same_sch.splits = new_splits;
        same_sch.streams = new_streams;
        return rebuild_object_v2(db_root, object, old_sch, old_ts,
                                 &same_sch, &same, identity,
                                 0, splits_changed, 0, added_lines, 0, NULL);
    }

    /* Recompose: the new declaration list is the old fields.conf lines
       (compact drops tombstones) followed by the added lines — the exact list
       rebuild_object_v2 writes back to fields.conf. */
    char obj_dir[PATH_MAX];
    if (snprintf(obj_dir, sizeof(obj_dir), "%s/%s", db_root, object) >= (int)sizeof(obj_dir)) {
        OUT("{\"error\":\"Object path too long\"}\n");
        return 1;
    }
    char **decl = NULL;
    size_t ndecl = 0;
    if (packed_read_decl_lines(obj_dir, &decl, &ndecl) != 0 || ndecl != (size_t)old_ts->nfields) {
        packed_free_decl_lines(decl, ndecl);
        OUT("{\"error\":\"fields.conf does not match the loaded schema; refusing to rebuild\"}\n");
        return 1;
    }
    const char *kept[MAX_FIELDS];
    int new_to_old[MAX_FIELDS];
    size_t nk = 0;
    int rc = 1;
    TypedSchema new_ts;
    memset(&new_ts, 0, sizeof(new_ts));
    int built = 0;
    for (size_t i = 0; i < ndecl; i++) {
        if (drop_tombstoned && fields_line_is_removed(decl[i])) continue;
        kept[nk] = decl[i];
        new_to_old[nk++] = (int)i;
    }
    for (int a = 0; a < n_added; a++) {
        if (nk >= MAX_FIELDS) {
            OUT("{\"error\":\"Too many fields (max %d)\"}\n", MAX_FIELDS);
            goto out;
        }
        kept[nk] = added_lines[a];
        new_to_old[nk++] = -1;
    }
    if (nk == 0) {
        OUT("{\"error\":\"compact refused: every field is tombstoned; an object needs at least one field\"}\n");
        goto out;
    }
    for (size_t i = 0; i < nk; i++) {          /* duplicate names (tombstoned included) */
        const char *ci = strchr(kept[i], ':');
        size_t li = ci ? (size_t)(ci - kept[i]) : strlen(kept[i]);
        for (size_t j = i + 1; j < nk; j++) {
            const char *cj = strchr(kept[j], ':');
            size_t lj = cj ? (size_t)(cj - kept[j]) : strlen(kept[j]);
            if (li == lj && memcmp(kept[i], kept[j], li) == 0) {
                char dup[256];                 /* JSON-safe echo of a raw conf name */
                snprintf(dup, sizeof(dup), "%.*s", (int)li, kept[i]);
                packed_json_safe(dup);
                OUT("{\"error\":\"Field [%s] already exists\"}\n", dup);
                goto out;
            }
        }
    }
    char berr[192] = {0};
    if (typed_schema_build_packed(kept, nk, &new_ts, berr, sizeof(berr)) != 0) {
        packed_json_safe(berr);
        OUT("{\"error\":\"Invalid packed field declarations: %s\"}\n", berr);
        goto out;
    }
    built = 1;
    if (packed_probe_added(&new_ts, new_to_old, berr, sizeof(berr)) != 0) {
        packed_json_safe(berr);
        OUT("{\"error\":\"%s\"}\n", berr);
        goto out;
    }
    size_t bound = 0;
    if (pkr_slot_bound(&new_ts.packed, (size_t)old_sch->max_key, &bound) != DEC_OK || bound > INT_MAX) {
        OUT("{\"error\":\"packed schema exceeds the maximum slot size\"}\n");
        goto out;
    }
    Schema new_sch = *old_sch;
    new_sch.splits = new_splits;
    new_sch.streams = new_streams;
    new_sch.max_value = new_ts.total_size;
    new_sch.slot_size = (int)bound;
    int recompose = 1;
    if (n_added == 0 && new_ts.nfields == old_ts->nfields &&
        packed_schema_same(&new_ts.packed, &old_ts->packed)) {
        recompose = 0;
        for (int i = 0; i < new_ts.nfields; i++) {
            if (old_ts->fields[i].removed || new_to_old[i] != i ||
                strcmp(new_ts.fields[i].name, old_ts->fields[i].name) != 0) {
                recompose = 1;
                break;
            }
        }
    }
    rc = rebuild_object_v2(db_root, object, old_sch, old_ts, &new_sch, &new_ts,
                           new_to_old, recompose, splits_changed,
                           drop_tombstoned, added_lines, n_added, NULL);
out:
    if (built) typed_schema_release(&new_ts);
    packed_free_decl_lines(decl, ndecl);
    return rc;
}


int rebuild_object(const char *db_root, const char *object,
                   int new_splits_arg, int drop_tombstoned,
                   char (*added_lines)[MAX_FIELD_DEF], int n_added,
                   int new_streams_arg) {
    Schema old_sch = load_schema(db_root, object);
    if (old_sch.splits <= 0) {
        OUT("{\"error\":\"Object [%s] not found\"}\n", object);
        return 1;
    }
    errno = 0;
    TypedSchema *old_ts = load_typed_schema(db_root, object);
    if (!old_ts) {
        /* Refuse before any rebuild transaction: an unloadable fields.conf
           would also fail the rollback's reindex (fail-stop) and recovery
           would restore the same unloadable file. */
        typed_schema_load_failed_reply(object, errno);
        return 1;
    }
    /* The cached schema can predate an on-disk corruption: check the live
       file too (rebuild_txn_begin repeats it as a backstop). */
    if (fields_conf_preflight_reply(db_root, object) != 0)
        return 1;

    int old_splits = old_sch.splits;
    int new_splits = new_splits_arg > 0 ? new_splits_arg : old_splits;
    if (!is_valid_splits(new_splits)) {
        OUT("{\"error\":\"splits=%d invalid; " SPLITS_RANGE_MSG "\"}\n",
            new_splits);
        return 1;
    }
    int splits_changed = (new_splits != old_splits);

    /* streams change is a no-op for v1 (no streams concept). For v2, the
       caller (typically vacuum) passes the desired stream count. 0 = keep. */
    int old_streams = old_sch.streams;
    int new_streams = (new_streams_arg > 0 )
                      ? new_streams_arg : old_streams;

    return rebuild_object_packed(db_root, object, &old_sch, old_ts,
                                 new_splits, splits_changed, new_streams,
                                 drop_tombstoned, added_lines, n_added);
}

int is_number(const char *s) {
    if (*s == '-') s++;
    if (*s == '\0') return 0;
    int has_dot = 0;
    while (*s) {
        if (*s == '.' && !has_dot) { has_dot = 1; s++; continue; }
        if (*s < '0' || *s > '9') return 0;
        s++;
    }
    return 1;
}

/* ========== EXISTS ========== */

int cmd_exists(const char *db_root, const char *object,
               const char *key, size_t klen) {
    return typed_read_exists(db_root,object,key,klen);
}



/* ========== KEYS ========== */




int cmd_keys(const char *db_root, const char *object, int offset, int limit,
             const char *format, const char *delimiter) {
    TypedReadOptions options={.kind=TYPED_READ_KEYS,.format=format,
        .delimiter=(format&&!strcmp(format,"csv"))?parse_csv_delim(delimiter):0,
        .offset=offset,.limit=limit>0?limit:g_global_limit,.budget=g_query_buffer_max_bytes,
        .timeout_ms=resolve_timeout_ms()};
    return typed_read_route(db_root,object,&options);
}

/* ========== FETCH (paginated scan with optional field projection) ========== */

/* Emit the "columns" header for rows format */
void emit_rows_columns(const char **proj_fields, int proj_count, FieldSchema *fs) {
    OUT("{\"columns\":[\"key\"");
    if (proj_count > 0) {
        for (int i = 0; i < proj_count; i++)
            OUT(",\"%s\"", proj_fields[i]);
    } else if (fs && fs->ts) {
        for (int i = 0; i < fs->ts->nfields; i++) {
            if (fs->ts->fields[i].removed) continue;
            OUT(",\"%s\"", fs->ts->fields[i].name);
        }
    }
    OUT("],\"rows\":[");
}

/* ========== CSV output ==========
   Pure text body (no JSON wrapping). One physical line per row — values
   containing newlines get their `\n`/`\r` replaced with a single space
   before escaping so the export stays grep/awk/spreadsheet-friendly.
   Delimiter + `"` inside values → wrap the whole cell in `"` with internal
   `"` doubled (RFC 4180 minus multi-line support). */

/* Write one CSV cell to g_out, applying delimiter-aware quoting. */
void csv_emit_cell(const char *val, char delim) {
    if (!val || !val[0]) return;  /* empty cell */

    /* First pass: scan for characters that force quoting and build a
       whitespace-normalized copy (newline → space) on the heap so we can
       stream it back out. */
    int needs_quote = 0;
    size_t len = strlen(val);
    char stack[1024];
    char *buf;
    int heap = 0;
    if (len + 1 <= sizeof(stack)) {
        buf = stack;
    } else {
        buf = malloc(len + 1);
        if (!buf) return;
        heap = 1;
    }
    for (size_t i = 0; i < len; i++) {
        char c = val[i];
        if (c == '\n' || c == '\r') { buf[i] = ' '; continue; }
        if (c == delim || c == '"') needs_quote = 1;
        buf[i] = c;
    }
    buf[len] = '\0';

    if (!needs_quote) {
        OUT("%s", buf);
    } else {
        OUT("\"");
        for (size_t i = 0; i < len; i++) {
            if (buf[i] == '"') OUT("\"\"");
            else { char c[2] = { buf[i], '\0' }; OUT("%s", c); }
        }
        OUT("\"");
    }

    if (heap) free(buf);
}

/* Emit a CSV header row ("key,<field>,<field>,...") terminated by \n. */
void csv_emit_header(const char **proj_fields, int proj_count,
                            FieldSchema *fs, char delim) {
    OUT("key");
    if (proj_count > 0) {
        for (int i = 0; i < proj_count; i++) {
            char d[2] = { delim, '\0' };
            OUT("%s", d);
            csv_emit_cell(proj_fields[i], delim);
        }
    } else if (fs && fs->ts) {
        for (int i = 0; i < fs->ts->nfields; i++) {
            if (fs->ts->fields[i].removed) continue;
            char d[2] = { delim, '\0' };
            OUT("%s", d);
            csv_emit_cell(fs->ts->fields[i].name, delim);
        }
    }
    OUT("\n");
}

/* Parse a delimiter string from the request. Supports `\t` literal for tabs.
   Returns the delimiter char, or 0 if the string is NULL/empty/invalid. */
char parse_csv_delim(const char *s) {
    if (!s || !s[0]) return ',';
    if (s[0] == '\\' && s[1] == 't' && s[2] == '\0') return '\t';
    if (s[1] != '\0') return ',';  /* multi-char → default to comma */
    return s[0];
}

/* === v2 cmd_fetch worker ===
 *
 * Fetch is a stable keyset walk over (kf shard id, hash16) order with an
 * opaque k1:<splits>:<shard>:<hash> cursor token; the JSON/rows/dict/CSV
 * walk itself lives in typed_read_command.c / packed_csv_command.c. */



static int cmd_fetch_v2(const char *db_root, const char *object,
                         int offset, int limit, const char *proj_str,
                         const char *cursor, const char *format,
                         const char *delimiter, const Schema *sch,
                         int want_total) {
    TypedReadOptions options={.kind=TYPED_READ_FETCH,.fields=proj_str,.format=format,
        .delimiter=(format&&!strcmp(format,"csv"))?parse_csv_delim(delimiter):0,
        .cursor=cursor,.offset=offset,.limit=limit>0?limit:g_global_limit,.want_total=want_total,
        .budget=g_query_buffer_max_bytes,.timeout_ms=resolve_timeout_ms()};
    return typed_read_route(db_root,object,&options);
}

/* Keyset fetch — walks (kf shard, hash16) order, resumes after the cursor
   token "k1:<splits>:<shard>:<32 hex>" (absent = start).
   Response: {"results":[...],"cursor":"..."} */
int cmd_fetch(const char *db_root, const char *object,
                     int offset, int limit, const char *proj_str,
                     const char *cursor, const char *format,
                     const char *delimiter, int want_total) {
    int rows_fmt = (format && strcmp(format, "rows") == 0);
    int dict_fmt = (format && strcmp(format, "dict") == 0);
    char csv_delim = (format && strcmp(format, "csv") == 0) ? parse_csv_delim(delimiter) : 0;
    (void)rows_fmt; (void)dict_fmt; (void)csv_delim;
    if (limit <= 0) limit = g_global_limit;
    Schema sch = load_schema(db_root, object);
    return cmd_fetch_v2(db_root, object, offset, limit, proj_str, cursor,
                         format, delimiter, &sch, want_total);
}

/* ========== EXCLUDED KEYS HELPER ========== */


ExcludedKeys parse_excluded_keys(const char *csv) {
    ExcludedKeys ex = { NULL, 0, 0 };
    if (!csv || !csv[0]) return ex;
    char *copy = strdup(csv);
    if (!copy) { ex.invalid = 2; return ex; }
    /* Split on commas first, then decode each piece (JSON escapes, validate
       level 2: NUL rejected, control bytes allowed so stored keys with them
       can still be excluded). A comma inside a key is written \u002c. */
    int cap = 16;
    ex.keys = malloc(cap * sizeof(char *));
    if (!ex.keys) { free(copy); ex.invalid = 2; return ex; }
    char *_tok_save = NULL; char *tok = strtok_r(copy, ",", &_tok_save);
    while (tok) {
        if (ex.count >= cap) {
            cap *= 2;
            char **t = realloc(ex.keys, (size_t)cap * sizeof(char *));
            if (!t) { ex.invalid = 2; break; }
            ex.keys = t;
        }
        char *dec = NULL; size_t dlen = 0;
        int drc = json_unescape_key(tok, strlen(tok), &dec, &dlen, 2);
        if (drc != 0) {
            ex.invalid = drc == -2 ? 2 : 1;   /* 2 = out of memory */
            break;
        }
        ex.keys[ex.count++] = dec;
        tok = strtok_r(NULL, ",", &_tok_save);
    }
    free(copy);
    return ex;
}

int is_excluded(const ExcludedKeys *ex, const char *key) {
    for (int i = 0; i < ex->count; i++)
        if (strcmp(ex->keys[i], key) == 0) return 1;
    return 0;
}

void free_excluded(ExcludedKeys *ex) {
    for (int i = 0; i < ex->count; i++) free(ex->keys[i]);
    free(ex->keys);
    ex->keys = NULL; ex->count = 0;
}

/* Pure (non-replying) wire-key -> stored-key normaliser. Returns 0 with
   *out_buf malloc'd, or -1 with errno EINVAL (malformed/missing) or
   ENOMEM. Mirrors server.c auto_key_normalize's parsing rules without any
   user-visible reply. */
int auto_key_normalize_pure(const Schema *sc, const char *key,
                            char **out_buf, size_t *out_len) {
    if (!out_buf || !out_len) { errno = EINVAL; return -1; }
    *out_buf = NULL; *out_len = 0;
    if (sc->auto_key == AK_UUID) {
        if (!key || !key[0]) { errno = EINVAL; return -1; }
        uint8_t bin[16];
        if (parse_uuid_string(key, bin) < 0) { errno = EINVAL; return -1; }
        char *buf = malloc(16);
        if (!buf) { errno = ENOMEM; return -1; }
        memcpy(buf, bin, 16);
        *out_buf = buf; *out_len = 16;
        return 0;
    }
    if (sc->auto_key == AK_SEQ) {
        if (!key || !key[0]) { errno = EINVAL; return -1; }
        int64_t v;
        if (parse_seq_key(key, &v) < 0) { errno = EINVAL; return -1; }
        char *buf = malloc(8);
        if (!buf) { errno = ENOMEM; return -1; }
        for (int i = 7; i >= 0; i--) {
            buf[i] = (char)(v & 0xFF);
            v >>= 8;
        }
        *out_buf = buf; *out_len = 8;
        return 0;
    }
    if (!key) { errno = EINVAL; return -1; }
    char *buf = strdup(key);
    if (!buf) { errno = ENOMEM; return -1; }
    *out_buf = buf; *out_len = strlen(key);
    return 0;
}

/* Subtract the distinct excluded keys that exist and satisfy `tree` from
   `base`, matching find's is_excluded wire-string comparison exactly.
   Returns 0 and writes *out; returns -1 with *err_out set on a record match
   failure. Keys that do not parse, exceed max_key, or do not exist count as
   not present. */
static int excl_key_cmp(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

int count_excluded_adjust(const char *db_root, const char *object,
                          const Schema *sch, CriteriaNode *tree,
                          FieldSchema *fs, const ExcludedKeys *excluded,
                          size_t base, size_t *out, int *err_out) {
    if (err_out) *err_out = 0;
    if (!out) { if (err_out) *err_out = EINVAL; return -1; }
    *out = base;
    if (!excluded || excluded->count <= 0) return 0;
    size_t sub = 0;
    /* Distinct keys: sort an index array by wire string, skip neighbours. */
    const char **sorted = malloc((size_t)excluded->count * sizeof(*sorted));
    if (!sorted) { if (err_out) *err_out = ENOMEM; return -1; }
    for (int i = 0; i < excluded->count; i++) sorted[i] = excluded->keys[i];
    qsort(sorted, (size_t)excluded->count, sizeof(*sorted), excl_key_cmp);
    QueryDeadline dl = { now_ms_coarse(), resolve_timeout_ms(), 0 };
    for (int i = 0; i < excluded->count; i++) {
        const char *wkey = sorted[i];
        if (i > 0 && strcmp(sorted[i - 1], wkey) == 0) continue;
        if (candidate_deadline_expired(&dl)) {
            free(sorted);
            if (err_out) *err_out = ETIMEDOUT;
            return -1;
        }
        char *bin = NULL; size_t blen = 0;
        if (auto_key_normalize_pure(sch, wkey, &bin, &blen) != 0) {
            if (errno == ENOMEM) {      /* a real failure, not a bad key */
                free(sorted);
                if (err_out) *err_out = ENOMEM;
                return -1;
            }
            continue;
        }
        if (blen > (size_t)sch->max_key) { free(bin); continue; }
        uint8_t hash[16];
        compute_hash_raw(bin, blen, hash);
        RecordRef rr;
        int rrc = read_record_ref_status(db_root, object, sch, hash, &rr);
        if (rrc < 0) {              /* a real read failure is not "absent" */
            int e = errno ? errno : EIO;
            free(bin); free(sorted);
            if (err_out) *err_out = e;
            return -1;
        }
        if (rrc > 0) {
            free(bin);
            continue;
        }
        int ok = (rr.klen == blen && memcmp(rr.key, bin, blen) == 0);
        if (ok) {
            char wire[1100];
            if (format_wire_key(sch, (const char *)rr.key, rr.klen,
                                wire, sizeof(wire)) < 0 ||
                strcmp(wire, wkey) != 0)
                ok = 0;
        }
        if (ok && tree) {
            int matched = 0;
            if (criteria_match_tree_checked(rr.val, rr.vlen, tree, fs,
                                            rr.hdr2, &matched)) {
                int e = errno ? errno : EILSEQ;
                release_record_ref(&rr);
                free(bin);
                free(sorted);
                if (err_out) *err_out = e;
                return -1;
            }
            if (!matched) ok = 0;
        }
        release_record_ref(&rr);
        free(bin);
        if (ok) sub++;
    }
    free(sorted);
    *out = sub > base ? 0 : base - sub;
    return 0;
}

/* ========== PUT-FILE / GET-FILE-PATH ========== */

/* Process-wide nonce for upload temp names (pid alone is shared by every
   concurrent request in this process; see open_upload_tmp). */
static uint64_t g_upload_tmp_seq;

/* Open a unique, exclusive temp in dest's directory for a streaming upload.
   The name uses the reserved `.upload-tmp.<pid>.<nonce>` shape, so it is
   independent of the target filename (long target names fit), rejected by
   valid_filename, hidden by list-files, and swept at startup. A predictable
   temp name like <dest>.tmp.<pid> is shared by every concurrent upload of
   the same filename: two requests would truncate/interleave the same file
   and one could rename a torn mix into place. Mirrors
   marker_make_unique_paths' pid+nonce O_EXCL pattern, retrying on the rare
   nonce collision. Returns the fd, with *tmp_out filled; -1 on failure. */
static int open_upload_tmp(const char *dest, char *tmp_out, size_t tmp_cap) {
    const char *slash = strrchr(dest, '/');
    size_t dirlen = slash ? (size_t)(slash - dest) : 0;
    for (int attempt = 0; attempt < 8; attempt++) {
        uint64_t seq = __atomic_add_fetch(&g_upload_tmp_seq, 1,
                                          __ATOMIC_RELAXED);
        uint64_t nonce = now_us() ^ (seq << 32);
        int n;
        if (dirlen)
            n = snprintf(tmp_out, tmp_cap, "%.*s/.upload-tmp.%d.%llu",
                         (int)dirlen, dest, (int)getpid(),
                         (unsigned long long)nonce);
        else
            n = snprintf(tmp_out, tmp_cap, ".upload-tmp.%d.%llu",
                         (int)getpid(), (unsigned long long)nonce);
        if (n < 0 || (size_t)n >= tmp_cap) { errno = ENAMETOOLONG; return -1; }
        int fd = open_shed(tmp_out, O_WRONLY | O_CREAT | O_EXCL, 0644);
        if (fd >= 0) return fd;
        if (errno != EEXIST) return -1;
    }
    errno = EEXIST;
    return -1;
}

int cmd_put_file(const char *db_root, const char *object, const char *src) {
    /* Open the source first, then fstat the fd. CodeQL flagged the prior
       stat()-then-open() as a TOCTOU race: an attacker controlling the
       directory containing `src` could swap the file between the two
       syscalls. The fd binds us to a specific inode for the rest of the
       function. O_NONBLOCK keeps a FIFO source from wedging the worker; it
       is cleared once fstat has confirmed a regular file. */
    int sfd = open_shed(src, O_RDONLY | O_NONBLOCK);
    if (sfd < 0) {
        if (errno == ENOENT)
            OUT_ERR_ESC("{\"error\":\"source file not found: %s\"}\n", src);
        else {
            char msg[PATH_MAX + 128];
            snprintf(msg, sizeof(msg), "cannot open source file: %s (%s)", src, strerror(errno));
            OUT_ERR_ESC("{\"error\":\"%s\"}\n", msg);
        }
        return 1;
    }
    struct stat st;
    if (fstat(sfd, &st) != 0) {
        int fe = errno;
        close(sfd);
        char msg[PATH_MAX + 128];
        snprintf(msg, sizeof(msg), "cannot open source file: %s (%s)", src, strerror(fe));
        OUT_ERR_ESC("{\"error\":\"%s\"}\n", msg);
        return 1;
    }
    if (!S_ISREG(st.st_mode)) {
        close(sfd);
        OUT_ERR_ESC("{\"error\":\"not a regular file: %s\"}\n", src);
        return 1;
    }
    int fl = fcntl(sfd, F_GETFL, 0);
    if (fl >= 0) (void)fcntl(sfd, F_SETFL, fl & ~O_NONBLOCK);

    const char *filename = strrchr(src, '/');
    filename = filename ? filename + 1 : src;
    if (!valid_filename(filename)) {
        close(sfd);
        OUT("{\"error\":\"invalid filename\"}\n");
        return 1;
    }

    char dest_dir[PATH_MAX], dest[PATH_MAX];
    int nd = snprintf(dest_dir, sizeof(dest_dir), "%s/%s/files", db_root, object);
    int np = snprintf(dest, sizeof(dest), "%s/%s", dest_dir, filename);
    if (nd < 0 || (size_t)nd >= sizeof(dest_dir) ||
        np < 0 || (size_t)np >= sizeof(dest)) {
        close(sfd);
        OUT("{\"error\":\"path too long\"}\n");
        return 1;
    }
    mkdirp(dest_dir);

    /* Write to a unique exclusive temp sibling, fsync, rename, fsync the
       parent dir — an interrupted copy leaves the previous file intact
       instead of a truncated live destination, and concurrent uploads of
       the same filename never share a temp file. Short writes and read
       errors are failures, not silent truncation. */
    char tmp[PATH_MAX];
    int dfd = open_upload_tmp(dest, tmp, sizeof(tmp));
    if (dfd < 0) {
        int ce = errno;
        close(sfd);
        OUT_ERR_ESC("{\"error\":\"cannot create upload temp: %s\"}\n", strerror(ce));
        return 1;
    }
    char buf[65536]; ssize_t n;
    while ((n = read(sfd, buf, sizeof(buf))) > 0) {
        size_t off = 0;
        while (off < (size_t)n) {
            ssize_t w = write(dfd, buf + off, (size_t)n - off);
            if (w < 0) {
                if (errno == EINTR) continue;
                close(sfd); close(dfd); unlink(tmp);
                OUT("{\"error\":\"write failed\"}\n");
                return 1;
            }
            off += (size_t)w;
        }
    }
    if (n < 0) {
        close(sfd); close(dfd); unlink(tmp);
        OUT("{\"error\":\"read failed\"}\n");
        return 1;
    }
    close(sfd);
    if (shard_fsync(dfd) != 0) {
        close(dfd); unlink(tmp);
        OUT("{\"error\":\"fsync failed\"}\n");
        return 1;
    }
    if (close(dfd) != 0) {
        unlink(tmp);
        OUT("{\"error\":\"close failed\"}\n");
        return 1;
    }
    if (rename(tmp, dest) != 0) {
        unlink(tmp);
        OUT("{\"error\":\"rename failed\"}\n");
        return 1;
    }
    if (fsync_parent_dir(dest) != 0) {
        /* Same fail-closed rule as cmd_put_file_b64 / cmd_delete_file: this
           path variant is wire-reachable (server.c put-file), so a failed
           directory sync must not surface as success. */
        OUT_ERR_ESC("{\"error\":\"stored but durability unconfirmed\",\"path\":\"%s\"}\n",
                    dest);
        return 1;
    }
    OUT_ERR_ESC("{\"status\":\"stored\",\"path\":\"%s\"}\n", dest);
    return 0;
}

int cmd_get_file_path(const char *db_root, const char *object, const char *filename) {
    if (!valid_filename(filename)) {
        OUT("{\"error\":\"invalid filename\"}\n");
        return 1;
    }
    OUT("{\"path\":\"%s/%s/files/%s\"}\n", db_root, object, filename);
    return 0;
}

/* Compute the on-disk destination path for a filename. Caller supplies buffers.
   Files live flat under <object>/files/ — basename is the lookup key, no
   hashing or sub-bucketing. (Pre-2026.05.2 used XX/XX hash buckets;
   historical pre-2026.05.2 installs required a separate file-layout
   migration; current supported installs use the flat layout.
   Returns 0, or -1 when either snprintf would truncate. */
static int file_dest_path(const char *db_root, const char *object, const char *filename,
                          char *dest_dir, size_t dd_sz, char *dest, size_t d_sz) {
    int nd = snprintf(dest_dir, dd_sz, "%s/%s/files", db_root, object);
    int np = snprintf(dest, d_sz, "%s/%s", dest_dir, filename);
    if (nd < 0 || (size_t)nd >= dd_sz || np < 0 || (size_t)np >= d_sz) return -1;
    return 0;
}

/* Streaming upload (base64-in-JSON). Atomic: writes to .tmp.<pid>, fsyncs, renames.
   if_not_exists=1 → refuse overwrite. */
int cmd_put_file_b64(const char *db_root, const char *object,
                     const char *filename, const char *b64_data, size_t b64_len,
                     int if_not_exists) {
    if (!valid_filename(filename)) {
        OUT("{\"error\":\"invalid filename\"}\n");
        return 1;
    }
    if (!b64_data) {
        OUT("{\"error\":\"missing data\"}\n");
        return 1;
    }

    char dest_dir[PATH_MAX], dest[PATH_MAX];
    if (file_dest_path(db_root, object, filename, dest_dir, sizeof(dest_dir),
                       dest, sizeof(dest)) != 0) {
        OUT("{\"error\":\"path too long\"}\n");
        return 1;
    }

    if (if_not_exists) {
        struct stat st;
        if (stat(dest, &st) == 0) {
            OUT("{\"error\":\"file exists\",\"filename\":\"%s\"}\n", filename);
            return 1;
        }
    }

    size_t cap = b64_decoded_maxsize(b64_len);
    uint8_t *raw = malloc(cap);
    if (!raw) { OUT("{\"error\":\"out of memory\"}\n"); return 1; }
    size_t raw_len = 0;
    if (b64_decode_strict(b64_data, b64_len, raw, &raw_len) != 0) {
        free(raw);
        OUT("{\"error\":\"invalid base64\"}\n");
        return 1;
    }

    mkdirp(dest_dir);

    char tmp[PATH_MAX];
    int fd = open_upload_tmp(dest, tmp, sizeof(tmp));
    if (fd < 0) { int ce = errno; free(raw); OUT_ERR_ESC("{\"error\":\"cannot create upload temp: %s\"}\n", strerror(ce)); return 1; }

    size_t w = 0;
    while (w < raw_len) {
        ssize_t n = write(fd, raw + w, raw_len - w);
        if (n <= 0) { close(fd); unlink(tmp); free(raw); OUT("{\"error\":\"write failed\"}\n"); return 1; }
        w += (size_t)n;
    }
    if (shard_fsync(fd) != 0) {
        close(fd); unlink(tmp); free(raw);
        OUT("{\"error\":\"fsync failed\"}\n");
        return 1;
    }
    close(fd);
    free(raw);

    if (if_not_exists) {
        /* Atomic create-once: link(2) fails with EEXIST if the destination
           already exists, on every POSIX filesystem (rename would silently
           replace it and let every racing caller believe it won). */
        if (link(tmp, dest) != 0) {
            int e = errno;
            unlink(tmp);
            if (e == EEXIST)
                OUT("{\"error\":\"file exists\",\"filename\":\"%s\"}\n", filename);
            else if (e == EPERM || e == ENOTSUP || e == EOPNOTSUPP || e == EMLINK)
                OUT("{\"error\":\"atomic create not supported on this filesystem\"}\n");
            else
                OUT("{\"error\":\"link failed: %s\"}\n", strerror(e));
            return 1;
        }
        /* The upload temp has the reserved shape (hidden from list-files and
           swept at startup), so a failed unlink here is not fatal. */
        (void)unlink(tmp);
    } else if (rename(tmp, dest) != 0) {
        unlink(tmp);
        OUT("{\"error\":\"rename failed\"}\n");
        return 1;
    }
    if (fsync_parent_dir(dest) != 0) {
        OUT("{\"error\":\"stored but durability unconfirmed\"}\n");
        return 1;
    }

    OUT("{\"status\":\"stored\",\"filename\":\"%s\",\"bytes\":%zu}\n", filename, raw_len);
    return 0;
}

/* Streaming download: read file, base64-encode, emit with bytes + data. */
int cmd_get_file_b64(const char *db_root, const char *object, const char *filename) {
    if (!valid_filename(filename)) {
        OUT("{\"error\":\"invalid filename\"}\n");
        return 1;
    }

    char dest_dir[PATH_MAX], dest[PATH_MAX];
    if (file_dest_path(db_root, object, filename, dest_dir, sizeof(dest_dir),
                       dest, sizeof(dest)) != 0) {
        OUT("{\"error\":\"path too long\"}\n");
        return 1;
    }

    int fd = open_shed(dest, O_RDONLY | O_NONBLOCK | O_NOFOLLOW);
    if (fd < 0) {
        /* O_NOFOLLOW: a symlink placed in files/ is not followed. ELOOP is
           reported as a non-regular file; anything else keeps the historical
           not-found answer. */
        if (errno == ELOOP)
            OUT("{\"error\":\"not a regular file\"}\n");
        else
            OUT("{\"error\":\"file not found\",\"filename\":\"%s\"}\n", filename);
        return 1;
    }
    struct stat st;
    if (fstat(fd, &st) != 0) { close(fd); OUT("{\"error\":\"stat failed\"}\n"); return 1; }
    if (!S_ISREG(st.st_mode)) {
        close(fd);
        OUT("{\"error\":\"not a regular file\"}\n");
        return 1;
    }
    size_t sz = (size_t)st.st_size;

    /* Bound the reply on every transport (TCP/TLS and embedded): a get-file
       reply carries the file plus its base64, and this used to malloc both
       with no ceiling (a multi-GB file could OOM the daemon). Files over the
       cap stay readable through get-file-path. */
    size_t cap = g_max_request_size > 0 ? (size_t)g_max_request_size : (size_t)MAX_LINE;
    size_t enc_sz = sz > SIZE_MAX / 2 ? SIZE_MAX : b64_encoded_size(sz);
    if (enc_sz > cap) {
        close(fd);
        OUT("{\"error\":\"file too large for get-file (%zu file bytes, max %zu base64 bytes); use get-file-path\",\"filename\":\"%s\"}\n",
            sz, cap, filename);
        return 1;
    }

    uint8_t *raw = malloc(sz ? sz : 1);
    if (!raw) { close(fd); OUT("{\"error\":\"out of memory\"}\n"); return 1; }
    size_t r = 0;
    while (r < sz) {
        ssize_t n = read(fd, raw + r, sz - r);
        if (n <= 0) break;
        r += (size_t)n;
    }
    close(fd);
    if (r != sz) { free(raw); OUT("{\"error\":\"read failed\"}\n"); return 1; }

    char *enc = malloc(enc_sz + 1);
    if (!enc) { free(raw); OUT("{\"error\":\"out of memory\"}\n"); return 1; }
    b64_encode(raw, sz, enc);
    free(raw);

    OUT("{\"status\":\"ok\",\"filename\":\"%s\",\"bytes\":%zu,\"data\":\"%s\"}\n",
        filename, sz, enc);
    free(enc);
    return 0;
}

/* Remove a file previously stored via put-file. Hash-bucket resolution matches
   put-file / get-file. Returns {"status":"deleted",...} or {"error":"file not found",...}. */
int cmd_delete_file(const char *db_root, const char *object, const char *filename) {
    if (!valid_filename(filename)) {
        OUT("{\"error\":\"invalid filename\"}\n");
        return 1;
    }

    char dest_dir[PATH_MAX], dest[PATH_MAX];
    if (file_dest_path(db_root, object, filename, dest_dir, sizeof(dest_dir),
                       dest, sizeof(dest)) != 0) {
        OUT("{\"error\":\"path too long\"}\n");
        return 1;
    }

    if (unlink(dest) != 0) {
        if (errno == ENOENT)
            OUT("{\"error\":\"file not found\",\"filename\":\"%s\"}\n", filename);
        else
            OUT("{\"error\":\"unlink failed: %s\",\"filename\":\"%s\"}\n",
                strerror(errno), filename);
        return 1;
    }
    /* Same fail-closed rule as the marker clear: a failed directory sync
       means the deletion's durability is unconfirmed — report it. */
    if (fsync_parent_dir(dest) != 0) {
        OUT("{\"error\":\"deleted but durability unconfirmed\",\"filename\":\"%s\"}\n",
            filename);
        return 1;
    }

    OUT("{\"status\":\"deleted\",\"filename\":\"%s\"}\n", filename);
    return 0;
}


/* ========== LIST FILES ==========
   Walks <db_root>/<object>/files/, optionally filters by pattern + match
   mode, and returns a sorted page. Files live flat — basename is the
   lookup key; no bucketing. Pre-2026.05.2 used a 2-level XX/XX hash
   bucket tree and required a historical file-layout migration. Pagination
   is offset/limit on a stable alphabetical sort. */

static int cmp_str(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

/* 1 = list this directory entry, 0 = skip. `d_type` is the readdir value;
   DT_UNKNOWN is resolved with fstatat(AT_SYMLINK_NOFOLLOW) so a filesystem
   that does not fill d_type behaves like one that does. Only regular files
   are ever listed — symlinks in files/ are not followed or listed. */
static int list_files_include(int dirfd, const char *name, unsigned char d_type) {
    if (!strcmp(name, ".") || !strcmp(name, "..")) return 0;
    if (is_upload_tmp_name(name)) return 0;
    if (d_type == DT_UNKNOWN) {
        struct stat st;
        if (fstatat(dirfd, name, &st, AT_SYMLINK_NOFOLLOW) != 0) return 0;
        return S_ISREG(st.st_mode) ? 1 : 0;
    }
    return d_type == DT_REG;
}

#ifdef TEST_BUILD
/* Unit-test seam for the skip logic (the suite cannot force DT_UNKNOWN from
   a real filesystem on every platform). */
int test_list_files_include(int dirfd, const char *name, int d_type) {
    return list_files_include(dirfd, name, (unsigned char)d_type);
}
#endif

/* Match modes for cmd_list_files. PREFIX preserves pre-2026.05 semantics
   (the legacy `prefix` request field maps to this). */
typedef enum {
    LF_MATCH_PREFIX = 0,
    LF_MATCH_SUFFIX,
    LF_MATCH_CONTAINS,
    LF_MATCH_GLOB
} ListFilesMatch;

static ListFilesMatch parse_list_files_match(const char *s) {
    if (!s || !*s) return LF_MATCH_PREFIX;
    if (strcmp(s, "prefix")   == 0) return LF_MATCH_PREFIX;
    if (strcmp(s, "suffix")   == 0) return LF_MATCH_SUFFIX;
    if (strcmp(s, "contains") == 0) return LF_MATCH_CONTAINS;
    if (strcmp(s, "glob")     == 0) return LF_MATCH_GLOB;
    return LF_MATCH_PREFIX;
}

static int filename_matches(const char *name, const char *pattern,
                            size_t pattern_len, ListFilesMatch mode) {
    if (pattern_len == 0) return 1;
    switch (mode) {
        case LF_MATCH_PREFIX:
            return strncmp(name, pattern, pattern_len) == 0;
        case LF_MATCH_SUFFIX: {
            size_t name_len = strlen(name);
            if (name_len < pattern_len) return 0;
            return memcmp(name + name_len - pattern_len, pattern, pattern_len) == 0;
        }
        case LF_MATCH_CONTAINS:
            return strstr(name, pattern) != NULL;
        case LF_MATCH_GLOB:
            return fnmatch(pattern, name, 0) == 0;
    }
    return 0;
}

int cmd_list_files(const char *db_root, const char *object,
                   const char *pattern, const char *match,
                   int offset, int limit) {
    if (limit <= 0) limit = g_global_limit;
    if (offset < 0) offset = 0;

    ListFilesMatch mmode = parse_list_files_match(match);
    size_t pattern_len = pattern ? strlen(pattern) : 0;

    char files_dir[PATH_MAX];
    snprintf(files_dir, sizeof(files_dir), "%s/%s/files", db_root, object);

    DIR *d1 = opendir_shed(files_dir);
    if (!d1) {
        /* No files dir = no files. Not an error. */
        OUT("{\"files\":[],\"total\":0,\"offset\":%d,\"limit\":%d}\n", offset, limit);
        return 0;
    }

    /* Collect all matching filenames into a heap-grown array, then sort. */
    char **names = NULL;
    size_t cap = 256, count = 0, buffer_bytes = 0;
    int budget_exceeded = 0;
    names = malloc(cap * sizeof(char *));
    if (!names) { closedir(d1); OUT("{\"error\":\"oom\"}\n"); return 1; }

    struct dirent *e;
    int dfd = dirfd(d1);
    while ((e = readdir(d1))) {
        /* Only regular files are listed; the reserved upload-temp shape is
           hidden (`.` / `..` are skipped explicitly). */
        if (!list_files_include(dfd, e->d_name, e->d_type)) continue;
        if (!filename_matches(e->d_name, pattern, pattern_len, mmode)) continue;

        /* Per-query memory cap. Models pointer + strdup'd string; ignores
           glibc malloc bookkeeping (a small constant per chunk that's not
           worth tracking precisely). At 500 MB default this triggers around
           7-13M matches depending on filename length. */
        size_t entry_bytes = sizeof(char *) + strlen(e->d_name) + 1;
        if (buffer_bytes + entry_bytes > g_query_buffer_max_bytes) {
            budget_exceeded = 1;
            break;
        }
        buffer_bytes += entry_bytes;

        if (count >= cap) {
            cap *= 2;
            /* Plain realloc + walk: names[] holds strdup'd entries. */
            char **t = realloc(names, cap * sizeof(char *));
            if (!t) {
                for (size_t k = 0; k < count; k++) free(names[k]);
                free(names);
                names = NULL;
                count = 0;
                break;
            }
            names = t;
        }
        names[count++] = strdup(e->d_name);
    }
    closedir(d1);

    if (budget_exceeded) {
        for (size_t i = 0; i < count; i++) free(names[i]);
        free(names);
        OUT(QUERY_BUFFER_ERR);
        return 1;
    }

    /* qsort(NULL, 0, ...) is well-defined as a no-op per POSIX, but Coverity
       can't see that — explicit count guard keeps the static analyzer happy
       and avoids dragging the names arg through a NULL-pointer code path
       even when there are no entries to sort. */
    if (count > 0) qsort(names, count, sizeof(char *), cmp_str);

    /* Emit page [offset, offset+limit) plus the unfiltered total. */
    OUT("{\"files\":[");
    int emitted = 0;
    for (size_t i = (size_t)offset; i < count && emitted < limit; i++) {
        if (emitted) OUT(",");
        char *esc = json_escape_const(names[i]);
        OUT("\"%s\"", esc ? esc : names[i]);
        free(esc);
        emitted++;
    }
    OUT("],\"total\":%zu,\"offset\":%d,\"limit\":%d}\n", count, offset, limit);

    for (size_t i = 0; i < count; i++) free(names[i]);
    free(names);
    return 0;
}

/* ========== CREATE OBJECT ========== */
