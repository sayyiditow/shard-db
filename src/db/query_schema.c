#include "schema_wire.h"
#include "types.h"
#include "type_desc.h"
#include "slotcask.h"
#include "bitmap.h"
#include "query_internal.h"
#include "packed_record.h"
#include "typed_row.h"
#include <dirent.h>

/* ========== edit-field ==========
 *
 * Same-type, in-place field edits (varchar grow/shrink, integer
 * widen/narrow, numeric scale change, float→double widen). Wire shape:
 *   {"mode":"edit-field","dir":..,"object":..,"fields":["name:varchar:200", ..]}
 *
 * v2 only — v1 is refused with a pointer to the historical 2026.05.4
 * migration path. Cross-type changes
 * are refused with a hint to use add-field + remove-field + bulk-update.
 *
 * Strategy:
 *   1. Parse each edit spec, refuse tombstoned/unknown/duplicate/cross-type.
 *   2. Build new_ts by overlaying each edit's TypedField onto a clone of
 *      old_ts. Field positions, names, and active-or-tombstoned status
 *      stay the same — only size, offset, numeric_scale, default
 *      modifiers move.
 *   3. If no field's encoding actually changes (field_needs_transform == 0
 *      for every edit), skip the rebuild entirely and just rewrite
 *      fields.conf — the only user-visible change is default modifiers,
 *      which affects future inserts, not existing records.
 *   4. Otherwise pre-flight scan: open the live slotcask, walk every
 *      live record, decode each edited field per record, refuse the
 *      whole edit if any record's value won't fit the new shape.
 *   5. All clear — call rebuild_object_v2 (n_added=0, drop_tombstoned=0).
 *      The enhanced v2_rebuild_walk_cb already routes edited fields
 *      through transform_field_value. After the rebuild succeeds,
 *      rewrite fields.conf in place and rebuild every index in
 *      index.conf (affected indexes have stale leaf bytes; we wipe
 *      and rebuild all to keep the code simple — acceptable for v1,
 *      optimise later if it becomes a hot path).
 *
 * Caller holds objlock_wrlock on the object. */

typedef struct {
    const TypedSchema *old_ts;
    const TypedSchema *new_ts;
    const int *edited_old_idx;  /* old TypedSchema indices being edited */
    int n_edits;
    char fail_field[128];
    char fail_reason[192];
    int failed;
} EditPreflightCtx;

/* Accumulate BE bytes unsigned, then sign-extend: left-shifting the
   seeded negative accumulator was UB (strict UBSan gate, 2026-08-28 —
   edit-field int→long aborts the daemon on negative values). The
   arithmetic >> on the re-signed value is the canonical extension. */

/* Return 1 if value will fit the new field's bounds; 0 otherwise. Writes
   the human-readable reason into reason[reason_cap] on failure. */


/* Lightweight name validator, mirrors valid_field_name in config.c. */
static int edit_valid_name(const char *name) {
    if (!name || !name[0]) return 0;
    size_t n = strlen(name);
    if (n >= 128) return 0;
    for (size_t i = 0; i < n; i++) {
        char c = name[i];
        if (c == ':' || c == '+' || c == '/' || c == '\n' ||
            c == '\r' || c == ' ' || c == '\t')
            return 0;
    }
    return 1;
}

/* Extract the trailing default-modifier suffix from a fields.conf line.
   Modifiers recognised: :default=<…>, :auto_create, :auto_update.
   The suffix is everything from the first such modifier to end-of-line.
   Returns 1 and copies the suffix into out_buf when a modifier is found
   AND fits in out_cap (NUL-terminator included). Returns 0 in every other
   case: no modifier present, or the modifier wouldn't fit. Refusing to
   truncate is intentional — a half-modifier written into fields.conf
   would corrupt the schema on reload, so callers that get 0 here just
   drop the carry rather than write a wrong value. */
static int default_modifiers_for_line(const char *line, char *out_buf, size_t out_cap) {
    if (out_cap == 0) return 0;
    out_buf[0] = '\0';
    static const char *mods[] = { ":default=", ":auto_create", ":auto_update", NULL };
    const char *earliest = NULL;
    for (int i = 0; mods[i]; i++) {
        const char *p = strstr(line, mods[i]);
        if (p && (!earliest || p < earliest)) earliest = p;
    }
    if (!earliest) return 0;
    size_t need = strlen(earliest);
    if (need >= out_cap) return 0;   /* refuse to truncate — safer than half-modifier */
    memcpy(out_buf, earliest, need);
    out_buf[need] = '\0';
    return 1;
}

/* True if the line carries a :default=/:auto_create/:auto_update modifier
   (mirrors default_modifiers_for_line's grammar). Combined with that
   helper's refuse-to-truncate, a modifier too large for the carry buffer
   means an edit rewrite would silently drop it — callers must refuse. */
static int line_has_default_modifier(const char *line) {
    static const char *const mods[] = { ":default=", ":auto_create", ":auto_update", NULL };
    for (int i = 0; mods[i]; i++)
        if (strstr(line, mods[i])) return 1;
    return 0;
}

/* Modifier-suffix carry buffers must hold the COMPLETE suffix
   default_modifiers_for_line extracts — ":default=" plus a wire-max
   255-byte literal plus one trailing nullability token (a tombstoned
   line can also still carry ":removed"). The helper refuses to
   truncate: on overflow it writes nothing and returns 0, which callers
   must distinguish from "no modifier present" or the field's default
   is silently dropped from the rewritten line. */
#define FIELD_MODS_MAX 512

/* Nullability tokens are always the LAST modifier. Only an exact trailing
   token counts: ":not_null" inside a default literal is data. Returns a
   pointer to the suffix inside `s`, or NULL. */
static char *trailing_token(char *s, const char *tok) {
    size_t n = strlen(s), t = strlen(tok);
    return (n >= t && strcmp(s + n - t, tok) == 0) ? s + n - t : NULL;
}

/* Merge one edit spec into an existing fields.conf line: carry the old default
   when the edit omits one, resolve :not_null / :nullable independently, emit
   canonically (base + at most one default modifier + at most one trailing
   nullability token). 0 ok, -1 refuse (logged). `out` needs
   MAX_FIELD_DEF + FIELD_MODS_MAX + 16 bytes. Single implementation shared by
   rewrite_fields_conf_for_edit and the packed edit path (F6). */
static int edit_merge_line(const char *line, const char *edit_spec,
                           const char *edit_name, char *out, size_t outcap) {
    char old_mods[FIELD_MODS_MAX] = "";
    default_modifiers_for_line(line, old_mods, sizeof(old_mods));
    /* A modifier that exceeds the carry buffer can't be re-emitted — writing
       the replacement without it would silently drop the field's default. */
    if (!old_mods[0] && line_has_default_modifier(line)) {
        LOG_ERROR(LOG_SUB_CONFIG,
                  "edit_merge_line: a field line carries a default modifier larger "
                  "than %d bytes — refusing to rewrite (an edit would drop it)",
                  (int)sizeof(old_mods) - 1);
        return -1;
    }
    char old_default[FIELD_MODS_MAX] = "";
    memcpy(old_default, old_mods, sizeof(old_default));
    char line_copy[MAX_FIELD_DEF];
    snprintf(line_copy, sizeof(line_copy), "%s", line);
    int old_has_not_null = trailing_token(line_copy, ":not_null") != NULL;
    char *old_nn = trailing_token(old_default, ":not_null");
    char *old_nl = trailing_token(old_default, ":nullable");
    if (old_nn) *old_nn = '\0';
    if (old_nl) *old_nl = '\0';

    char new_spec[MAX_FIELD_DEF];
    size_t slen = strlen(edit_spec);
    memcpy(new_spec, edit_spec, slen + 1);
    char new_default[FIELD_MODS_MAX] = "";
    default_modifiers_for_line(new_spec, new_default, sizeof(new_default));
    if (!new_default[0] && line_has_default_modifier(new_spec)) {
        LOG_ERROR(LOG_SUB_CONFIG,
                  "edit_merge_line: edit spec for [%s] carries a default modifier "
                  "larger than %d bytes — refusing to rewrite (the default would be dropped)",
                  edit_name, (int)sizeof(new_default) - 1);
        return -1;
    }
    int new_not_null = 0, new_nullable = 0;
    char *nn_in_new = trailing_token(new_default, ":not_null");
    char *nl_in_new = trailing_token(new_default, ":nullable");
    if (nn_in_new && nl_in_new) {
        LOG_ERROR(LOG_SUB_CONFIG,
                  "edit_merge_line: edit spec for [%s] carries both nullability tokens — refusing",
                  edit_name);
        return -1;
    }
    if (nn_in_new) { *nn_in_new = '\0'; new_not_null = 1; }
    if (nl_in_new) { *nl_in_new = '\0'; new_nullable = 1; }
    if (!new_default[0]) {
        size_t blen = strlen(new_spec);
        if (blen >= 9 && strcmp(new_spec + blen - 9, ":not_null") == 0) {
            new_spec[blen - 9] = '\0';
            new_not_null = 1;
        } else if (blen >= 9 && strcmp(new_spec + blen - 9, ":nullable") == 0) {
            new_spec[blen - 9] = '\0';
            new_nullable = 1;
        }
    }
    char *new_dm = strstr(new_spec, ":default=");
    if (!new_dm) new_dm = strstr(new_spec, ":auto_create");
    if (!new_dm) new_dm = strstr(new_spec, ":auto_update");
    if (new_dm) *new_dm = '\0';

    const char *use_default = new_default[0] ? new_default : old_default;
    int use_not_null = new_not_null ? 1 : new_nullable ? 0 : old_has_not_null;
    int n = use_not_null ? snprintf(out, outcap, "%s%s:not_null", new_spec, use_default)
                         : snprintf(out, outcap, "%s%s", new_spec, use_default);
    if (n < 0 || (size_t)n >= outcap) return -1;
    /* The loader refuses any fields.conf line of MAX_FIELD_DEF bytes or more
       (and with it the whole schema), so a merged line that long must never
       be written. */
    if ((size_t)n >= MAX_FIELD_DEF) {
        LOG_ERROR(LOG_SUB_CONFIG,
                  "edit_merge_line: merged line for [%s] is %d bytes (limit %d) — refusing",
                  edit_name, n, MAX_FIELD_DEF - 1);
        return -1;
    }
    return 0;
}

/* Rewrite fields.conf in place, replacing each edited line with its merged
   spec (edit_merge_line). Lines unaffected by the edit pass through unchanged. */
static int rewrite_fields_conf_for_edit(const char *obj_dir,
                                         char (*edit_lines)[MAX_FIELD_DEF], int n_edits) {
    char fpath[PATH_MAX], fpath_new[PATH_MAX];
    snprintf(fpath,     sizeof(fpath),     "%s/fields.conf", obj_dir);
    snprintf(fpath_new, sizeof(fpath_new), "%s/fields.conf.new", obj_dir);

    char edit_names[MAX_FIELDS][128];
    for (int e = 0; e < n_edits; e++) {
        const char *colon = strchr(edit_lines[e], ':');
        size_t nlen = colon ? (size_t)(colon - edit_lines[e]) : strlen(edit_lines[e]);
        if (nlen >= sizeof(edit_names[0])) nlen = sizeof(edit_names[0]) - 1;
        memcpy(edit_names[e], edit_lines[e], nlen);
        edit_names[e][nlen] = '\0';
    }

    const size_t merged_cap = (size_t)MAX_FIELD_DEF + FIELD_MODS_MAX + 16;
    char *merged = malloc(merged_cap);
    if (!merged) return -1;
    FILE *fin = fopen(fpath, "r");
    int fin_errno = errno;
    FILE *fout = fopen(fpath_new, "w");
    int fout_errno = errno;
    if (!fin || !fout) {
        if (!fin) LOG_ERROR(LOG_SUB_CONFIG, "rewrite_fields_conf_for_edit: fopen %s failed: %s", fpath, strerror(fin_errno));
        if (!fout) LOG_ERROR(LOG_SUB_CONFIG, "rewrite_fields_conf_for_edit: fopen %s failed: %s", fpath_new, strerror(fout_errno));
        if (fin) fclose(fin);
        if (fout) fclose(fout);
        free(merged);
        return -1;
    }
    for (;;) {
        int rderr = 0;
        char *line = conf_read_line(fin, MAX_FIELD_DEF, &rderr);
        if (!line) {
            if (rderr) {
                if (rderr == EBADMSG)
                    LOG_ERROR(LOG_SUB_CONFIG,
                              "rewrite_fields_conf_for_edit: fields.conf contains a "
                              "NUL byte — refusing to rewrite a schema we cannot "
                              "parse faithfully");
                else
                    LOG_ERROR(LOG_SUB_CONFIG,
                              "rewrite_fields_conf_for_edit: fields.conf line exceeds "
                              "%d bytes — refusing to rewrite a schema we cannot "
                              "parse faithfully", MAX_FIELD_DEF - 1);
                fclose(fin);
                fclose(fout);
                unlink(fpath_new);
                free(merged);
                return -1;
            }
            break;   /* EOF */
        }
        if (line[0] == '\0' || line[0] == '#') {
            fputs(line, fout);
            fputc('\n', fout);   /* conf_read_line strips the newline */
            free(line);
            continue;
        }
        const char *colon = strchr(line, ':');
        size_t nlen = colon ? (size_t)(colon - line) : strlen(line);
        int matched = -1;
        for (int e = 0; e < n_edits; e++) {
            size_t elen = strlen(edit_names[e]);
            if (nlen == elen && memcmp(line, edit_names[e], elen) == 0) {
                matched = e;
                break;
            }
        }
        if (matched < 0) {
            fputs(line, fout);
            fputc('\n', fout);
            free(line);
            continue;
        }
        if (edit_merge_line(line, edit_lines[matched], edit_names[matched], merged, merged_cap) != 0) {
            free(line);
            fclose(fin);
            fclose(fout);
            unlink(fpath_new);
            free(merged);
            return -1;
        }
        fprintf(fout, "%s\n", merged);
        free(line);
    }
    fclose(fin);
    int wok = (fflush(fout) == 0 && !ferror(fout));
    if (fclose(fout) != 0) wok = 0;
    free(merged);
    if (!wok) {
        LOG_ERROR(LOG_SUB_CONFIG, "rewrite_fields_conf_for_edit: write %s failed", fpath_new);
        unlink(fpath_new);
        return -1;
    }
    /* D-6: fsync(tmp) -> rename -> fsync(parent). Returns 0 on success, -1 if
       the file was not replaced, and 1 if it WAS replaced but the parent sync
       failed (applied, durability unconfirmed): the caller must invalidate its
       caches because the new fields.conf is live. */
    int prc = durability_publish_replace(fpath, fpath_new, NULL, NULL);
    if (prc != 0) {
        LOG_ERROR(LOG_SUB_CONFIG, "rewrite_fields_conf_for_edit: durable replace of %s failed (rc=%d): %s", fpath, prc, strerror(errno));
        if (prc < 0) { unlink(fpath_new); return -1; }
        return 1;
    }
    return 0;
}

/* Packed edit: build the NEW packed TypedSchema from the old fields.conf lines
   with each edit merged in (the exact lines rewrite_fields_conf_for_edit will
   write). 0 ok (caller releases new_ts with typed_schema_release), -1 + err. */
static int edit_build_packed_ts(const char *db_root, const char *object,
                                const TypedSchema *old_ts,
                                char (*edit_lines)[MAX_FIELD_DEF],
                                const int *edited_old_idx, int n_edits,
                                TypedSchema *new_ts, int *new_to_old,
                                char *err, size_t errsz) {
    char obj_dir[PATH_MAX];
    snprintf(obj_dir, sizeof(obj_dir), "%s/%s", db_root, object);
    char **decl = NULL;
    size_t n = 0;
    int rc = -1;
    if (packed_read_decl_lines(obj_dir, &decl, &n) != 0 || n != (size_t)old_ts->nfields) {
        snprintf(err, errsz, "fields.conf does not match the loaded schema");
        goto out;
    }
    const size_t cap = (size_t)MAX_FIELD_DEF + FIELD_MODS_MAX + 16;
    for (int e = 0; e < n_edits; e++) {
        int oi = edited_old_idx[e];
        char *merged = malloc(cap);
        if (!merged) { snprintf(err, errsz, "out of memory"); goto out; }
        if (edit_merge_line(decl[oi], edit_lines[e], old_ts->fields[oi].name, merged, cap) != 0) {
            free(merged);
            snprintf(err, errsz, "cannot merge the edit for field [%s]", old_ts->fields[oi].name);
            goto out;
        }
        free(decl[oi]);
        decl[oi] = merged;
    }
    if (typed_schema_build_packed((const char *const *)decl, n, new_ts, err, errsz) != 0) goto out;
    for (int i = 0; i < old_ts->nfields; i++) {
        new_to_old[i] = i;
        if (strcmp(new_ts->fields[i].name, old_ts->fields[i].name) != 0 ||
            new_ts->fields[i].removed != old_ts->fields[i].removed) {
            typed_schema_release(new_ts);
            snprintf(err, errsz, "edit changed the identity of field %d", i);
            goto out;
        }
    }
    rc = 0;
out:
    packed_free_decl_lines(decl, n);
    return rc;
}

static void edit_release_packed_ts(TypedSchema **p) {
    if (p && *p) typed_schema_release(*p);
}

/* JSON-envelope safety for messages that may echo field names / parser text. */
static void packed_json_safe_edit(char *s) {
    for (; *s; s++)
        if (*s == '"' || *s == '\\' || (unsigned char)*s < 0x20 || (unsigned char)*s > 0x7e) *s = '?';
}

/* True when an edit changes the field's stored encoding (drives reindex). */
static int edit_field_dirty(const TypedSchema *old_ts, const TypedSchema *new_ts, int i) {
    const PkrField *a = &old_ts->packed.fields[i], *b = &new_ts->packed.fields[i];
    return a->kind != b->kind || a->width != b->width || a->payload_max != b->payload_max ||
           a->precision != b->precision || a->scale != b->scale || a->bare != b->bare ||
           old_ts->fields[i].type != new_ts->fields[i].type;
}


/* Selective reindex driver — walks index.conf and only rebuilds indexes
   whose referenced fields appear in dirty_names[]. Returns (rebuilt,
   skipped) via out params. */
int selective_reindex_dirty(const char *db_root, const char *object,
                            char dirty_names[][128], int n_dirty,
                            int *out_rebuilt, int *out_skipped) {
    *out_rebuilt = 0; *out_skipped = 0;
    if (n_dirty <= 0) return 0;
    char ic_path[PATH_MAX];
    snprintf(ic_path, sizeof(ic_path), "%s/%s/indexes/index.conf", db_root, object);
    FILE *ic = fopen(ic_path, "r");
    if (!ic) return errno == ENOENT ? 0 : -1;

    char affected_specs[MAX_FIELDS][256];
    int n_aff = 0;
    char line[INDEX_CONF_LINE_MAX + 1];
    int lineno = 0;
    for (;;) {
        int overlong = 0;
        int rrc = index_conf_read_line(ic, line, sizeof(line), &overlong);
        if (rrc == 0) break;
        if (rrc < 0) {
            int e = errno ? errno : EIO;
            LOG_ERROR(LOG_SUB_CONFIG, "selective reindex: cannot read %s: %s",
                      ic_path, strerror(e));
            fclose(ic);
            errno = e;
            return -1;
        }
        lineno++;
        if (overlong) {
            /* D15: skipped, never split into garbage specs. */
            LOG_ERROR(LOG_SUB_CONFIG,
                      "selective reindex: %s line %d: index spec %s skipped",
                      ic_path, lineno, index_conf_invalid_reason(overlong));
            (*out_skipped)++;
            continue;
        }
        if (!line[0]) continue;
        /* Index spec form: <fname>[+<fname>...][':' index-type-tail].
           Match any '+'-separated token against dirty_names[]. */
        int hit = 0;
        const char *p = line;
        while (*p && !hit) {
            const char *next = p;
            while (*next && *next != '+' && *next != ':') next++;
            size_t toklen = (size_t)(next - p);
            for (int d = 0; d < n_dirty; d++) {
                size_t dn = strlen(dirty_names[d]);
                if (toklen == dn && memcmp(p, dirty_names[d], dn) == 0) { hit = 1; break; }
            }
            if (*next == '+') p = next + 1;
            else break;
        }
        if (hit && n_aff < MAX_FIELDS) {
            strncpy(affected_specs[n_aff], line, sizeof(affected_specs[0]) - 1);
            affected_specs[n_aff][sizeof(affected_specs[0]) - 1] = '\0';
            n_aff++;
        } else (*out_skipped)++;
    }
    fclose(ic);

    if (n_aff == 0) return 0;

    Schema sch = load_schema(db_root, object);
    for (int i = 0; i < n_aff; i++) {
        /* Strip ':<type>' tail to get the field-only name for unlink. */
        char field_only[256];
        strncpy(field_only, affected_specs[i], sizeof(field_only) - 1);
        field_only[sizeof(field_only) - 1] = '\0';
        char *col = strchr(field_only, ':');
        if (col) *col = '\0';
        btree_idx_unlink_all(db_root, object, field_only, sch.splits);
    }

    /* Hand the affected list to cmd_add_indexes(force=1). snprintf returns
       the *would-have-written* length even on truncation, so the running
       pos can outrun the buffer. Clamp after every accumulation so the
       final "]" snprintf can't see an underflowed remaining-size. */
    char fields_json[8192];
    size_t cap = sizeof(fields_json);
    size_t pos = (size_t)snprintf(fields_json, cap, "[");
    if (pos >= cap) pos = cap - 1;
    for (int i = 0; i < n_aff; i++) {
        size_t rem = cap - pos;
        int n = snprintf(fields_json + pos, rem, "%s\"%s\"",
                         i ? "," : "", affected_specs[i]);
        if (n < 0) break;
        if ((size_t)n >= rem) { pos = cap - 1; break; }
        pos += (size_t)n;
    }
    if (pos < cap - 1) snprintf(fields_json + pos, cap - pos, "]");
    else fields_json[cap - 1] = '\0';

    FILE *saved_out = g_out;
    FILE *devnull = fopen("/dev/null", "w");
    g_out = devnull ? devnull : saved_out;
    int rc = cmd_add_indexes(db_root, object, fields_json, 1);
    g_out = saved_out;
    if (devnull) fclose(devnull);
    if (rc == 0) *out_rebuilt = n_aff;
    return rc;
}

/* ==== :not_null edit gate ============================================
   Read-only generation-aware NULL count for one field, used by
   cmd_edit_fields before any :not_null-adding edit is applied.

   Uses slotcask_walk_live_strict: each live keyfile entry is validated
   and visited while the segment handle is held; acquisition failures
   return failure. Callback decode failures also refuse the edit.
   The walk is sequential; caller holds objlock_wrlock throughout. */
typedef struct {
    const TypedSchema *ts;      /* NULL-safe; packed schemas scan by cell  */
    const TypedField *fld;      /* field under test                      */
    int               field_idx;
    uint8_t          *scratch;  /* fld->size bytes — legacy bounded copy */
    int64_t           nulls;
    int               broken;
} NotNullScanCtx;

static int not_null_scan_cb(const uint8_t hash16[16], const void *key,
                            size_t klen, const void *value, size_t vlen,
                            uint8_t hdr2, void *ud) {
    (void)hash16; (void)key; (void)klen;
    NotNullScanCtx *c = (NotNullScanCtx *)ud;
    if (c->ts) {
        TypedRowView rv;
        TypedRowSpan sp;
        if (typed_row_open(c->ts, (const uint8_t *)value, vlen, hdr2, &rv) != 0 ||
            typed_row_span(&rv, (size_t)c->field_idx, &sp) != 0) {
            c->broken = 1;
            return 1;
        }
        if (sp.is_null) c->nulls++;
        return 0;
    }
    /* No typed schema means the object cannot be validated: fail closed. */
    c->broken = 1;
    return 1;
}

/* Returns 0 and sets *out_nulls on a clean scan; -1 when the object
   cannot be opened, any live reference is invalid, the walk fails, or
   any live record failed validation (fail closed). */
static int count_nulls_for_field(const char *db_root, const char *object,
                                 const TypedSchema *ts, int field_idx,
                                 int64_t *out_nulls) {
    *out_nulls = 0;
    if (!ts || field_idx < 0 || field_idx >= ts->nfields) return -1;
    const TypedField *fld = &ts->fields[field_idx];
    Schema sch = load_schema(db_root, object);
    if (sch.splits <= 0 || sch.slot_size <= 0 || sch.streams <= 0) return -1;
    SlotcaskSchemaInfo info = {
        .splits = sch.splits, .slot_size = sch.slot_size,
        .streams = sch.streams,
    };
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(db_root, object, &info);
    if (!sdb) return -1;
    uint8_t *scratch = malloc((size_t)(fld->size > 0 ? fld->size : 1));
    if (!scratch) return -1;
    NotNullScanCtx ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.ts = ts;
    ctx.fld = fld;
    ctx.field_idx = field_idx;
    ctx.scratch = scratch;
    int wrc = slotcask_walk_live_strict(sdb, not_null_scan_cb, &ctx);
    free(scratch);
    if (wrc != 0) return -1;   /* walk-level failure (defense in depth) */
    if (ctx.broken) return -1;
    *out_nulls = ctx.nulls;
    return 0;
}

typedef struct {
    const char *db_root;
    const char *object;
    const char *obj_dir;
    char (*edit_lines)[MAX_FIELD_DEF];
    int n_edits;
    char (*dirty_names)[128];
    int n_dirty;
    int idx_rebuilt;
    int idx_skipped;
} EditFinalizeCtx;

static int edit_finalize_metadata(void *ctx_) {
    EditFinalizeCtx *ctx = (EditFinalizeCtx *)ctx_;
    return rewrite_fields_conf_for_edit(ctx->obj_dir, ctx->edit_lines,
                                        ctx->n_edits);
}

static int edit_finalize_indexes(void *ctx_, int *out_rebuilt) {
    EditFinalizeCtx *ctx = (EditFinalizeCtx *)ctx_;
    int rc = selective_reindex_dirty(ctx->db_root, ctx->object,
                                     ctx->dirty_names, ctx->n_dirty,
                                     &ctx->idx_rebuilt, &ctx->idx_skipped);
    *out_rebuilt = ctx->idx_rebuilt;
    return rc;
}

int cmd_edit_fields(const char *db_root, const char *object,
                    char (*lines)[MAX_FIELD_DEF], int n_edits,
                    int allow_rename, int dry_run) {
    if (n_edits <= 0) {
        OUT("{\"error\":\"No fields specified\"}\n");
        return 1;
    }
    if (n_edits > MAX_FIELDS) {
        OUT("{\"error\":\"Too many fields in one edit (max %d)\"}\n", MAX_FIELDS);
        return 1;
    }

    Schema old_sch = load_schema(db_root, object);
    if (old_sch.splits <= 0) {
        OUT("{\"error\":\"Object [%s] not found\"}\n", object);
        return 1;
    }
    errno = 0;
    TypedSchema *old_ts = load_typed_schema(db_root, object);
    if (!old_ts) {
        typed_schema_load_failed_reply(object, errno);
        return 1;
    }
    /* The cached schema can predate an on-disk corruption. */
    if (fields_conf_preflight_reply(db_root, object) != 0)
        return 1;

    /* Parse each edit line, validate name/type, look up target field. */
    TypedField parsed[MAX_FIELDS];
    int edited_old_idx[MAX_FIELDS];

    for (int e = 0; e < n_edits; e++) {
        memset(&parsed[e], 0, sizeof(parsed[e]));
        if (fields_line_is_removed(lines[e])) {
            OUT("{\"error\":\"Cannot edit with ':removed' marker; use remove-field\"}\n");
            for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
        if (!parse_field_line_packed(lines[e], &parsed[e], NULL)) {
            OUT_ERR_ESC("{\"error\":\"Invalid field line: %s\"}\n", lines[e]);
            for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
        if (!edit_valid_name(parsed[e].name)) {
            OUT_ERR_ESC("{\"error\":\"Invalid field name: %s\"}\n", parsed[e].name);
            for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
        if (field_default_too_long(lines[e])) {
            OUT_ERR_ESC("{\"error\":\"field [%s]: :default= literal too long (max 255 bytes)\"}\n",
                parsed[e].name);
            for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
        /* Duplicate-edit-in-request check. */
        for (int b = 0; b < e; b++) {
            if (strcmp(parsed[b].name, parsed[e].name) == 0) {
                OUT_ERR_ESC("{\"error\":\"Duplicate edit for field [%s] in request\"}\n",
                    parsed[e].name);
                for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
                return 1;
            }
        }
        /* Resolve to old TypedSchema index. Refuse unknown / tombstoned. */
        int found = -1;
        for (int i = 0; i < old_ts->nfields; i++) {
            if (strcmp(old_ts->fields[i].name, parsed[e].name) == 0) {
                found = i;
                break;
            }
        }
        if (found < 0) {
            OUT_ERR_ESC("{\"error\":\"Field [%s] not found\"}\n", parsed[e].name);
            for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
        if (old_ts->fields[found].removed) {
            OUT_ERR_ESC("{\"error\":\"Field [%s] is tombstoned; cannot edit\"}\n",
                parsed[e].name);
            for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
        /* Cross-type refusal. Allowed cross-type edits:
             - integer family (FT_SHORT/INT/LONG) — same signed-BE encoding,
               just different storage widths. transform_field_value handles
               sign-extend on widen and truncates on narrow (with pre-flight
               range check).
             - float → double widen. */
        const TypedField *oldf = &old_ts->fields[found];
        int same_type = (oldf->type == parsed[e].type);
        int int_family_old = (oldf->type == FT_SHORT || oldf->type == FT_INT ||
                               oldf->type == FT_LONG);
        int int_family_new = (parsed[e].type == FT_SHORT || parsed[e].type == FT_INT ||
                               parsed[e].type == FT_LONG);
        int int_family = int_family_old && int_family_new;
        int float_widen = (oldf->type == FT_FLOAT && parsed[e].type == FT_DOUBLE);
        if (!same_type && !int_family && !float_widen) {
            OUT("{\"error\":\"Cross-type edit refused for [%s]; "
                 "use add-field <new> + remove-field <old> + bulk-update\"}\n",
                 parsed[e].name);
            for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }

        /* FT_ENUM diff: new value list must be a strict prefix of the old
           (append), optionally with renames at existing positions when the
           caller passed `allow_rename`. Anything else (remove, reorder,
           length shrink) corrupts existing records, so refuse loudly.
           Width transitions: 1B → 2B is allowed when the new list count
           exceeds 256 — the rebuild path handles the record re-encoding
           via transform_field_value. 2B → 1B not supported (would lose
           record data if any record holds an index ≥ 256). */
        if (oldf->type == FT_ENUM && parsed[e].type == FT_ENUM) {
            int oldn = oldf->n_enum_values;
            int newn = parsed[e].n_enum_values;
            if (newn < oldn) {
                OUT("{\"error\":\"enum edit refused for [%s]: cannot remove or shrink the value list (records reference values by position — removing would corrupt them). Append-only edits supported.\"}\n",
                    parsed[e].name);
                for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
                return 1;
            }
            if (oldf->enum_width == 2 && parsed[e].enum_width == 1) {
                OUT("{\"error\":\"enum edit refused for [%s]: cannot narrow 2-byte → 1-byte enum.\"}\n",
                    parsed[e].name);
                for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
                return 1;
            }
            int had_rename = 0;
            for (int i = 0; i < oldn; i++) {
                const char *ov = oldf->enum_values[i];
                const char *nv = parsed[e].enum_values[i];
                if (!ov || !nv) {
                    OUT("{\"error\":\"enum edit for [%s]: internal value list corrupt at position %d\"}\n",
                        parsed[e].name, i);
                    for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
                    return 1;
                }
                if (strcmp(ov, nv) != 0) had_rename = 1;
            }
            if (had_rename && !allow_rename) {
                    OUT("{\"error\":\"enum edit refused for [%s]: at least one value at an existing position changed — that's a rename. Re-issue with allow_rename:true to confirm (existing records keep their byte index but the displayed value changes).\"}\n",
                        parsed[e].name);
                    for (int _i = 0; _i <= e; _i++) free_enum_values(&parsed[_i]);
                    return 1;
            }
        }

        edited_old_idx[e] = found;
    }

    TypedSchema new_ts;
    TypedSchema *packed_new_owner __attribute__((cleanup(edit_release_packed_ts))) = NULL;
    int new_to_old[MAX_FIELDS];
    {
        char berr[192] = {0};
        if (edit_build_packed_ts(db_root, object, old_ts, lines, edited_old_idx, n_edits,
                                 &new_ts, new_to_old, berr, sizeof(berr)) != 0) {
            for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
            packed_json_safe_edit(berr);
            OUT_ERR_ESC("{\"error\":\"Invalid field declaration: %s\"}\n", berr);
            return 1;
        }
        packed_new_owner = &new_ts;
        /* A-3 on the edit path (review fix): a declared default must be
           storable in the new declaration. packed_probe_added only covers
           ADDED fields, and the pre-flight/recompose never encode defaults
           for existing fields — probe each edited field's default here, or a
           metadata-only edit could leave fields.conf carrying a default
           every later insert fails to encode. */
        for (int e = 0; e < n_edits; e++) {
            const TypedField *nf = &new_ts.fields[edited_old_idx[e]];
            const char *sample = NULL;
            char pbuf[600], perr[192] = {0};
            switch (nf->default_kind) {
            case DK_LITERAL: sample = nf->default_val; break;
            case DK_SEQ:     sample = "1"; break;
            case DK_UUID:    sample = "00000000-0000-4000-8000-000000000000"; break;
            case DK_RANDOM: {
                int n = atoi(nf->default_val);
                if (n < 1 || n > 256) {
                    for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
                    OUT_ERR_ESC("{\"error\":\"random(N) requires 1 <= N <= 256 in: %s\"}\n", lines[e]);
                    return 1;
                }
                memset(pbuf, 'a', (size_t)n * 2);
                pbuf[n * 2] = '\0';
                sample = pbuf;
                break;
            }
            default: continue;   /* none / auto_*: nothing to probe */
            }
            if (packed_probe_text(&new_ts, edited_old_idx[e], sample, perr, sizeof(perr)) != 0) {
                packed_json_safe_edit(perr);
                for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
                OUT_ERR_ESC("{\"error\":\"Invalid field declaration: %s\"}\n", perr);
                return 1;
            }
        }
    }

    /* Per-edit dirty tracking. A field is dirty when its encoding actually
       changed; only those fields' indexes need to be rebuilt. */
    char dirty_names[MAX_FIELDS][128];
    int n_dirty = 0;
    for (int e = 0; e < n_edits; e++) {
        int oi = edited_old_idx[e];
        if (edit_field_dirty(old_ts, &new_ts, oi)) {
            size_t nlen = strlen(parsed[e].name);
            if (nlen >= sizeof(dirty_names[0])) nlen = sizeof(dirty_names[0]) - 1;
            memcpy(dirty_names[n_dirty], parsed[e].name, nlen);
            dirty_names[n_dirty][nlen] = '\0';
            n_dirty++;
        }
    }
    int needs_rebuild = !packed_schema_same(&old_ts->packed, &new_ts.packed);   /* F4 */

    char obj_dir[PATH_MAX];
    snprintf(obj_dir, sizeof(obj_dir), "%s/%s", db_root, object);

    /* Every edit that ADDS :not_null must first prove the field holds
       zero NULLs — before the dry_run report (a dry run must predict
       the refusal), before the metadata-only fields.conf swap, and
       before any rebuild. Strict (invalid live refs and acquisition
       failures refuse the edit), generation-aware, fail-closed. */
    for (int e = 0; e < n_edits; e++) {
        int oi = edited_old_idx[e];
        if (old_ts->fields[oi].not_null || !new_ts.fields[oi].not_null)
            continue;   /* not an add (already constrained, or dropping) */
        int64_t nulls = 0;
        if (count_nulls_for_field(db_root, object, old_ts, oi, &nulls) != 0) {
            OUT("{\"error\":\"cannot add :not_null to field '%s': record scan "
                "failed (unreadable record?) — run vacuum-check/reindex "
                "first\"}\n", parsed[e].name);
            for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
        if (nulls > 0) {
            OUT("{\"error\":\"cannot add :not_null to field '%s': %lld "
                "record(s) have NULL\"}\n", parsed[e].name, (long long)nulls);
            for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
    }

    if (!needs_rebuild) {
        if (dry_run) {
            OUT("{\"status\":\"ok\",\"dry_run\":true,\"fields\":%d,"
                "\"would_rebuild\":false}\n", n_edits);
            for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
            return 0;
        }
        int wrc = rewrite_fields_conf_for_edit(obj_dir, lines, n_edits);
        if (wrc != 0) {
            if (wrc > 0) invalidate_schema_caches(db_root, object);   /* new file is live */
            OUT(wrc > 0
                ? "{\"error\":\"fields.conf was replaced but its directory sync failed; durability unconfirmed, retry the edit\"}\n"
                : "{\"error\":\"Failed to rewrite fields.conf\"}\n");
            for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
        invalidate_schema_caches(db_root, object);
        LOG_AUDIT(LOG_SUB_CONFIG, "EDIT-FIELD %s/%s: %d fields edited (no-op encoding, fields.conf only)",
                db_root, object, n_edits);
        OUT("{\"status\":\"edited\",\"fields\":%d,\"rebuilt\":false}\n", n_edits);
        for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
        return 0;
    }

    /* Pre-flight: open live slotcask and walk to verify each edited
       field's value fits the new shape on every live record. */
    SlotcaskSchemaInfo info = {
        .splits = old_sch.splits, .slot_size = old_sch.slot_size,
        .streams = old_sch.streams,
    };
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(db_root, object, &info);
    if (!sdb) {
        OUT("{\"error\":\"Failed to open slotcask for pre-flight\"}\n");
        for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
        return 1;
    }
    EditPreflightCtx pf = {0};
    pf.old_ts        = old_ts;
    pf.new_ts        = &new_ts;
    pf.edited_old_idx = edited_old_idx;
    pf.n_edits       = n_edits;
    {
        /* Same converter as the rebuild (D-3). edit_preflight_walk_cb cannot be
           used: typed_record_view rejects packed records and would skip them. */
        int prc = packed_preflight_walk(sdb, old_ts, &new_ts, new_to_old,
                                        pf.fail_field, sizeof(pf.fail_field),
                                        pf.fail_reason, sizeof(pf.fail_reason));
        if (prc < 0) {
            OUT("{\"error\":\"Pre-flight failed on field [%s]: %s\"}\n",
                pf.fail_field, pf.fail_reason);
            for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
        pf.failed = prc;
    }
    if (pf.failed) {
        OUT("{\"error\":\"Pre-flight failed on field [%s]: %s\"}\n",
            pf.fail_field, pf.fail_reason);
        for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
        return 1;
    }

    /* Dry-run short-circuit: all validation + pre-flight scan passed, but
       the caller only wanted a preview. Don't run the rebuild, don't
       rewrite fields.conf, don't touch indexes. Report what *would* have
       happened so operators can preview a same-type narrow / widen before
       committing to it. */
    if (dry_run) {
        OUT("{\"status\":\"ok\",\"dry_run\":true,\"fields\":%d,"
            "\"would_rebuild\":true}\n", n_edits);
        for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
        return 0;
    }

    /* Compute the new slot_size and run the v2 rebuild. */
    Schema new_sch = old_sch;
    new_sch.max_value = new_ts.total_size;
    {
        size_t bound = 0;
        if (pkr_slot_bound(&new_ts.packed, (size_t)new_sch.max_key, &bound) != DEC_OK || bound > INT_MAX) {
            OUT("{\"error\":\"packed schema exceeds the maximum slot size\"}\n");
            for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
            return 1;
        }
        new_sch.slot_size = (int)bound;
    }

    /* v2_rebuild_walk_cb takes the verbatim re-insert path when
       slot_changed=0 — which would skip transform_field_value for
       numeric-scale-only edits where slot_size happens to be unchanged.
       For edit-field we always need the recompose path when any field's
       encoding changed (needs_rebuild==1 here). */
    EditFinalizeCtx finalize_ctx = {
        .db_root = db_root, .object = object, .obj_dir = obj_dir,
        .edit_lines = lines, .n_edits = n_edits,
        .dirty_names = dirty_names, .n_dirty = n_dirty,
    };
    RebuildFinalizeOps finalize = {
        .apply_metadata = edit_finalize_metadata,
        .rebuild_indexes = edit_finalize_indexes,
        .ctx = &finalize_ctx,
        .indexes_may_change = n_dirty > 0,
    };
    int rc = rebuild_object_v2(db_root, object, &old_sch, old_ts,
                                &new_sch, &new_ts, new_to_old,
                                1 /* slot_changed → force recompose */,
                                0 /* splits_changed */,
                                0 /* drop_tombstoned */,
                                NULL /* added_lines */, 0 /* n_added */,
                                &finalize);
    if (rc != 0) {
        /* rebuild_object_v2 already emitted an {"error":..} response. */
        for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
        return rc;
    }

    LOG_AUDIT(LOG_SUB_CONFIG, "EDIT-FIELD %s/%s: %d fields edited, slot_size=%d→%d, "
               "idx_rebuilt=%d, idx_skipped=%d",
            db_root, object, n_edits, old_sch.slot_size, new_sch.slot_size,
            finalize_ctx.idx_rebuilt, finalize_ctx.idx_skipped);
    OUT("{\"status\":\"edited\",\"fields\":%d,\"rebuilt\":true,"
        "\"slot_size\":%d,\"indexes_rebuilt\":%d,\"indexes_skipped\":%d}\n",
        n_edits, new_sch.slot_size, finalize_ctx.idx_rebuilt,
        finalize_ctx.idx_skipped);
    for (int _i = 0; _i < n_edits; _i++) free_enum_values(&parsed[_i]);
    return 0;
}

/* __attribute__((cleanup)) helper for cmd_create_object's field_specs.
   GCC passes the cleanup the address of the variable, so the parameter
   is a pointer to the array, not the decayed char **. */
static void free_field_specs(char *(*specs)[MAX_FIELDS]) {
    for (int i = 0; i < MAX_FIELDS; i++) free((*specs)[i]);
}


/* Validate a packed field declaration: returns > 0 on a valid
   declaration, 0 otherwise. Bare `varchar` / `numeric` are legal; numeric
   precision/scale and varchar capacity are validated by the packed parser;
   every other type keeps the existing fixed-width grammar. */
int validate_packed_field_type(const char *field_spec) {
    const char *colon = strchr(field_spec, ':');
    if (!colon || colon == field_spec) return 0;
    char *buf = strdup(colon + 1);
    if (!buf) return 0;
    TypedField modifiers = {0};
    PkrField pf;
    int is_pkr = 0, rc = 0;
    if (parse_default_modifier_checked(buf, &modifiers) >= 0) {
        /* strip :removed / :not_null / :nullable exactly as the legacy
           validator does, then look at the bare type token */
        size_t blen = strlen(buf);
        if (blen >= 8 && strcmp(buf + blen - 8, ":removed") == 0) buf[blen - 8] = '\0';
        blen = strlen(buf);
        if (blen >= 9 && (strcmp(buf + blen - 9, ":not_null") == 0 ||
                          strcmp(buf + blen - 9, ":nullable") == 0)) buf[blen - 9] = '\0';
        if (!strstr(buf, ":not_null") && !strstr(buf, ":nullable")) {
            if (!strncmp(buf, "varchar", 7) || !strncmp(buf, "numeric", 7) ||
                !strcmp(buf, "currency")) {
                is_pkr = 1;
                rc = pkr_field_parse(buf, &pf) == DEC_OK ? 1 : 0;
            } else {
                rc = typed_legacy_decl_size(buf);   /* fixed-width types: identical grammar */
            }
        }
    }
    if (rc > 0 && is_pkr) {
        /* :default= literal must fit the declaration (legacy validated it via
           typed_default_validate; that cannot parse bare/packed types). */
        if (modifiers.default_kind == DK_LITERAL) {
            size_t dl = strlen(modifiers.default_val);
            if (pf.kind == PKR_VARCHAR) {
                if (dl > pf.payload_max) rc = 0;
            } else {
                uint8_t payload[DEC_PAYLOAD_MAX];
                size_t used = 0;
                char perr[64];
                if (pkr_numeric_encode(&pf, modifiers.default_val, dl, payload,
                                       sizeof(payload), &used, perr, sizeof(perr)) != DEC_OK)
                    rc = 0;
            }
        }
    } else if (rc > 0) {
        char *again = strdup(colon + 1);
        TypedField dm = {0};
        if (again && parse_default_modifier_checked(again, &dm) >= 0) {
            parse_field_type(again, &dm);
            if (dm.type != FT_ENUM && typed_default_validate(&dm)) rc = 0;
            free_enum_values(&dm);
        }
        free(again);
    }
    free_enum_values(&modifiers);
    free(buf);
    return rc;
}

/* Validate + parse an auto_key spec without emitting anything. Returns 0
   for none (NULL/empty), 1 for uuid, 2 for seq(<name>) (name copied into
   out_seq_name, seq_cap bytes), or -1 with the plain (unescaped) reason in
   `why` (why_cap >= 1). The forbidden name characters (: / + \\ space tab CR
   LF ( )) are what keeps the value from breaking the ':'-separated
   schema.conf line, so callers that turn untrusted input (a backup
   manifest) into a schema.conf line must use this check. The unknown-mode
   message echoes at most 64 bytes of `spec`, cut on a UTF-8 character
   boundary and followed by "..." when longer. */
int auto_key_spec_check(const char *spec, char *out_seq_name, size_t seq_cap,
                        char *why, size_t why_cap) {
    if (why && why_cap) why[0] = '\0';
    if (!spec || !spec[0]) return 0;
    if (strcmp(spec, "uuid") == 0) return 1;
    if (strncmp(spec, "seq(", 4) == 0) {
        size_t slen = strlen(spec);
        if (slen < 6 || spec[slen - 1] != ')') {
            snprintf(why, why_cap, "Invalid auto_key=seq(...) form; expected seq(<name>)");
            return -1;
        }
        size_t nlen = slen - 5;  /* "seq(" + ")" */
        if (nlen >= seq_cap) {
            snprintf(why, why_cap, "auto_key=seq(<name>): name too long (max %zu)", seq_cap - 1);
            return -1;
        }
        /* Validate name characters: no `:`, `/`, `+`, spaces, `)` etc. */
        for (size_t i = 0; i < nlen; i++) {
            char c = spec[4 + i];
            if (c == ':' || c == '/' || c == '+' || c == '\\' || c == ' ' ||
                c == '\t' || c == '\n' || c == '\r' || c == '(' || c == ')') {
                snprintf(why, why_cap, "Invalid sequence name in auto_key=seq(...)");
                return -1;
            }
        }
        if (nlen == 0) {
            snprintf(why, why_cap, "auto_key=seq(): sequence name is empty");
            return -1;
        }
        memcpy(out_seq_name, spec + 4, nlen);
        out_seq_name[nlen] = '\0';
        return 2;
    }
    /* Echo at most 64 bytes of the value; never split a UTF-8 character. */
    size_t slen = strlen(spec), cut = slen;
    const char *ell = "";
    if (slen > 64) {
        /* When byte 64 is a UTF-8 continuation byte, the character holding
           it started inside the 64-byte prefix and would be split: step
           back to its lead byte and cut there, dropping it whole. */
        cut = 64;
        while (cut > 0 && ((unsigned char)spec[cut] & 0xC0) == 0x80) cut--;
        ell = "...";
    }
    snprintf(why, why_cap, "Unknown auto_key mode '%.*s%s'; expected 'uuid' or 'seq(<name>)'",
             (int)cut, spec, ell);
    return -1;
}

/* create-object wrapper: on invalid input replies {"error":<why>} (JSON
   escaped) and returns -1. Empty/NULL -> 0. */
static int parse_auto_key_spec(const char *spec, char *out_seq_name, size_t seq_cap) {
    char why[256];
    int rc = auto_key_spec_check(spec, out_seq_name, seq_cap, why, sizeof(why));
    if (rc < 0) OUT_ERR_ESC("{\"error\":\"%s\"}\n", why);
    return rc;
}

/* Worker for parallel bitmap-shard materialisation inside cmd_create_object.
   Each task creates one (field, shard) bitmap file; tasks are independent so
   no locking is needed beyond what bm_open already provides internally. */
typedef struct {
    char    path[PATH_MAX];
    int     slots_per_shard;
    int     is_bool;
    uint32_t max_values;
} CreateBmArg;

static void *create_bm_worker(void *raw) {
    CreateBmArg *a = (CreateBmArg *)raw;
    BitmapShard *bm = bm_open(a->path, a->slots_per_shard, 1, a->is_bool,
                               a->max_values, 1 /* writer: materialise file */);
    if (bm) bm_close(bm);
    /* Best-effort — same policy as the old serial loop. */
    return NULL;
}

static void typed_schema_release_p(TypedSchema *ts) { typed_schema_release(ts); }

static int drop_intents_remove_for(const char *db_root, const char *dir,
                                   const char *object);

int cmd_create_object(const char *db_root, const char *dir, const char *object,
                      const char *fields_json, const char *indexes_json,
                      int splits, int max_key, int if_not_exists,
                      const char *auto_key_spec) {
    if (!dir || !dir[0]) {
        OUT("{\"error\":\"dir is required\"}\n");
        return 1;
    }
    if (!object || !object[0]) {
        OUT("{\"error\":\"object is required\"}\n");
        return 1;
    }
    if (!is_valid_object(object)) {
        OUT("{\"error\":\"invalid object name (no /,\\\\, :, leading dot, control chars; max 255 bytes)\"}\n");
        return 1;
    }
    /* A tenant dir is a single plain path component: no leading dot (the
       reserved .trash drop journal lives in $DB_ROOT), no separators. */
    if (!dir_name_ok(dir)) {
        OUT("{\"error\":\"invalid dir name (no /,\\\\, :, leading dot, control chars; max 64 bytes)\"}\n");
        return 1;
    }
    if (!fields_json || !fields_json[0]) {
        OUT("{\"error\":\"fields is required — e.g. [\\\"name:varchar:30\\\",\\\"age:int\\\"]\"}\n");
        return 1;
    }

    /* Existence check: fields.conf presence is authoritative. If present, the
       object was previously created — bail out before any destructive write
       so we can't silently clobber fields.conf / index.conf / existing data. */
    {
        char probe[PATH_MAX];
        snprintf(probe, sizeof(probe), "%s/%s/%s/fields.conf", db_root, dir, object);
        struct stat st;
        if (stat(probe, &st) == 0 && S_ISREG(st.st_mode)) {
            if (if_not_exists) {
                OUT("{\"status\":\"exists\",\"object\":\"%s\",\"dir\":\"%s\"}\n",
                    object, dir);
                return 0;
            }
            OUT("{\"error\":\"object already exists\",\"dir\":\"%s\",\"object\":\"%s\",\"hint\":\"pass \\\"if_not_exists\\\":true for idempotent create, or drop the object first\"}\n",
                dir, object);
            return 1;
        }
    }

    /* A drop intent left for this name must never act on the object about
       to be created (replay would otherwise compare identities, but removing
       it here makes the guarantee unconditional). */
    if (drop_intents_remove_for(db_root, dir, object) != 0) {
        OUT("{\"error\":\"cannot clear a stale drop intent for this object%s\"}\n",
            errno == EBUSY ? "; a previous drop did not finish removing its tree, re-run drop-object or restart the daemon to finish it" : "");
        return 1;
    }

    char *field_specs[MAX_FIELDS] __attribute__((cleanup(free_field_specs)))={0};
    size_t parsed_fields=0;
    if(typed_field_specs_parse(fields_json,field_specs,&parsed_fields)){
        OUT("{\"error\":\"invalid fields array, duplicate field or field definition longer than limit\"}\n");return 1;
    }
    int nfields=0,total_value_size=0;
    for(;nfields<(int)parsed_fields;nfields++){
        int field_size = validate_packed_field_type(field_specs[nfields]);
        if (field_size <= 0) {
            OUT("{\"error\":\"invalid field type: \\\"%s\\\" — valid types: varchar:N, int, long, short, double, float, bool, byte, date, datetime, datetimems, time, timestamp, uuid, ipv4, ipv6, currency, numeric:P,S, enum(v1,v2,...)\"}\n",
                   field_specs[nfields]);
            return 1;
        }

        /* enum + :default=X — refuse at create-object if X isn't in the
           declared value list. The spec layout puts :default= AFTER the
           enum's closing paren, so the strstr lookup is unambiguous. */
        const char *spec = field_specs[nfields];
        const char *enum_open = strstr(spec, ":enum(");
        const char *dflt = strstr(spec, ":default=");
        if (enum_open && dflt && dflt > enum_open) {
            /* Default literal runs from after ":default=" to end of spec
               (or to the next ':' modifier — but none follow :default in
               the current grammar). */
            const char *dval = dflt + 9;
            size_t dlen = strlen(dval);
            /* A trailing nullability token is grammar, not literal
               content (:default=open:not_null → literal "open"). */
            if (dlen >= 9 &&
                (strcmp(dval + dlen - 9, ":not_null") == 0 ||
                 strcmp(dval + dlen - 9, ":nullable") == 0))
                dlen -= 9;
            const char *close = strchr(enum_open + 6, ')');
            if (!close) close = dval - 1;  /* defensive */
            int in_list = 0;
            const char *p = enum_open + 6;
            while (p < close) {
                const char *next = memchr(p, ',', (size_t)(close - p));
                if (!next) next = close;
                size_t vl = (size_t)(next - p);
                if (vl == dlen && memcmp(p, dval, dlen) == 0) {
                    in_list = 1;
                    break;
                }
                p = (next < close) ? next + 1 : close;
            }
            if (!in_list) {
                OUT("{\"error\":\"enum field [%s]: default value \\\"%.*s\\\" is not in the declared value list\"}\n",
                    field_specs[nfields], (int)dlen, dval);
                return 1;
            }
        }

        /* A :default= literal beyond default_val's 255-byte capacity would
           be silently truncated at parse/insert time — reject instead. */
        if (field_default_too_long(field_specs[nfields])) {
            OUT("{\"error\":\"field [%s]: :default= literal too long (max 255 bytes)\"}\n",
                field_specs[nfields]);
            return 1;
        }

    }

    if (nfields == 0) {
        OUT("{\"error\":\"fields array is empty — at least one typed field required\"}\n");
        return 1;
    }

    /* Bind the codec once from the declared field lines so slot_size and
       value_size come from pkr (single source of truth, same builder the
       loader uses). The cleanup attribute releases the enum value lists on
       every return path (no-op on a zeroed schema). */
    TypedSchema packed_ts __attribute__((cleanup(typed_schema_release_p)));
    memset(&packed_ts, 0, sizeof(packed_ts));
    size_t packed_slot = 0;
    {
        char perr[160] = {0};
        if (typed_schema_build_packed((const char *const *)field_specs,
                                      (size_t)nfields, &packed_ts,
                                      perr, sizeof(perr)) != 0) {
            OUT("{\"error\":\"invalid packed field declarations: %s\"}\n", perr);
            return 1;
        }
        total_value_size = packed_ts.total_size;
    }

    /* Defaults + strict validation. As of 2026.05.1, splits must be a
       power of 2 in [8, 4096]. The per-shard index layout
       (index_splits_for(splits) — see types.h for the curve) relies on
       this regularity. */
    if (splits <= 0) splits = DEFAULT_SPLITS;
    if (!is_valid_splits(splits)) {
        OUT("{\"error\":\"splits=%d invalid; " SPLITS_RANGE_MSG "\"}\n",
            splits);
        return 1;
    }
    if (max_key <= 0) max_key = 64;
    if (max_key > MAX_KEY_CEILING) {
        OUT("{\"error\":\"max_key %d exceeds ceiling %d — keys larger than this bloat slot_size; use a shorter key (UUIDs are 36B)\"}\n",
            max_key, MAX_KEY_CEILING);
        return 1;
    }

    if (pkr_slot_bound(&packed_ts.packed, (size_t)max_key, &packed_slot) != DEC_OK ||
        packed_slot > INT_MAX) {
        OUT("{\"error\":\"packed schema exceeds the maximum slot size\"}\n");
        return 1;
    }

    /* Parse + validate `indexes` into an in-memory list of (name, type) so
       we can:
         1. Reject unknown types / type-field mismatches upfront.
         2. Write `<obj>/indexes/index.conf` from the canonicalised list
            rather than re-parsing the JSON.

       Line format on disk is `name` (legacy → IT_BTREE) or `name:type`.
       Only user-declared indexes are created — there is no auto-default.
       (Bare `bool`/`enum` names still promote to bitmap via
       idx_should_auto_bitmap: a declared index with an automatic type.)
       Composite indexes (`f1+f2`) are btree-only in 2026.05.7. */
    struct ParsedIdx {
        char name[256];
        enum IndexType type;
        uint32_t max_values;   /* bitmap-only: 0 = default (BM_DEFAULT_MAX_VALUES) */
    };
    struct ParsedIdx pidx[MAX_FIELDS];
    int npidx = 0;

    /* Type token (the substring after the first ':') of the first field
       named fname, or NULL. First-name-match-wins: a duplicate field
       name resolves to its first declaration. */
    #define FIELD_TYPE_TOKEN(fname, fnlen)                                    \
        ({                                                                    \
            const char *_tok = NULL;                                          \
            for (int _i = 0; _i < nfields; _i++) {                            \
                const char *_c = strchr(field_specs[_i], ':');                \
                if (!_c) continue;                                            \
                int _nlen = (int)(_c - field_specs[_i]);                      \
                if (_nlen != (fnlen)) continue;                               \
                if (memcmp(field_specs[_i], (fname), _nlen) != 0) continue;   \
                _tok = _c + 1;                                                \
                break;                                                        \
            }                                                                 \
            _tok;                                                             \
        })
    /* The delimiter tail check is what keeps "timestamp" from matching
       "time"; an enum spec continues with '(' after the token, so it can
       never pass this check — FIELD_TYPE_PREFIX_IS covers it. */
    #define FIELD_TYPE_IS(fname, fnlen, expected_tname)                       \
        ({                                                                    \
            const char *_tok = FIELD_TYPE_TOKEN((fname), (fnlen));            \
            int _matched = 0;                                                 \
            if (_tok) {                                                       \
                size_t _elen = strlen(expected_tname);                        \
                if (strncmp(_tok, (expected_tname), _elen) == 0 &&            \
                    (_tok[_elen] == '\0' || _tok[_elen] == ':'))              \
                    _matched = 1;                                             \
            }                                                                 \
            _matched;                                                         \
        })
    #define FIELD_TYPE_PREFIX_IS(fname, fnlen, prefix)                        \
        ({                                                                    \
            const char *_tok = FIELD_TYPE_TOKEN((fname), (fnlen));            \
            int _matched = _tok != NULL &&                                    \
                           strncmp(_tok, (prefix), strlen(prefix)) == 0;      \
            _matched;                                                         \
        })

    if (indexes_json && indexes_json[0]) {
        const char *p=json_skip(indexes_json);
        if (*p == '[') {
            p++;
            while (*p) {
                p = json_skip(p);
                if (*p == ']') break;
                if (*p == ',') { p++; continue; }
                if (*p == '"') {
                    p++;
                    const char *istart = p;
                    while (*p && *p != '"') p++;
                    int ilen = (int)(p - istart);
                    if (*p == '"') p++;

                    if (ilen <= 0 || ilen >= 256) {
                        OUT("{\"error\":\"invalid index spec (empty or >255 chars)\"}\n");
                        return 1;
                    }
                    if (npidx >= MAX_FIELDS) {
                        OUT("{\"error\":\"too many index specs (max %d)\"}\n", MAX_FIELDS);
                        return 1;
                    }

                    char raw_spec[256];
                    memcpy(raw_spec, istart, ilen);
                    raw_spec[ilen] = '\0';

                    /* Canonical syntactic parse — same helper reindex uses
                       (config.c::parse_index_spec). Errors out on
                       unparsable `bitmap(N)`. */
                    ParsedIndexSpec ps;
                    if (parse_index_spec(raw_spec, &ps) != 0) {
                        OUT("{\"error\":\"invalid index spec \\\"%s\\\"\"}\n", raw_spec);
                        return 1;
                    }
                    /* Cap range check (semantic, not syntactic). */
                    if (ps.type == IT_BITMAP && ps.max_values != 0 &&
                        (ps.max_values < 2 || ps.max_values > BM_HARD_CEILING)) {
                        OUT("{\"error\":\"bitmap cap %u out of range [2, %u] in \\\"%s\\\"\"}\n",
                            ps.max_values, BM_HARD_CEILING, raw_spec);
                        return 1;
                    }
                    /* Composite indexes are btree-only in 2026.05.7. */
                    if (ps.is_composite && ps.type != IT_BTREE) {
                        OUT("{\"error\":\"composite indexes are btree-only (got \\\"%s\\\"); declare each field separately if you need bitmap/trigram\"}\n",
                            raw_spec);
                        return 1;
                    }

                    /* Walk the composite — validate every part exists and
                       that the field's storage type matches the index
                       type's contract. */
                    char check[256];
                    strncpy(check, ps.name, 255); check[255] = '\0';
                    char *_tok_save = NULL; char *tok = strtok_r(check, "+", &_tok_save);
                    while (tok) {
                        int tok_len = (int)strlen(tok);
                        int found = 0;
                        for (int i = 0; i < nfields; i++) {
                            const char *c = strchr(field_specs[i], ':');
                            int nlen = c ? (int)(c - field_specs[i]) : (int)strlen(field_specs[i]);
                            if (tok_len == nlen && memcmp(tok, field_specs[i], nlen) == 0) {
                                found = 1; break;
                            }
                        }
                        if (!found) {
                            OUT("{\"error\":\"index field \\\"%s\\\" not found in fields\"}\n", tok);
                            return 1;
                        }
                        if (!ps.is_composite) {
                            if (ps.type == IT_BITMAP) {
                                if (!FIELD_TYPE_IS(tok, tok_len, "bool") &&
                                    !FIELD_TYPE_IS(tok, tok_len, "varchar") &&
                                    !FIELD_TYPE_PREFIX_IS(tok, tok_len, "enum(")) {
                                    OUT("{\"error\":\"bitmap index requires bool, varchar or enum field (got \\\"%s\\\")\"}\n", tok);
                                    return 1;
                                }
                            } else if (ps.type == IT_TRIGRAM) {
                                if (!FIELD_TYPE_IS(tok, tok_len, "varchar")) {
                                    OUT("{\"error\":\"trigram index requires varchar field (got \\\"%s\\\")\"}\n", tok);
                                    return 1;
                                }
                            }
                        }
                        tok = strtok_r(NULL, "+", &_tok_save);
                    }

                    /* Auto-promote (single source of truth for the rule —
                       config.c::idx_should_auto_bitmap). Find this field's
                       FieldType from field_specs[], pass to the rule. For
                       FT_ENUM also pick the right bitmap cap: 1-byte enum
                       gets the default (256), 2-byte enum needs 65535 so
                       the dict can grow to the enum's full domain. */
                    if (!ps.is_composite) {
                        int fnlen2 = (int)strlen(ps.name);
                        for (int i = 0; i < nfields; i++) {
                            const char *c = strchr(field_specs[i], ':');
                            if (!c) continue;
                            int nl = (int)(c - field_specs[i]);
                            if (nl != fnlen2) continue;
                            if (memcmp(field_specs[i], ps.name, nl) != 0) continue;
                            TypedField tf = {0};
                            parse_field_type(c + 1, &tf);
                            if (idx_should_auto_bitmap(ps.had_explicit_type, tf.type)) {
                                ps.type = IT_BITMAP;
                            }
                            /* 2-byte enums need the full-domain cap whether the
                               bitmap came from a bare promote or an explicit
                               name:bitmap (explicit bitmap(N) overrides). */
                            if (ps.type == IT_BITMAP && tf.type == FT_ENUM &&
                                tf.enum_width == 2 && ps.max_values == 0) {
                                ps.max_values = 65535;
                            }
                            free_enum_values(&tf);
                            break;
                        }
                    }

                    strncpy(pidx[npidx].name, ps.name, sizeof(pidx[npidx].name) - 1);
                    pidx[npidx].name[sizeof(pidx[npidx].name) - 1] = '\0';
                    pidx[npidx].type = ps.type;
                    pidx[npidx].max_values = ps.max_values;
                    npidx++;
                } else p++;
            }
        }
    }

    #undef FIELD_TYPE_IS
    #undef FIELD_TYPE_PREFIX_IS
    #undef FIELD_TYPE_TOKEN

    /* All validation passed — invalidate caches (in case object is being recreated) */
    {
        /* Cache keys use the effective root <root>/<dir>; a recreated name
           must not inherit a dropped object's cached schema. */
        char inv_root[PATH_MAX];
        snprintf(inv_root, sizeof(inv_root), "%s/%s", db_root, dir);
        invalidate_idx_cache(inv_root, object);
        invalidate_schema_caches(inv_root, object);
    }
    char inv_path[PATH_MAX];
    snprintf(inv_path, sizeof(inv_path), "%s/%s/%s", db_root, dir, object);

    /* Now create on disk */
    char eff_root[PATH_MAX];
    snprintf(eff_root, sizeof(eff_root), "%s/%s", db_root, dir);

    char path[PATH_MAX];
    /* Slotcask uses keyfile_*.kf + stream_NNN/ created lazily by
       slotcask_open() below. */
    snprintf(path, sizeof(path), "%s/%s/metadata", eff_root, object);
    mkdirp(path);
    snprintf(path, sizeof(path), "%s/%s/indexes", eff_root, object);
    mkdirp(path);
    snprintf(path, sizeof(path), "%s/%s/files", eff_root, object);
    mkdirp(path);

    /* Write fields.conf */
    snprintf(path, sizeof(path), "%s/%s/fields.conf", eff_root, object);
    FILE *f = fopen(path, "w");
    if (!f) {
        OUT("{\"error\":\"cannot write fields.conf\"}\n");
        return 1;
    }
    int fields_ok = 1;
    for (int i = 0; i < nfields; i++)
        if (fprintf(f, "%s\n", field_specs[i]) < 0) fields_ok = 0;
    if (fflush(f) != 0 || fsync(fileno(f)) != 0) fields_ok = 0;
    if (fclose(f) != 0) fields_ok = 0;
    if (!fields_ok) {
        unlink(path);
        OUT("{\"error\":\"cannot write fields.conf\"}\n");
        return 1;
    }

    /* Streams count for slotcask: hardcoded by nproc at create time so subsequent
       opens use the same count (stream_id is on-disk in the keyfile entry). */
    int streams = slotcask_streams_for_nproc();

    /* Parse + validate auto_key_spec. Refuses cross-version invariants
       (uuid needs max_key>=16, seq needs max_key>=8). On AK_SEQ,
       pre-initialise the sequence file so the first `next` returns 1. */
    char auto_seq_name[128] = {0};
    int auto_key_kind = parse_auto_key_spec(auto_key_spec, auto_seq_name, sizeof(auto_seq_name));
    if (auto_key_kind < 0) return 1;  /* error already emitted */
    if (auto_key_kind == 1 && max_key < 16) {
        OUT("{\"error\":\"auto_key=uuid requires max_key>=16 (got %d)\"}\n", max_key);
        return 1;
    }
    if (auto_key_kind == 2 && max_key < 8) {
        OUT("{\"error\":\"auto_key=seq(...) requires max_key>=8 (got %d)\"}\n", max_key);
        return 1;
    }
    if (auto_key_kind == 2) {
        /* Pre-initialise the sequence file at 0 — first `next` returns 1.
           Use O_CREAT|O_EXCL so create-if-absent is one atomic syscall —
           the previous stat() + fopen("w") pattern was a TOCTOU race
           (CodeQL #89): an attacker who could win the gap between the
           two calls could swap the path target for a symlink and
           redirect the write. EEXIST is the silent no-op we want; any
           other errno is logged but non-fatal (sequence file is
           recoverable via reindex). */
        char seq_dir[PATH_MAX], seq_path[PATH_MAX];
        snprintf(seq_dir,  sizeof(seq_dir),  "%s/%s/%s/metadata/sequences", db_root, dir, object);
        snprintf(seq_path, sizeof(seq_path), "%s/%s", seq_dir, auto_seq_name);
        mkdirp(seq_dir);
        int sfd = open(seq_path, O_WRONLY | O_CREAT | O_EXCL, 0644);
        if (sfd >= 0) {
            (void)write(sfd, "0\n", 2);
            close(sfd);
        } else if (errno != EEXIST) {
            LOG_ERROR(LOG_SUB_CONFIG, "auto_key seq init: open(%s) failed: %s",
                    seq_path, strerror(errno));
        }
    }

    {
        /* Schema line: dir:object:splits:max_key:2:streams[:auto_key=...][:layout=packed].
           The literal `2` is the storage-version slot (kept for forward
           compatibility). Written by the shared schema.conf editor (locked,
           tmp + durable publish; a line that already exists is left alone).
           A hard failure removes the fields.conf written above so a retry
           starts clean. rc 1 (line visible, parent sync unconfirmed)
           proceeds as created: unlinking fields.conf there would leave a
           stale line. */
        char extra[192];
        extra[0] = '\0';
        if (auto_key_kind == 1)
            snprintf(extra, sizeof(extra), ":auto_key=uuid");
        else if (auto_key_kind == 2)
            snprintf(extra, sizeof(extra), ":auto_key=seq(%s)", auto_seq_name);
        {
            size_t el = strlen(extra);
            snprintf(extra + el, sizeof(extra) - el, ":layout=packed");
        }
        SchemaConfSpec cspec = { .splits = splits, .max_key = max_key,
                                 .streams = streams, .tail = extra };
        int crc = schema_conf_edit(db_root, SCO_ADD_IF_ABSENT, dir, object, &cspec);
        if (crc < 0) {
            snprintf(path, sizeof(path), "%s/%s/fields.conf", eff_root, object);
            unlink(path);
            OUT("{\"error\":\"cannot write schema.conf\"}\n");
            return 1;
        }
        if (crc > 0)
            LOG_ERROR(LOG_SUB_CONFIG,
                      "CREATE-OBJECT %s/%s: schema.conf line visible but parent-dir sync failed",
                      dir, object);
    }

    /* Register the tenant dir in dirs.conf if missing, then reload the in-memory set */
    char dirs_path[PATH_MAX];
    snprintf(dirs_path, sizeof(dirs_path), "%s/dirs.conf", db_root);
    int dir_listed = 0;
    f = fopen(dirs_path, "r");
    if (f) {
        char line[256];
        size_t dlen = strlen(dir);
        while (fgets(line, sizeof(line), f)) {
            line[strcspn(line, "\r\n")] = '\0';
            if (strlen(line) == dlen && memcmp(line, dir, dlen) == 0) { dir_listed = 1; break; }
        }
        fclose(f);
    }
    if (!dir_listed) {
        f = fopen(dirs_path, "a");
        if (f) { fprintf(f, "%s\n", dir); fclose(f); }
    }
    load_dirs();

    /* Create the on-disk layout (keyfile_*.kf + stream_NNN/) so the object is
       immediately usable. slotcask_open is idempotent — recovery semantics
       handle a re-open if we crash partway. */
    {
        char obj_data_dir[PATH_MAX];
        snprintf(obj_data_dir, sizeof(obj_data_dir), "%s/%s", eff_root, object);
        /* slot_size includes the 24B per-record inline header. */
        int slot_size = (int)packed_slot;
        SlotcaskDb sdb;
        if (slotcask_open(&sdb, obj_data_dir, splits, streams, slot_size) != 0) {
            OUT("{\"error\":\"slotcask_open failed for %s/%s\"}\n", dir, object);
            return 1;
        }
        slotcask_close(&sdb);
    }

    /* Write index.conf from the parsed list — exactly the user-declared
       indexes, nothing else. Line format is `name`
       for btree (back-compat with pre-2026.05.7 readers), `name:type` for
       trigram, or `name:bitmap[(N)]` where the (N) is only emitted when a
       non-default cap was declared. */
    if (npidx > 0) {
        snprintf(path, sizeof(path), "%s/%s/indexes/index.conf", eff_root, object);
        f = fopen(path, "w");
        if (f) {
            for (int i = 0; i < npidx; i++) {
                switch (pidx[i].type) {
                    case IT_BTREE:
                        fprintf(f, "%s\n", pidx[i].name);
                        break;
                    case IT_BITMAP:
                        if (pidx[i].max_values && pidx[i].max_values != BM_DEFAULT_MAX_VALUES) {
                            fprintf(f, "%s:bitmap(%u)\n", pidx[i].name, pidx[i].max_values);
                        } else {
                            fprintf(f, "%s:bitmap\n", pidx[i].name);
                        }
                        break;
                    case IT_TRIGRAM:
                        fprintf(f, "%s:trigram\n", pidx[i].name);
                        break;
                }
            }
            fclose(f);
        }
    }

    /* Materialize bitmap shard files NOW so each file's header carries
       the declared cap (default or override). Empty at create-time;
       CRUD maintains bits on insert/update/delete, reindex backfills
       any records that pre-existed the field. Per declared bitmap field,
       create `splits` per-data-shard files.

       Fan out via parallel_for: flatten (bitmap-field × shard) into one
       task array, then let the thread pool do the ftruncate+mmap calls
       concurrently.  At 256 splits × 1 bool field this is 256 independent
       file-creates that previously ran serially (~2.4 s cold). */
    {
        int slots_per_shard = (int)slotcask_default_slots_for_splits(splits);

        /* First pass: count tasks so we can size the array exactly. */
        int total_bm_tasks = 0;
        for (int i = 0; i < npidx; i++) {
            if (pidx[i].type != IT_BITMAP) continue;
            if (strchr(pidx[i].name, '+')) continue;
            total_bm_tasks += splits;
        }

        if (total_bm_tasks > 0) {
            CreateBmArg *bm_args = malloc((size_t)total_bm_tasks * sizeof(CreateBmArg));
            if (!bm_args) {
                OUT("{\"error\":\"OOM building bitmap prealloc task list\"}\n");
                return 1;
            }
            int idx = 0;
            for (int i = 0; i < npidx; i++) {
                if (pidx[i].type != IT_BITMAP) continue;
                if (strchr(pidx[i].name, '+')) continue;

                /* Find field's storage type to set the bool fast-path flag. */
                int is_bool = 0;
                int fnlen = (int)strlen(pidx[i].name);
                for (int j = 0; j < nfields; j++) {
                    const char *fc = strchr(field_specs[j], ':');
                    if (!fc) continue;
                    int jlen = (int)(fc - field_specs[j]);
                    if (jlen != fnlen) continue;
                    if (memcmp(field_specs[j], pidx[i].name, fnlen) != 0) continue;
                    if (strncmp(fc + 1, "bool", 4) == 0 &&
                        (fc[5] == '\0' || fc[5] == ':')) {
                        is_bool = 1;
                    }
                    break;
                }

                for (int s = 0; s < splits; s++) {
                    bm_build_path(bm_args[idx].path, sizeof(bm_args[idx].path),
                                  eff_root, object, pidx[i].name, s);
                    bm_args[idx].slots_per_shard = slots_per_shard;
                    bm_args[idx].is_bool         = is_bool;
                    bm_args[idx].max_values      = pidx[i].max_values;
                    idx++;
                }
            }
            parallel_for(create_bm_worker, bm_args, total_bm_tasks, sizeof(CreateBmArg));
            free(bm_args);
        }
    }

    LOG_AUDIT(LOG_SUB_CONFIG, "CREATE-OBJECT %s/%s: splits=%d max_key=%d fields=%d streams=%d",
            dir, object, splits, max_key, nfields, streams);
    OUT("{\"status\":\"created\",\"object\":\"%s\",\"dir\":\"%s\",\"splits\":%d,\"max_key\":%d,\"value_size\":%d,\"fields\":%d,\"storage_version\":2,\"streams\":%d}\n",
        object, dir, splits, max_key, total_value_size, nfields, streams);
    return 0;
}

/* ========== DROP OBJECT ==========
   Removes everything for an object: data/ metadata/ indexes/ files/ dirs,
   fields.conf, indexes/index.conf, the schema.conf entry, and invalidates
   every in-memory cache that might hold state for it. Idempotent with
   if_exists=1 — returns {"status":"not_found"} instead of an error.

   The drop is journalled so a crash at any point either leaves the object
   whole or completes the drop (never a tree with no schema.conf line, which
   would make create-object answer "already exists" forever, nor a dead
   line that resurrects into the next create of the name):

     1. write $DB_ROOT/.trash/<nonce>.drop (tmp + rename, fsynced): the
        intent, recording the tree's st_dev/st_ino and fields.conf's st_ino
     2. invalidate caches
     3. strip the schema.conf line (shared editor; failure aborts the drop
        with the tree untouched)
     4. rename the tree into .trash/ (in-place rmrf if the rename fails)
     5. rmrf the trash entry
     6. unlink the intent (kept when step 3 reported rc 1, so a restart can
        re-sync the parent directory)

   drop_recover_all() replays a leftover intent forward at startup. */

#ifdef TEST_BUILD
static _Atomic unsigned g_drop_fail_mask;
static _Atomic int g_drop_exit_after;
void drop_test_exit_after_step(int n) {
    atomic_store_explicit(&g_drop_exit_after, n > 0 ? n : 0, memory_order_release);
}
void drop_test_fail_steps(const char *csv) {
    unsigned mask = 0;
    for (const char *p = csv; p && *p; ) {
        if (*p >= '1' && *p <= '9') mask |= 1u << (*p - '0');
        while (*p && *p != ',') p++;
        if (*p == ',') p++;
    }
    atomic_store_explicit(&g_drop_fail_mask, mask, memory_order_release);
}
static int drop_step_fails(int step) {
    return (atomic_load_explicit(&g_drop_fail_mask, memory_order_acquire) >> step) & 1u;
}
static void drop_step_done(int step) {
    if (atomic_load_explicit(&g_drop_exit_after, memory_order_acquire) == step) raise(SIGKILL); /* real crash: _exit() runs TSan finalization and reports a thread leak */
}
#else
#define drop_step_fails(step) 0
#define drop_step_done(step) ((void)0)
#endif

#define DROP_TRASH_DIR ".trash"

typedef struct {
    unsigned long long dev, ino, fields_ino;
    char dir[256];
    char object[256];
    char trashname[640];
} DropIntent;

/* `v1\t<dev>\t<ino>\t<fields_ino>\t<dir>\t<object>\t<trashname>\n`. Tab-
   separated because object names may contain spaces (control chars are
   refused in names). Returns 0, or -1 for anything that is not a valid
   intent (including a trashname that could escape .trash). */
static int drop_intent_parse(char *text, DropIntent *out) {
    text[strcspn(text, "\r\n")] = '\0';
    char *f[7];
    char *p = text;
    for (int i = 0; i < 7; i++) {
        f[i] = p;
        char *t = strchr(p, '\t');
        if (i < 6) {
            if (!t) return -1;
            *t = '\0';
            p = t + 1;
        } else if (t) {
            return -1;
        }
    }
    if (strcmp(f[0], "v1") != 0) return -1;
    char *end;
    errno = 0;
    out->dev = strtoull(f[1], &end, 10); if (errno || *end || !f[1][0]) return -1;
    out->ino = strtoull(f[2], &end, 10); if (errno || *end || !f[2][0]) return -1;
    out->fields_ino = strtoull(f[3], &end, 10); if (errno || *end || !f[3][0]) return -1;
    if (!dir_name_ok(f[4]) || !is_valid_object(f[5])) return -1;
    if (strlen(f[4]) >= sizeof(out->dir) || strlen(f[5]) >= sizeof(out->object) ||
        strlen(f[6]) >= sizeof(out->trashname)) return -1;
    snprintf(out->dir, sizeof(out->dir), "%s", f[4]);
    snprintf(out->object, sizeof(out->object), "%s", f[5]);
    snprintf(out->trashname, sizeof(out->trashname), "%s", f[6]);
    /* Single path component, prefixed with this object's name. */
    char want[600];
    int wl = snprintf(want, sizeof(want), "%s-%s-", out->dir, out->object);
    if (strchr(out->trashname, '/') || wl <= 0 || wl >= (int)sizeof(want) ||
        strncmp(out->trashname, want, (size_t)wl) != 0 ||
        out->trashname[wl] == '\0') return -1;
    return 0;
}

/* Read a small text file (an intent) whole; NULL on any failure. */
static char *drop_read_small(const char *path) {
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return NULL;
    char buf[2048];
    ssize_t n = read(fd, buf, sizeof(buf) - 1);
    close(fd);
    if (n <= 0) return NULL;
    buf[n] = '\0';
    return strdup(buf);
}

/* Write the intent durably. 0 on success, -1 on failure (nothing changed
   that a later drop or a startup sweep would not clean up). */
static int drop_intent_write(const char *db_root, const DropIntent *in,
                             const char *nonce, char *intent_path, size_t ipsz) {
    char trash[PATH_MAX], tmp[PATH_MAX];
    snprintf(trash, sizeof(trash), "%s/%s", db_root, DROP_TRASH_DIR);
    if (snprintf(intent_path, ipsz, "%s/%s.drop", trash, nonce) >= (int)ipsz ||
        snprintf(tmp, sizeof(tmp), "%s/%s.drop.tmp", trash, nonce) >= (int)sizeof(tmp))
        return -1;
    int created = 0;
    if (mkdir(trash, 0700) == 0) created = 1;
    else if (errno != EEXIST) return -1;

    int fd = open(tmp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0) return -1;
    char body[1400];
    int n = snprintf(body, sizeof(body), "v1\t%llu\t%llu\t%llu\t%s\t%s\t%s\n",
                     in->dev, in->ino, in->fields_ino, in->dir, in->object, in->trashname);
    int ok = n > 0 && n < (int)sizeof(body) && write(fd, body, (size_t)n) == n &&
             fsync(fd) == 0;
    if (close(fd) != 0) ok = 0;
    if (!ok || rename(tmp, intent_path) != 0 || fsync_dir(trash) != 0 ||
        (created && fsync_dir(db_root) != 0)) {
        unlink(tmp);
        unlink(intent_path);
        return -1;
    }
    return 0;
}

/* Remove every intent naming dir/object (cmd_create_object calls this so a
   stale intent can never act on the object it is about to create). Returns
   0, or -1 when a matching intent could not be removed or .trash could not
   be synced. */
static int drop_intents_remove_for(const char *db_root, const char *dir,
                                   const char *object) {
    char trash[PATH_MAX];
    snprintf(trash, sizeof(trash), "%s/%s", db_root, DROP_TRASH_DIR);
    DIR *d = opendir(trash);
    if (!d) return errno == ENOENT ? 0 : -1;
    int removed = 0, rc = 0;
    for (struct dirent *e = readdir(d); e; e = readdir(d)) {
        size_t l = strlen(e->d_name);
        if (l < 6 || strcmp(e->d_name + l - 5, ".drop") != 0) continue;
        char path[PATH_MAX];
        snprintf(path, sizeof(path), "%s/%s", trash, e->d_name);
        char *text = drop_read_small(path);
        if (!text) continue;
        DropIntent in;
        int ok = drop_intent_parse(text, &in) == 0 &&
                 !strcmp(in.dir, dir) && !strcmp(in.object, object);
        free(text);
        if (!ok) continue;
        /* A tree still on disk means an earlier drop did not finish removing
           it: creating over it would resurrect its shards. Keep the intent
           (startup replay completes the drop) and refuse. */
        char tree[PATH_MAX];
        struct stat ts;
        snprintf(tree, sizeof(tree), "%s/%s/%s", db_root, dir, object);
        if (lstat(tree, &ts) == 0) { closedir(d); errno = EBUSY; return -1; }
        if (errno != ENOENT) { int le = errno; closedir(d); errno = le; return -1; }
        if (unlink(path) != 0 && errno != ENOENT) rc = -1;
        else removed = 1;
    }
    closedir(d);
    if (removed && fsync_dir(trash) != 0) rc = -1;
    return rc;
}

int cmd_drop_object(const char *db_root, const char *dir, const char *object,
                    int if_exists) {
    if (!dir || !dir[0]) {
        OUT("{\"error\":\"dir is required\"}\n");
        return 1;
    }
    if (!object || !object[0]) {
        OUT("{\"error\":\"object is required\"}\n");
        return 1;
    }

    if (!dir_name_ok(dir)) {
        OUT("{\"error\":\"invalid dir name (no /,\\\\, :, leading dot, control chars; max 64 bytes)\"}\n");
        return 1;
    }

    char obj_dir[PATH_MAX];
    snprintf(obj_dir, sizeof(obj_dir), "%s/%s/%s", db_root, dir, object);
    struct stat st;
    if (stat(obj_dir, &st) != 0 || !S_ISDIR(st.st_mode)) {
        if (if_exists) {
            OUT("{\"status\":\"not_found\",\"dir\":\"%s\",\"object\":\"%s\"}\n",
                dir, object);
            return 0;
        }
        OUT("{\"error\":\"object not found\",\"dir\":\"%s\",\"object\":\"%s\"}\n",
            dir, object);
        return 1;
    }

    char eff_obj[PATH_MAX];
    snprintf(eff_obj, sizeof(eff_obj), "%s/%s", dir, object);
    char eff_root[PATH_MAX];
    snprintf(eff_root, sizeof(eff_root), "%s/%s", db_root, dir);

    /* Step 1: durable intent. */
    static _Atomic unsigned drop_counter;
    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    char nonce[96];
    snprintf(nonce, sizeof(nonce), "%x-%llx-%x", (unsigned)getpid(),
             (unsigned long long)now.tv_sec * 1000000000ULL + (unsigned long long)now.tv_nsec,
             atomic_fetch_add(&drop_counter, 1));
    DropIntent in;
    memset(&in, 0, sizeof(in));
    in.dev = (unsigned long long)st.st_dev;
    in.ino = (unsigned long long)st.st_ino;
    {
        char fpath[PATH_MAX];
        struct stat fst;
        snprintf(fpath, sizeof(fpath), "%s/fields.conf", obj_dir);
        in.fields_ino = stat(fpath, &fst) == 0 ? (unsigned long long)fst.st_ino : 0;
    }
    snprintf(in.dir, sizeof(in.dir), "%s", dir);
    snprintf(in.object, sizeof(in.object), "%s", object);
    snprintf(in.trashname, sizeof(in.trashname), "%s-%s-%s", dir, object, nonce);
    char intent_path[PATH_MAX], trash_entry[PATH_MAX];
    if (drop_step_fails(1) ||
        drop_intent_write(db_root, &in, nonce, intent_path, sizeof(intent_path)) != 0) {
        LOG_ERROR(LOG_SUB_CONFIG, "DROP-OBJECT %s/%s: cannot record intent: %s",
                  dir, object, strerror(errno));
        OUT("{\"error\":\"drop failed: cannot record intent\"}\n");
        return 1;
    }
    snprintf(trash_entry, sizeof(trash_entry), "%s/%s/%s", db_root, DROP_TRASH_DIR, in.trashname);
    drop_step_done(1);

    /* Step 2: caches. */
    /* The schema/idx caches are keyed by the effective root <root>/<dir>. */
    slotcask_registry_invalidate(eff_root, object);
    invalidate_idx_cache(eff_root, object);
    invalidate_schema_caches(eff_root, object);
    counts_invalidate(eff_root, object);
    drop_step_done(2);

    /* Step 3: record the drop before touching the tree. A failure here
       leaves the tree untouched and the object usable. */
    int src = drop_step_fails(3) ? -1 : schema_conf_edit(db_root, SCO_REMOVE, dir, object, NULL);
    if (src < 0) {
        int e = errno;
        LOG_ERROR(LOG_SUB_CONFIG, "DROP-OBJECT %s/%s: schema.conf strip failed: %s",
                  dir, object, strerror(e));
        if (unlink(intent_path) != 0)
            LOG_ERROR(LOG_SUB_CONFIG, "DROP-OBJECT %s/%s: cannot remove intent %s: %s",
                      dir, object, intent_path, strerror(errno));
        else {
            /* Make the removal durable: a resurrected intent would make the
               next start's replay drop an object the client was told was kept. */
            char trash_dir[PATH_MAX];
            snprintf(trash_dir, sizeof(trash_dir), "%s/%s", db_root, DROP_TRASH_DIR);
            if (fsync_dir(trash_dir) != 0)
                LOG_ERROR(LOG_SUB_CONFIG, "DROP-OBJECT %s/%s: cannot sync %s: %s",
                          dir, object, trash_dir, strerror(errno));
        }
        OUT("{\"error\":\"drop failed: cannot update schema.conf\"}\n");
        return 1;
    }
    drop_step_done(3);

    /* From here the line is gone, so the drop completes (or startup replay
       finishes it); the reply is "dropped" regardless. */
    /* Step 4: move the tree out of the namespace; in-place rmrf if that fails. */
    int moved = !drop_step_fails(4) && rename(obj_dir, trash_entry) == 0;
    if (moved) {
        char trash[PATH_MAX];
        snprintf(trash, sizeof(trash), "%s/%s", db_root, DROP_TRASH_DIR);
        if (fsync_dir(trash) != 0 || fsync_dir(eff_root) != 0)
            LOG_WARN(LOG_SUB_CONFIG, "DROP-OBJECT %s/%s: directory sync after rename failed: %s",
                     dir, object, strerror(errno));
    } else {
        LOG_WARN(LOG_SUB_CONFIG, "DROP-OBJECT %s/%s: rename to .trash failed (%s); removing in place",
                 dir, object, strerror(errno));
        rmrf(obj_dir);
        (void)fsync_dir(eff_root);
    }
    drop_step_done(4);

    /* Step 5. The tree is gone: drop whatever a background reader cached in
       the meantime so a re-created name starts from disk. */
    if (moved) rmrf(trash_entry);
    invalidate_idx_cache(eff_root, object);
    invalidate_schema_caches(eff_root, object);
    drop_step_done(5);

    /* Step 6: retire the intent. Kept after an rc-1 strip (the line change
       is visible but its parent sync is unconfirmed): the next start's
       replay re-syncs, then removes it. */
    struct stat left;
    int tree_gone = lstat(obj_dir, &left) != 0 && errno == ENOENT;
    if (!tree_gone)
        LOG_ERROR(LOG_SUB_CONFIG,
                  "DROP-OBJECT %s/%s: tree not fully removed; keeping intent %s for startup replay",
                  dir, object, intent_path);
    if (src == 0 && tree_gone) {
        if (drop_step_fails(6) || unlink(intent_path) != 0)
            LOG_ERROR(LOG_SUB_CONFIG,
                      "DROP-OBJECT %s/%s: cannot remove intent %s; startup replay will",
                      dir, object, intent_path);
    }
    drop_step_done(6);

    LOG_AUDIT(LOG_SUB_CONFIG, "DROP-OBJECT %s/%s", dir, object);
    OUT("{\"status\":\"dropped\",\"dir\":\"%s\",\"object\":\"%s\"}\n", dir, object);
    return 0;
}

/* Startup replay of the drop journal; see the comment above cmd_drop_object.
   Runs under the single-instance lock, before any other recovery touches an
   object. The identity decision gates every step: only a tree that still is
   the one the intent recorded is stripped/moved/removed; a same-named newer
   object is left alone. Returns 0, or -1 when the journal cannot be trusted
   or finished (start is refused, see docs/reference/error-codes.md). */
static int drop_replay_one(const char *db_root, const char *trash, const char *name) {
    char ipath[PATH_MAX];
    snprintf(ipath, sizeof(ipath), "%s/%s", trash, name);
    char *text = drop_read_small(ipath);
    DropIntent in;
    if (!text || drop_intent_parse(text, &in) != 0) {
        free(text);
        LOG_ERROR(LOG_SUB_CONFIG, "DROP-RECOVER: unreadable or malformed drop intent %s", ipath);
        fprintf(stderr, "shard-db: DROP-RECOVER: malformed drop intent %s; "
                        "inspect it and remove it by hand\n", ipath);
        return -1;
    }
    free(text);

    char tree[PATH_MAX], fpath[PATH_MAX], entry[PATH_MAX];
    snprintf(tree, sizeof(tree), "%s/%s/%s", db_root, in.dir, in.object);
    snprintf(fpath, sizeof(fpath), "%s/fields.conf", tree);
    snprintf(entry, sizeof(entry), "%s/%s", trash, in.trashname);

    struct stat ts;
    int present = lstat(tree, &ts) == 0;
    if (!present && errno != ENOENT) {
        LOG_ERROR(LOG_SUB_CONFIG, "DROP-RECOVER %s/%s: cannot stat tree: %s",
                  in.dir, in.object, strerror(errno));
        fprintf(stderr, "shard-db: DROP-RECOVER %s/%s: cannot stat tree: %s\n",
                in.dir, in.object, strerror(errno));
        return -1;
    }
    int match = 0;
    if (present && S_ISDIR(ts.st_mode) && (unsigned long long)ts.st_dev == in.dev &&
        (unsigned long long)ts.st_ino == in.ino) {
        struct stat fst;
        if (stat(fpath, &fst) != 0) {
            if (errno != ENOENT) {
                LOG_ERROR(LOG_SUB_CONFIG, "DROP-RECOVER %s/%s: cannot stat fields.conf: %s",
                          in.dir, in.object, strerror(errno));
                fprintf(stderr, "shard-db: DROP-RECOVER %s/%s: cannot stat fields.conf: %s\n",
                        in.dir, in.object, strerror(errno));
                return -1;
            }
            match = 1;
        } else match = (unsigned long long)fst.st_ino == in.fields_ino;
    }

    if (!present || match) {
        if (schema_conf_edit(db_root, SCO_REMOVE, in.dir, in.object, NULL) < 0) {
            LOG_ERROR(LOG_SUB_CONFIG, "DROP-RECOVER %s/%s: cannot strip schema.conf line: %s",
                      in.dir, in.object, strerror(errno));
            fprintf(stderr, "shard-db: DROP-RECOVER %s/%s: cannot update schema.conf: %s\n",
                    in.dir, in.object, strerror(errno));
            return -1;
        }
        if (match) {
            if (rename(tree, entry) != 0) rmrf(tree);
            struct stat gone;
            if (lstat(tree, &gone) == 0) {
                LOG_ERROR(LOG_SUB_CONFIG, "DROP-RECOVER %s/%s: cannot remove the object tree", in.dir, in.object);
                fprintf(stderr, "shard-db: DROP-RECOVER %s/%s: cannot remove the object tree\n",
                        in.dir, in.object);
                return -1;
            }
            char eff[PATH_MAX];
            snprintf(eff, sizeof(eff), "%s/%s", db_root, in.dir);
            (void)fsync_dir(eff);
        }
        LOG_WARN(LOG_SUB_CONFIG, "DROP-RECOVER %s/%s: completed an interrupted drop",
                 in.dir, in.object);
    } else {
        LOG_WARN(LOG_SUB_CONFIG,
                 "DROP-RECOVER %s/%s: stale drop intent for an older object; newer object left untouched",
                 in.dir, in.object);
    }
    rmrf(entry);
    if (unlink(ipath) != 0 && errno != ENOENT)
        LOG_WARN(LOG_SUB_CONFIG, "DROP-RECOVER: cannot remove intent %s: %s", ipath, strerror(errno));
    return 0;
}

int drop_recover_all(const char *db_root) {
    char path[PATH_MAX];

    /* schema.conf.tmp.<pid> from an interrupted editor publish never
       committed: delete it. */
    DIR *rd = opendir(db_root);
    if (rd) {
        for (struct dirent *e = readdir(rd); e; e = readdir(rd)) {
            if (strncmp(e->d_name, "schema.conf.tmp.", 16) != 0) continue;
            snprintf(path, sizeof(path), "%s/%s", db_root, e->d_name);
            unlink(path);
        }
        closedir(rd);
    }

    char trash[PATH_MAX];
    snprintf(trash, sizeof(trash), "%s/%s", db_root, DROP_TRASH_DIR);
    DIR *d = opendir(trash);
    if (!d) return errno == ENOENT ? 0 : -1;

    char **names = NULL;
    size_t n = 0, cap = 0;
    for (struct dirent *e = readdir(d); e; e = readdir(d)) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
        if (n == cap) {
            size_t nc = cap ? cap * 2 : 16;
            char **nn = realloc(names, nc * sizeof(*names));
            if (!nn) { closedir(d); goto fail_oom; }
            names = nn; cap = nc;
        }
        names[n] = strdup(e->d_name);
        if (!names[n]) { closedir(d); goto fail_oom; }
        n++;
    }
    closedir(d);

    int rc = 0;
    /* Torn intent writes never committed. */
    for (size_t i = 0; i < n; i++) {
        size_t l = strlen(names[i]);
        if (l > 9 && !strcmp(names[i] + l - 9, ".drop.tmp")) {
            snprintf(path, sizeof(path), "%s/%s", trash, names[i]);
            unlink(path);
        }
    }
    /* Intents first, then everything left over is an orphan. */
    for (size_t i = 0; i < n && rc == 0; i++) {
        size_t l = strlen(names[i]);
        if (l > 5 && !strcmp(names[i] + l - 5, ".drop"))
            rc = drop_replay_one(db_root, trash, names[i]);
    }
    if (rc == 0) {
        for (size_t i = 0; i < n; i++) {
            size_t l = strlen(names[i]);
            if (l > 5 && !strcmp(names[i] + l - 5, ".drop")) continue;
            if (l > 9 && !strcmp(names[i] + l - 9, ".drop.tmp")) continue;
            snprintf(path, sizeof(path), "%s/%s", trash, names[i]);
            rmrf(path);
        }
        (void)fsync_dir(trash);
    }
    for (size_t i = 0; i < n; i++) free(names[i]);
    free(names);
    return rc;

fail_oom:
    for (size_t i = 0; i < n; i++) free(names[i]);
    free(names);
    return -1;
}

/* List the objects under a tenant. Reads schema.conf for entries that begin
   with "<dir>:". Used by shard-cli's tenant browser. */
int cmd_list_objects(const char *db_root, const char *dir) {
    if (!dir || !dir[0]) { OUT("{\"error\":\"dir is required\"}\n"); return 1; }
    if (!is_valid_dir(dir)) {
        OUT("{\"error\":\"unknown dir\",\"dir\":\"%s\"}\n", dir);
        return 1;
    }

    char schema_path[PATH_MAX];
    snprintf(schema_path, sizeof(schema_path), "%s/schema.conf", db_root);
    FILE *f = fopen(schema_path, "r");
    OUT("{\"dir\":\"%s\",\"objects\":[", dir);
    if (f) {
        char prefix[512];
        int plen = snprintf(prefix, sizeof(prefix), "%s:", dir);
        char line[1024];
        int printed = 0;
        while (fgets(line, sizeof(line), f)) {
            if (line[0] == '#' || line[0] == '\n') continue;
            if (strncmp(line, prefix, (size_t)plen) != 0) continue;
            const char *name_start = line + plen;
            const char *name_end = strchr(name_start, ':');
            if (!name_end || name_end == name_start) continue;
            OUT("%s\"%.*s\"", printed ? "," : "",
                (int)(name_end - name_start), name_start);
            printed++;
        }
        fclose(f);
    }
    OUT("]}\n");
    return 0;
}


/* Describe an object: schema (typed fields), indexes, splits, max_key, max_value,
   live record_count. Used by shard-cli to populate criteria builders + table
   headers without forcing the caller to read the on-disk fields.conf. */
int cmd_describe_object(const char *db_root, const char *dir, const char *object) {
    if (!dir || !dir[0])    { OUT("{\"error\":\"dir is required\"}\n"); return 1; }
    if (!object || !object[0]) { OUT("{\"error\":\"object is required\"}\n"); return 1; }

    char obj_root[PATH_MAX];
    snprintf(obj_root, sizeof(obj_root), "%s/%s/%s", db_root, dir, object);
    struct stat st;
    if (stat(obj_root, &st) != 0 || !S_ISDIR(st.st_mode)) {
        OUT("{\"error\":\"object not found\",\"dir\":\"%s\",\"object\":\"%s\"}\n",
            dir, object);
        return 1;
    }

    /* load_schema / load_typed_schema take an `effective_root` (db_root/dir)
       and the bare object name as separate args. eff_obj kept around for
       get_live_count which uses the joined form. */
    char effective_root[PATH_MAX];
    snprintf(effective_root, sizeof(effective_root), "%s/%s", db_root, dir);
    char eff_obj[PATH_MAX];
    snprintf(eff_obj, sizeof(eff_obj), "%s/%s", dir, object);

    Schema sch = load_schema(effective_root, object);
    errno = 0;
    TypedSchema *ts = load_typed_schema(effective_root, object);
    int ts_err = ts ? 0 : errno;

    char *fields_json=typed_schema_fields_json(effective_root,object,ts,g_query_buffer_max_bytes);
    if(!fields_json&&(ts_err==EBADMSG||errno==EBADMSG)){
        OUT_ERR_ESC("{\"error\":\"fields.conf contains a NUL byte; object [%s] is refused until the file is repaired\"}\n",object);
        return 1;}
    if(!fields_json){OUT("{\"error\":\"invalid or unreadable schema declaration\"}\n");return 1;}
    size_t used=strlen(fields_json)+1;
    char *indexes_json=used<g_query_buffer_max_bytes?
        typed_schema_indexes_json(effective_root,object,g_query_buffer_max_bytes-used):NULL;
    if(!indexes_json){free(fields_json);OUT("{\"error\":\"invalid or unreadable index declaration\"}\n");return 1;}
    OUT("{\"dir\":\"%s\",\"object\":\"%s\",\"splits\":%d,\"max_key\":%d,\"max_value\":%d,\"slot_size\":%d,\"fields\":%s",
        dir,object,sch.splits,sch.max_key,sch.max_value,sch.slot_size,fields_json);
    free(fields_json);
    OUT(",\"streams\":%d,\"declaration_layout\":\"packed\"",sch.streams);
    if(sch.auto_key!=AK_NONE){
        char automatic[300];
        if(sch.auto_key==AK_UUID)snprintf(automatic,sizeof(automatic),"uuid");
        else snprintf(automatic,sizeof(automatic),"seq(%s)",sch.auto_key_seq_name);
        OUT(",\"auto_key\":");
        if(schema_wire_quote(g_out?g_out:stdout,automatic,strlen(automatic))){free(indexes_json);return 1;}
    }

    OUT(",\"indexes\":%s",indexes_json);free(indexes_json);

    long long rc_count = get_live_count_ll(db_root, eff_obj);
    OUT(",\"record_count\":%lld}\n", rc_count);
    return 0;
}
