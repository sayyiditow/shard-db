/* Output panels: text view, JSON object as kv-pairs, JSON array as table,
   live stats refresh, describe-object helper, criteria builder.

   Tiny JSON parser tailored to shard-db response shapes — handles strings,
   numbers, booleans, null, nested objects/arrays. Not RFC 8259 perfect; enough
   for menu population and result display. */

#define _GNU_SOURCE
#include "cli.h"

#include <stdarg.h>
#include <unistd.h>

/* ============================================================
   Tiny JSON parser
   ============================================================ */

/* Decode a JSON string slice into out (see cli_json_unescape). */
static void json_string_into(const char *vstart, size_t vlen, char *out, size_t out_sz) {
    cli_json_unescape(vstart, vlen, out, out_sz);
}

/* Object key slice (no quotes, escapes intact) -> malloc'd decoded text. */
static char *key_dup(const char *ks, size_t kl) {
    char *tmp = malloc(kl + 3);
    if (!tmp) return NULL;
    tmp[0] = '"'; memcpy(tmp + 1, ks, kl); tmp[kl + 1] = '"'; tmp[kl + 2] = '\0';
    char *out = cli_json_unescape_alloc(tmp, kl + 2);
    free(tmp);
    return out;
}

/* A value slice as display text: strings decoded, anything else verbatim. */
static char *cell_from_json(const char *v, size_t vl) {
    if (vl > 0 && v[0] == '"') return cli_json_unescape_alloc(v, vl);
    char *c = malloc(vl + 1);
    if (!c) return NULL;
    memcpy(c, v, vl);
    c[vl] = '\0';
    return c;
}

/* Line index of a text body: *n lines, starts[i] .. starts[i+1] (starts has n+1
   entries, the last is the body length). NULL on OOM. */
static int *split_lines(const char *body, int *n_out) {
    size_t blen = strlen(body), n = 1;
    for (size_t i = 0; i < blen; i++) if (body[i] == '\n') n++;
    int *st = malloc((n + 1) * sizeof(int));
    if (!st) return NULL;
    size_t k = 0;
    st[k++] = 0;
    for (size_t i = 0; i < blen; i++) if (body[i] == '\n') st[k++] = (int)i + 1;
    st[k] = (int)blen;
    *n_out = (int)n;
    return st;
}

/* Iterate elements of a JSON array slice (vstart includes the [ ]). Calls
   cb for each element with its verbatim slice. Stops when cb returns nonzero. */
static void json_array_iter(const char *vstart, size_t vlen,
                            int (*cb)(const char *elem, size_t len, void *ctx),
                            void *ctx) {
    if (vlen < 2 || vstart[0] != '[') return;
    const char *p = vstart + 1;
    const char *end = vstart + vlen - 1; /* points at closing ] */
    while (p < end) {
        p = cli_json_skip_ws(p);
        if (p >= end || *p == ']') break;
        const char *estart = p;
        cli_json_skip_value(&p);
        size_t elen = (size_t)(p - estart);
        if (cb(estart, elen, ctx) != 0) return;
        p = cli_json_skip_ws(p);
        if (*p == ',') p++;
    }
}

/* ============================================================
   Text + JSON object display
   ============================================================ */

int tui_preview_json(const char *title, const char *body) {
    int rows, cols;
    int top = 0;
    int nlines = 0;
    int *line_starts = split_lines(body, &nlines);
    if (!line_starts) { tui_alert("preview", "out of memory"); return 0; }

    for (;;) {
        getmaxyx(stdscr, rows, cols);
        erase();
        attron(COLOR_PAIR(1) | A_BOLD);
        mvprintw(0, 0, " %s ", title ? title : "");
        attroff(COLOR_PAIR(1) | A_BOLD);
        mvhline(1, 0, ACS_HLINE, cols);

        int view_rows = rows - 5;
        for (int i = 0; i < view_rows && top + i < nlines; i++) {
            int s = line_starts[top + i];
            int e = line_starts[top + i + 1];
            int len = e - s;
            if (len > 0 && body[s + len - 1] == '\n') len--;
            if (cols > 4 && len > cols - 4) len = (int)cli_utf8_trim(body + s, (size_t)(cols - 4));
            mvprintw(2 + i, 2, "%.*s", len, body + s);
        }
        attron(COLOR_PAIR(3));
        mvprintw(rows - 3, 4,
            "↑↓/jk scroll   r/⏎ run   e=explain   ←/q/ESC back to edit   (line %d/%d)",
            top + 1, nlines);
        attroff(COLOR_PAIR(3));
        refresh();

        int ch = getch();
        switch (ch) {
            case KEY_UP: case 'k':   if (top > 0) top--; break;
            case KEY_DOWN: case 'j': if (top < nlines - 1) top++; break;
            case KEY_PPAGE: case 'b':
                top -= rows - 6;
                if (top < 0) top = 0;
                break;
            case KEY_NPAGE: case ' ': case 'f':
                top += rows - 6;
                if (top > nlines - 1) top = nlines - 1;
                break;
            case 'g': case KEY_HOME: top = 0; break;
            case 'G': case KEY_END:  top = nlines - 1; break;
            case 'r': case '\n': case '\r': case KEY_ENTER:
                free(line_starts);
                return 1;
            case 'e':
                free(line_starts);
                return 2;
            case 'q': case 27: case KEY_LEFT: case 'h':
                free(line_starts);
                return 0;
        }
    }
}

/* Iterate JSON array of objects, call cb for each {…} slice. */
static void iter_array_objs(const char *vstart, size_t vlen,
                            void (*cb)(const char *o, size_t olen, void *ctx),
                            void *ctx) {
    if (vlen < 2 || vstart[0] != '[') return;
    const char *p = vstart + 1, *end = vstart + vlen - 1;
    while (p < end) {
        p = cli_json_skip_ws(p);
        if (*p == ']') break;
        if (*p != '{') { p++; continue; }
        const char *ostart = p;
        int depth = 0;
        while (p < end) {
            if (*p == '{') depth++;
            else if (*p == '}') { depth--; if (!depth) { p++; break; } }
            p++;
        }
        cb(ostart, (size_t)(p - ostart), ctx);
        p = cli_json_skip_ws(p);
        if (*p == ',') p++;
    }
}

/* Callback context for collecting source entries */
typedef struct { char lines[64][256]; int n; } ExplainLines;

static void source_cb(const char *o, size_t olen, void *ctx) {
    (void)olen;
    ExplainLines *el = (ExplainLines *)ctx;
    if (el->n >= 64) return;
    size_t fvlen, opvlen, ixvlen, ervlen;
    const char *f  = cli_json_find_key(o, "field",          &fvlen);
    const char *op = cli_json_find_key(o, "op",             &opvlen);
    const char *ix = cli_json_find_key(o, "index",          &ixvlen);
    const char *er = cli_json_find_key(o, "estimated_rows", &ervlen);
    if (!f) return;
    char fld[64], opc[32], idxc[32], est[32] = "?";
    json_string_into(f,  fvlen,  fld,  sizeof(fld));
    json_string_into(op, opvlen, opc,  sizeof(opc));
    json_string_into(ix, ixvlen, idxc, sizeof(idxc));
    if (er) { size_t n = ervlen<31?ervlen:31; memcpy(est,er,n); est[n]=0; }
    snprintf(el->lines[el->n], sizeof(el->lines[0]),
             "  %s %s  [%s]  ~%s rows", fld, opc, idxc, est);
    el->n++;
}

static void postfilter_cb(const char *o, size_t olen, void *ctx) {
    (void)olen;
    ExplainLines *el = (ExplainLines *)ctx;
    if (el->n >= 64) return;
    size_t fvlen, opvlen;
    const char *f  = cli_json_find_key(o, "field", &fvlen);
    const char *op = cli_json_find_key(o, "op",    &opvlen);
    if (!f) return;
    char fld[64], opc[32];
    json_string_into(f,  fvlen,  fld, sizeof(fld));
    json_string_into(op, opvlen, opc, sizeof(opc));
    snprintf(el->lines[el->n], sizeof(el->lines[0]), "  %s %s", fld, opc);
    el->n++;
}

static void hint_cb(const char *o, size_t olen, void *ctx) {
    (void)olen;
    ExplainLines *el = (ExplainLines *)ctx;
    if (el->n >= 64) return;
    size_t tvlen, rvlen;
    const char *t = cli_json_find_key(o, "type",   &tvlen);
    const char *r = cli_json_find_key(o, "reason", &rvlen);
    if (!t) return;
    char typ[64];
    json_string_into(t, tvlen, typ, sizeof(typ));
    if (r) {
        char reas[512]; json_string_into(r, rvlen, reas, sizeof(reas));
        snprintf(el->lines[el->n], sizeof(el->lines[0]), "  %s: %s", typ, reas);
    } else {
        snprintf(el->lines[el->n], sizeof(el->lines[0]), "  %s", typ);
    }
    el->n++;
}

/* Safe snprintf wrapper: never lets bo exceed sizeof(buf)-1. */
#define SAFE_SNPRINTF(buf, bo, ...) do {                                   \
    size_t _room = sizeof(buf) - (size_t)(bo);                             \
    int _n = snprintf((buf) + (size_t)(bo), _room, __VA_ARGS__);           \
    if (_n > 0 && (size_t)_n < _room) (bo) += (size_t)_n;                  \
    else if (_n > 0) (bo) += _room > 0 ? _room - 1 : 0;                    \
} while (0)

/* Format an explain JSON response into human-readable text.
   Returns malloc'd string; caller must free. */
char *format_explain_text(const char *json) {
    char buf[16384];
    size_t bo = 0;
    size_t vlen;
    const char *v;

    v = cli_json_find_key(json, "plan", &vlen);
    if (v) { char tmp[64]; json_string_into(v, vlen, tmp, sizeof(tmp));
        SAFE_SNPRINTF(buf, bo, "Plan:  %s\n", tmp); }

    v = cli_json_find_key(json, "order", &vlen);
    if (v) { char tmp[64]; json_string_into(v, vlen, tmp, sizeof(tmp));
        SAFE_SNPRINTF(buf, bo, "Order: %s\n", tmp); }

    v = cli_json_find_key(json, "total_cheap", &vlen);
    if (v)
        SAFE_SNPRINTF(buf, bo, "Cheap: %s\n",
                       (vlen==4&&memcmp(v,"true",4)==0)?"yes":"no");

    v = cli_json_find_key(json, "table_rows", &vlen);
    if (v) {
        char tmp[32]; size_t n = vlen<31?vlen:31; memcpy(tmp,v,n); tmp[n]=0;
        SAFE_SNPRINTF(buf, bo, "Rows:  %s\n\n", tmp);
    }

    /* Source */
    SAFE_SNPRINTF(buf, bo, "Source:\n");
    v = cli_json_find_key(json, "source", &vlen);
    if (v) {
        ExplainLines el = {0};
        iter_array_objs(v, vlen, source_cb, &el);
        for (int i = 0; i < el.n; i++)
            SAFE_SNPRINTF(buf, bo, "%s\n", el.lines[i]);
    }

    /* Post-filter */
    SAFE_SNPRINTF(buf, bo, "\nPost-filter:\n");
    v = cli_json_find_key(json, "postfilter", &vlen);
    if (v) {
        ExplainLines el = {0};
        iter_array_objs(v, vlen, postfilter_cb, &el);
        for (int i = 0; i < el.n; i++)
            SAFE_SNPRINTF(buf, bo, "%s\n", el.lines[i]);
    }

    /* Hints */
    SAFE_SNPRINTF(buf, bo, "\nHints:\n");
    v = cli_json_find_key(json, "hints", &vlen);
    if (v) {
        ExplainLines el = {0};
        iter_array_objs(v, vlen, hint_cb, &el);
        for (int i = 0; i < el.n; i++)
            SAFE_SNPRINTF(buf, bo, "%s\n", el.lines[i]);
    }

    buf[bo] = '\0';
    return strdup(buf);
}

void tui_show_text(const char *title, const char *body) {
    int rows, cols;
    int top = 0;
    int nlines = 0;
    int *line_starts = split_lines(body, &nlines);
    if (!line_starts) { tui_alert("text", "out of memory"); return; }

    for (;;) {
        getmaxyx(stdscr, rows, cols);
        erase();
        attron(COLOR_PAIR(1) | A_BOLD);
        mvprintw(0, 0, " %s ", title ? title : "");
        attroff(COLOR_PAIR(1) | A_BOLD);
        mvhline(1, 0, ACS_HLINE, cols);

        int view_rows = rows - 4;
        for (int i = 0; i < view_rows && top + i < nlines; i++) {
            int s = line_starts[top + i];
            int e = line_starts[top + i + 1];
            int len = e - s;
            if (len > 0 && body[s + len - 1] == '\n') len--;
            if (cols > 4 && len > cols - 4) len = (int)cli_utf8_trim(body + s, (size_t)(cols - 4));
            mvprintw(2 + i, 2, "%.*s", len, body + s);
        }
        attron(COLOR_PAIR(3));
        mvprintw(rows - 2, 4, "↑↓/jk scroll   q/ESC close   line %d/%d",
                 top + 1, nlines);
        attroff(COLOR_PAIR(3));
        refresh();

        int ch = getch();
        switch (ch) {
            case KEY_UP: case 'k':   if (top > 0) top--; break;
            case KEY_DOWN: case 'j': if (top < nlines - 1) top++; break;
            case KEY_PPAGE: case 'b':
                top -= rows - 6;
                if (top < 0) top = 0;
                break;
            case KEY_NPAGE: case ' ': case 'f':
                top += rows - 6;
                if (top > nlines - 1) top = nlines - 1;
                break;
            case 'g': case KEY_HOME: top = 0; break;
            case 'G': case KEY_END:  top = nlines - 1; break;
            case 'q': case 27:
                free(line_starts);
                return;
        }
    }
}

/* ============================================================
   Generic object walk (shared by every renderer below)
   ============================================================ */

typedef int (*kv_cb)(void *ctx, const char *k, size_t kl, const char *v, size_t vl);

/* Call cb(key slice, value slice) for each member of the object slice o[0..len).
   Keys are raw (escapes intact, no quotes). Stops when cb returns nonzero. */
static void walk_object(const char *o, size_t len, kv_cb cb, void *ctx) {
    if (!o || len < 2 || o[0] != '{') return;
    const char *p = o + 1;
    const char *end = (o[len - 1] == '}') ? o + len - 1 : o + len;
    while (p < end) {
        p = cli_json_skip_ws(p);
        if (p >= end || *p != '"') break;
        p++;
        const char *ks = p;
        p = cli_json_str_end(p, end);
        size_t kl = (size_t)(p - ks);
        if (p < end) p++;
        p = cli_json_skip_ws(p);
        if (p >= end || *p != ':') break;
        p++;
        p = cli_json_skip_ws(p);
        const char *vs = p;
        cli_json_skip_value(&p);
        if (cb(ctx, ks, kl, vs, (size_t)(p - vs))) return;
        p = cli_json_skip_ws(p);
        if (p < end && *p == ',') p++;
    }
}

/* ============================================================
   Table rendering — JSON array of objects → columnar
   ============================================================ */

#define MAX_COLS 16
#define MAX_ROWS 4096

typedef struct {
    char  cols[MAX_COLS][32];     /* column names */
    int   ncols;
    char *cells[MAX_ROWS][MAX_COLS];  /* malloc'd */
    int   nrows;
    int   widths[MAX_COLS];
    int   rows_capped;            /* more rows than MAX_ROWS arrived */
    int   cols_capped;            /* more columns than MAX_COLS arrived */
    /* Per-row drill-down JSON. Populated only by the plain-object shape when a
       value is a JSON array/object — the cell text is replaced with
       "[N items, → drill]" and Enter on that row recurses into tui_show_table
       with the raw JSON, giving operators a way to inspect long nested results
       (shard_list, joined records, etc) that would otherwise be truncated.
       NULL on rows whose values were scalars. malloc'd; freed by table_free. */
    char *drilldown[MAX_ROWS];
} Table;

static int table_col_index(Table *t, const char *name, size_t len) {
    if (len >= sizeof(t->cols[0])) len = cli_utf8_trim(name, sizeof(t->cols[0]) - 1);
    for (int i = 0; i < t->ncols; i++) {
        if (strncmp(t->cols[i], name, len) == 0 && t->cols[i][len] == '\0')
            return i;
    }
    if (t->ncols >= MAX_COLS) { t->cols_capped = 1; return -1; }
    int idx = t->ncols++;
    memcpy(t->cols[idx], name, len);
    t->cols[idx][len] = '\0';
    t->widths[idx] = (int)len;
    return idx;
}

/* Start a row; -1 when the table is full. */
static int table_new_row(Table *t) {
    if (t->nrows >= MAX_ROWS) { t->rows_capped = 1; return -1; }
    int row = t->nrows++;
    for (int i = 0; i < MAX_COLS; i++) t->cells[row][i] = NULL;
    t->drilldown[row] = NULL;
    return row;
}

/* Store a malloc'd cell (takes ownership; a replaced cell is freed). */
static void table_put(Table *t, int row, int col, char *cell, int wmax) {
    if (!cell || col < 0 || col >= MAX_COLS) { free(cell); return; }
    free(t->cells[row][col]);
    t->cells[row][col] = cell;
    int w = (int)strlen(cell);
    if (w > wmax) w = wmax;
    if (w > t->widths[col]) t->widths[col] = w;
}

static void table_free(Table *t) {
    for (int r = 0; r < t->nrows; r++) {
        for (int c = 0; c < MAX_COLS; c++) free(t->cells[r][c]);
        free(t->drilldown[r]);
    }
}

/* One member of a row object -> a cell in the column named by the key. */
typedef struct { Table *t; int row; } RowCtx;

static int row_member_cb(void *ctx, const char *k, size_t kl, const char *v, size_t vl) {
    RowCtx *rc = ctx;
    int col = table_col_index(rc->t, k, kl);
    if (col >= 0) table_put(rc->t, rc->row, col, cell_from_json(v, vl), 32);
    return 0;
}

static int row_collect_member_cb(void *ctx, const char *k, size_t kl, const char *v, size_t vl) {
    RowCtx *rc = ctx;
    /* find results are {"key":..,"value":{...}}: flatten the record into columns. */
    if (kl == 5 && memcmp(k, "value", 5) == 0 && vl > 0 && v[0] == '{')
        walk_object(v, vl, row_member_cb, rc);
    else
        row_member_cb(rc, k, kl, v, vl);
    return 0;
}

static int row_collect_cb(const char *elem, size_t len, void *ctx) {
    Table *t = (Table *)ctx;
    if (len < 2 || elem[0] != '{') return 0;
    int row = table_new_row(t);
    if (row < 0) return 1;
    RowCtx rc = { t, row };
    walk_object(elem, len, row_collect_member_cb, &rc);
    return 0;
}

/* Callback: row entry is a single scalar (string/number/bool). Used by
   shapes like `["k1","k2",...]` (keys mode) — emits a one-column "value"
   table. Header is set by tui_show_table before iterating. */
static int row_collect_string_cb(const char *elem, size_t len, void *ctx) {
    Table *t = (Table *)ctx;
    int row = table_new_row(t);
    if (row < 0) return 1;
    table_put(t, row, 0, cell_from_json(elem, len), 64);
    return 0;
}

/* Callback: row entry is a JSON ARRAY of scalar values aligned to t.cols
   (filled in advance by tui_show_table's columns parser). One element per
   column; mismatched lengths fill missing cells with empty strings. */
static int row_collect_array_cb(const char *elem, size_t len, void *ctx) {
    Table *t = (Table *)ctx;
    if (len < 2 || elem[0] != '[') return 0;
    int row = table_new_row(t);
    if (row < 0) return 1;

    const char *p = elem + 1;
    const char *end = elem + len - 1;
    int col = 0;
    while (p < end && col < t->ncols) {
        p = cli_json_skip_ws(p);
        if (*p == ']') break;
        const char *vstart = p;
        cli_json_skip_value(&p);
        table_put(t, row, col, cell_from_json(vstart, (size_t)(p - vstart)), 32);
        col++;
        p = cli_json_skip_ws(p);
        if (*p == ',') p++;
    }
    return 0;
}

/* Multi-get dict-of-dicts {"k1":{...},"k2":null}: is the first non-null value an
   object? */
typedef struct { int decided, is_dict; } DictProbe;

static int dict_probe_cb(void *ctx, const char *k, size_t kl, const char *v, size_t vl) {
    (void)k; (void)kl;
    DictProbe *d = ctx;
    if (vl == 4 && memcmp(v, "null", 4) == 0) return 0;
    d->decided = 1;
    d->is_dict = (vl > 0 && v[0] == '{');
    return 1;
}

static int is_dict_of_dicts(const char *json) {
    if (!json || *json != '{') return 0;
    DictProbe d = {0, 0};
    walk_object(json, strlen(json), dict_probe_cb, &d);
    return d.decided && d.is_dict;     /* empty or all-null falls through */
}

/* Render a dict-of-dicts: top-level key becomes the first column ("key"), inner
   object fields become additional columns. */
static int dict_row_cb(void *ctx, const char *k, size_t kl, const char *v, size_t vl) {
    Table *t = ctx;
    int row = table_new_row(t);
    if (row < 0) return 1;
    int kcol = table_col_index(t, "key", 3);
    table_put(t, row, kcol, key_dup(k, kl), 32);
    if (vl >= 2 && v[0] == '{') {
        RowCtx rc = { t, row };
        walk_object(v, vl, row_member_cb, &rc);
    }                                   /* null: a missing key keeps only its key cell */
    return 0;
}

static void render_dict_of_dicts(const char *json, Table *t) {
    table_col_index(t, "key", 3);
    walk_object(json, strlen(json), dict_row_cb, t);
}

/* Plain object -> metric/value rows; nested arrays/objects get a drill-down. */
static int metric_row_cb(void *ctx, const char *k, size_t kl, const char *v, size_t vl) {
    Table *t = ctx;
    int row = table_new_row(t);
    if (row < 0) return 1;
    table_put(t, row, 0, key_dup(k, kl), 32);

    int is_array  = (vl > 0 && v[0] == '[');
    int is_object = (vl > 0 && v[0] == '{');
    if (is_array || is_object) {
        t->drilldown[row] = malloc(vl + 1);
        if (t->drilldown[row]) { memcpy(t->drilldown[row], v, vl); t->drilldown[row][vl] = '\0'; }
        /* Cheap item count for the placeholder — counts top-level commas at
           depth 0. Good enough for a UI hint. */
        int depth = 0, items = (vl > 2) ? 1 : 0;
        for (size_t i = 1; i + 1 < vl; i++) {
            char c = v[i];
            if (c == '"') {
                i++;
                while (i + 1 < vl && v[i] != '"') {
                    if (v[i] == '\\' && i + 2 < vl) i++;
                    i++;
                }
            } else if (c == '[' || c == '{') depth++;
            else if (c == ']' || c == '}') depth--;
            else if (c == ',' && depth == 0) items++;
        }
        char hint[64];
        snprintf(hint, sizeof(hint), "[%d %s, %s drill]",
                 items, is_array ? "items" : "fields", "→");
        table_put(t, row, 1, strdup(hint), 64);
    } else {
        table_put(t, row, 1, cell_from_json(v, vl), 64);
    }
    return 0;
}

/* tui_show_table returns 0 on close (q/←/ESC), 1 if user pressed 'e' to
   request CSV export. Callers that pass a JSON response can re-issue the
   underlying request with format:"csv" and write the result to a file. */
int tui_show_table(const char *title, const char *json) {
    Table *tp = calloc(1, sizeof(*tp));          /* ~0.5 MB: heap, drill-down recurses */
    if (!tp) { tui_alert(title ? title : "table", "out of memory"); return 0; }
    Table *t = tp;
    int result = 0;

    /* tui_show_table is the single render path for every data-returning
       JSON response. Eight shapes the daemon emits today, all handled here:

         1. {"columns":[...],"rows":[[v1,v2],...],"cursor":...} — find/fetch format=rows
         2. {"results":[{...}], "cursor":"k1:..."}       — fetch default (opaque keyset cursor, not display data)
         3. {"rows":[...]}                             — generic envelope
         4. [{...},{...}]                              — find default, agg group_by
         5. ["s1","s2"]                                — keys default
         6. {"k1":"v1","k2":"v2"}                      — find scalar agg, errors
         7. {"k1":{...},"k2":{...}}                    — get-multi dict-of-dicts
         8. 42 / true / "x"                            — count / size / orphaned / exists (single)

       (1) drives column names + array rows. (2)/(3) just unwrap and recurse.
       (4) auto-detects columns from each object's keys (special-cases "value"
       to flatten a nested record). (5) becomes a single-column "value" table.
       (6) becomes a two-column "metric/value" table. (7) becomes a table with
       "key" column + union of inner-object field columns. (8) shows the bare
       value via tui_alert (no table machinery for a single scalar). */

    /* Shape 8 — bare scalar response. Catch before the {/[ checks: digit/-,
       t/f/n for true/false/null, " for string. Show in a modal alert. */
    {
        const char *p = cli_json_skip_ws(json);
        if (*p && *p != '{' && *p != '[') {
            char body[1024];
            if (*p == '"') {
                const char *e = p + 1;
                const char *end = e + strlen(e);
                const char *q = cli_json_str_end(e, end);
                cli_json_unescape(p, (size_t)(q - p) + (*q == '"' ? 1 : 0), body, sizeof(body));
            } else {
                size_t n = strlen(p);
                while (n > 0 && (p[n-1] == '\n' || p[n-1] == '\r' ||
                                 p[n-1] == ' '  || p[n-1] == '\t')) n--;
                if (n >= sizeof(body)) n = sizeof(body) - 1;
                memcpy(body, p, n);
                body[n] = '\0';
            }
            tui_alert(title, body);
            free(tp);
            return 0;
        }
    }

    const char *arr = json;
    int rendered = 0;

    if (*json == '{') {
        size_t cols_len, rows_len, res_len;
        const char *cols_v = cli_json_find_key(json, "columns", &cols_len);
        const char *rows_v = cli_json_find_key(json, "rows", &rows_len);
        const char *res_v  = cli_json_find_key(json, "results", &res_len);

        if (cols_v && rows_v) {
            /* Shape 1: explicit columns + array rows. */
            const char *cp = cols_v + 1;
            const char *cend = cols_v + cols_len - 1;
            while (cp < cend && t->ncols < MAX_COLS) {
                cp = cli_json_skip_ws(cp);
                if (*cp == ']') break;
                const char *vstart = cp;
                cli_json_skip_value(&cp);
                size_t vlen = (size_t)(cp - vstart);
                char tmp[64];
                if (vlen > 0 && vstart[0] == '"')
                    json_string_into(vstart, vlen, tmp, sizeof(tmp));
                else
                    snprintf(tmp, sizeof(tmp), "%.*s", (int)vlen, vstart);
                int idx = t->ncols++;
                snprintf(t->cols[idx], sizeof(t->cols[0]), "%s", tmp);
                t->widths[idx] = (int)strlen(t->cols[idx]);
                cp = cli_json_skip_ws(cp);
                if (*cp == ',') cp++;
            }
            if (cp < cend && t->ncols >= MAX_COLS) {
                const char *rest = cli_json_skip_ws(cp);
                if (*rest != ']' && rest < cend) t->cols_capped = 1;
            }
            json_array_iter(rows_v, rows_len, row_collect_array_cb, t);
            rendered = 1;
        } else if (res_v) {       /* Shape 2: unwrap and re-point. */
            arr = res_v;
        } else if (rows_v) {       /* Shape 3: unwrap and re-point. */
            arr = rows_v;
        }
        if (!rendered && !cols_v && !rows_v && !res_v && is_dict_of_dicts(json)) {
            /* Shape 7: multi-get result {"k1":{...},"k2":{...}}. */
            render_dict_of_dicts(json, t);
            rendered = 1;
        }
        if (!rendered && !cols_v && !rows_v && !res_v) {
            /* Shape 6: plain object → 2-column metric/value table. */
            snprintf(t->cols[0], sizeof(t->cols[0]), "metric");
            snprintf(t->cols[1], sizeof(t->cols[0]), "value");
            t->widths[0] = 6; t->widths[1] = 5;
            t->ncols = 2;
            walk_object(json, strlen(json), metric_row_cb, t);
            rendered = 1;
        }
    }

    if (!rendered && *arr == '[') {
        /* Peek the first element to choose object-row vs string-row path. */
        const char *q = cli_json_skip_ws(arr + 1);
        if (*q == '{') {
            /* Shape 4: array of objects — auto-detect columns from keys. */
            json_array_iter(arr, strlen(arr), row_collect_cb, t);
        } else if (*q == ']') {
            /* Empty array. */
        } else {
            /* Shape 5: array of scalars → single-column "value" table. */
            snprintf(t->cols[0], sizeof(t->cols[0]), "value");
            t->widths[0] = 5;
            t->ncols = 1;
            json_array_iter(arr, strlen(arr), row_collect_string_cb, t);
        }
    }

    if (t->ncols == 0 || t->nrows == 0) {
        tui_show_text(title, "(no rows)");
        table_free(t);
        free(tp);
        return 0;
    }

    int rows, cols;
    int top = 0, hscroll = 0;
    for (;;) {
        getmaxyx(stdscr, rows, cols);
        erase();
        attron(COLOR_PAIR(1) | A_BOLD);
        mvprintw(0, 0, " %s [%d row%s × %d col%s] ",
                 title ? title : "", t->nrows, t->nrows == 1 ? "" : "s",
                 t->ncols, t->ncols == 1 ? "" : "s");
        attroff(COLOR_PAIR(1) | A_BOLD);
        if (t->rows_capped || t->cols_capped) {
            attron(COLOR_PAIR(4) | A_BOLD);
            mvprintw(1, 2, "%s%s%s — export CSV (e) for everything",
                     t->rows_capped ? "showing only the first 4096 rows" : "",
                     t->rows_capped && t->cols_capped ? ", " : "",
                     t->cols_capped ? "only the first 16 columns" : "");
            attroff(COLOR_PAIR(4) | A_BOLD);
        } else {
            mvhline(1, 0, ACS_HLINE, cols);
        }

        /* Header */
        int x = 2 - hscroll;
        attron(A_BOLD | COLOR_PAIR(1));
        for (int c = 0; c < t->ncols; c++) {
            int w = t->widths[c] + 2;
            if (x >= 0 && x < cols)
                mvprintw(2, x, " %-*.*s|", t->widths[c], t->widths[c], t->cols[c]);
            x += w + 1;
        }
        attroff(A_BOLD | COLOR_PAIR(1));
        mvhline(3, 0, ACS_HLINE, cols);

        /* Rows */
        int view = rows - 6;
        if (view < 1) view = 1;
        for (int i = 0; i < view && top + i < t->nrows; i++) {
            int row = top + i;
            x = 2 - hscroll;
            for (int c = 0; c < t->ncols; c++) {
                int w = t->widths[c] + 2;
                const char *cell = t->cells[row][c] ? t->cells[row][c] : "";
                if (x >= 0 && x < cols)
                    mvprintw(4 + i, x, " %-*.*s|", t->widths[c], t->widths[c], cell);
                x += w + 1;
            }
        }

        /* Drill hint: only show when the current row has a nested value the
           user can drill into. Keeps the status line uncluttered for the
           common scalar-only case. */
        int can_drill = (top < t->nrows && t->drilldown[top] != NULL);
        attron(COLOR_PAIR(3));
        if (can_drill) {
            mvprintw(rows - 2, 4,
                     "↑↓/jk row  ←→/hl scroll-x  ENTER drill  e export-csv  q/ESC close   row %d/%d",
                     top + 1, t->nrows);
        } else {
            mvprintw(rows - 2, 4,
                     "↑↓/jk row  ←→/hl scroll-x  e export-csv  q/ESC close   row %d/%d",
                     top + 1, t->nrows);
        }
        attroff(COLOR_PAIR(3));
        refresh();

        int ch = getch();
        switch (ch) {
            case KEY_UP: case 'k':    if (top > 0) top--; break;
            case KEY_DOWN: case 'j':  if (top < t->nrows - 1) top++; break;
            case KEY_PPAGE: case 'b': top -= view; if (top < 0) top = 0; break;
            case KEY_NPAGE: case ' ': top += view; if (top > t->nrows - 1) top = t->nrows - 1; break;
            case 'g': case KEY_HOME:  top = 0; break;
            case 'G': case KEY_END:   top = t->nrows - 1; break;
            case KEY_LEFT: case 'h':  hscroll -= 8; if (hscroll < 0) hscroll = 0; break;
            /* Enter on a drillable row recurses into a sub-table view of the
               nested JSON. Right-arrow stays bound to horizontal scroll for
               wide tables; explicit ENTER avoids stealing the scroll key. */
            case '\n':
            case KEY_ENTER:
                if (can_drill) {
                    char sub_title[160];
                    snprintf(sub_title, sizeof(sub_title), "%s → %s",
                             title ? title : "drill",
                             t->cells[top][0] ? t->cells[top][0] : "");
                    /* Discard return code — sub-view's `e` shouldn't bubble
                       up as an export of the parent. */
                    (void)tui_show_table(sub_title, t->drilldown[top]);
                }
                break;
            case KEY_RIGHT: case 'l': hscroll += 8; break;
            case 'e':                 result = 1; goto done;
            case 'q': case 27:        result = 0; goto done;
        }
    }
done:
    table_free(t);
    free(tp);
    return result;
}

/* ============================================================
   Stats live refresh
   ============================================================ */

/* Render a JSON object's top-level keys as a 2-column table (metric / value).
   Used by stats live refresh. Keeps drift-friendly column widths so values
   are right-aligned for easy diff-spotting. */
typedef struct {
    char metric[64];
    char value[64];
} StatRow;

#define STATS_MAX_ROWS 2048

typedef struct { StatRow *rows; int n; char prefix[64]; } StatCtx;

/* Emit one row `prefix.key = value`; arrays show as <array>. */
static void stat_emit(StatCtx *sc, const char *k, size_t kl, const char *v, size_t vl) {
    if (sc->n >= STATS_MAX_ROWS) return;
    StatRow *r = &sc->rows[sc->n++];
    char *key = key_dup(k, kl);
    if (sc->prefix[0]) snprintf(r->metric, sizeof(r->metric), "%s.%s", sc->prefix, key ? key : "");
    else snprintf(r->metric, sizeof(r->metric), "%s", key ? key : "");
    free(key);
    if (vl > 0 && v[0] == '"')
        json_string_into(v, vl, r->value, sizeof(r->value));
    else if (vl > 0 && v[0] == '[')
        snprintf(r->value, sizeof(r->value), "<array>");
    else {
        size_t L = vl < sizeof(r->value) - 1 ? vl : sizeof(r->value) - 1;
        memcpy(r->value, v, L);
        r->value[L] = '\0';
    }
}

static int stat_inner_cb(void *ctx, const char *k, size_t kl, const char *v, size_t vl) {
    stat_emit(ctx, k, kl, v, vl);
    return ((StatCtx *)ctx)->n >= STATS_MAX_ROWS;
}

static int stat_outer_cb(void *ctx, const char *k, size_t kl, const char *v, size_t vl) {
    StatCtx *sc = ctx;
    /* Flatten one level of nested object: bt_cache → bt_cache.used,
       bt_cache.total, … (much more readable than dumping the JSON). */
    if (vl > 0 && v[0] == '{') {
        char *pre = key_dup(k, kl);
        snprintf(sc->prefix, sizeof(sc->prefix), "%s", pre ? pre : "");
        free(pre);
        walk_object(v, vl, stat_inner_cb, sc);
        sc->prefix[0] = '\0';
    } else {
        stat_emit(sc, k, kl, v, vl);
    }
    return sc->n >= STATS_MAX_ROWS;
}

static int parse_stats_into(const char *json, StatRow *rows) {
    StatCtx sc = { rows, 0, "" };
    walk_object(json, strlen(json), stat_outer_cb, &sc);
    return sc.n;
}

void tui_stats_live(CliConn *c, int interval_sec) {
    int rows, cols;
    halfdelay(interval_sec * 10);  /* deciseconds */
    int tick = 0;
    StatRow *stat_rows = malloc(STATS_MAX_ROWS * sizeof(StatRow));
    if (!stat_rows) { tui_alert("stats", "out of memory"); return; }
    int top = 0;

    for (;;) {
        char *resp = NULL; size_t rlen = 0;
        int rc = cli_query(c, "{\"mode\":\"stats\"}", &resp, &rlen);

        getmaxyx(stdscr, rows, cols);
        erase();
        attron(COLOR_PAIR(1) | A_BOLD);
        mvprintw(0, 0, " stats — refresh every %ds (tick %d) ", interval_sec, tick++);
        attroff(COLOR_PAIR(1) | A_BOLD);
        mvhline(1, 0, ACS_HLINE, cols);

        if (rc != 0 || !resp) {
            attron(COLOR_PAIR(4));
            mvprintw(3, 4, "connection error — retrying every %ds", interval_sec);
            attroff(COLOR_PAIR(4));
        } else {
            int n = parse_stats_into(resp, stat_rows);
            free(resp);

            /* Compute column widths. */
            int wm = (int)strlen("metric"), wv = (int)strlen("value");
            for (int i = 0; i < n; i++) {
                int lm = (int)strlen(stat_rows[i].metric);
                int lv = (int)strlen(stat_rows[i].value);
                if (lm > wm) wm = lm;
                if (lv > wv) wv = lv;
            }
            if (wm > 32) wm = 32;
            if (wv > 32) wv = 32;

            /* Header row. ASCII | column separator (some terminals/locales
               render Unicode box-drawing chars as garbage like ~T~B). */
            attron(A_BOLD | COLOR_PAIR(1));
            mvprintw(2, 4, " %-*s | %*s ", wm, "metric", wv, "value");
            attroff(A_BOLD | COLOR_PAIR(1));
            mvhline(3, 4, ACS_HLINE, wm + wv + 7);

            int view = rows - 7;
            if (view < 1) view = 1;
            if (top > n - view) top = n - view;
            if (top < 0) top = 0;
            for (int i = 0; i < view && top + i < n; i++) {
                int r = top + i;
                mvprintw(4 + i, 4, " %-*.*s | %*.*s ",
                         wm, wm, stat_rows[r].metric,
                         wv, wv, stat_rows[r].value);
            }
            attron(COLOR_PAIR(3));
            mvprintw(rows - 3, 4, "%d metric%s", n, n == 1 ? "" : "s");
            attroff(COLOR_PAIR(3));
        }

        attron(COLOR_PAIR(3));
        mvprintw(rows - 2, 4, "↑↓/jk scroll   q/ESC/← close");
        attroff(COLOR_PAIR(3));
        refresh();

        int ch = getch();
        if (ch == 'q' || ch == 27 || ch == KEY_LEFT || ch == 'h') break;
        if (ch == KEY_UP   || ch == 'k') { if (top > 0) top--; }
        if (ch == KEY_DOWN || ch == 'j') top++;     /* clamped at draw time */
    }
    free(stat_rows);
    cbreak();  /* leave halfdelay mode */
}

/* ============================================================
   describe-object → ObjectInfo cache
   ============================================================ */

static int field_member_cb(void *ctx, const char *k, size_t kl, const char *v, size_t vl) {
    CachedField *fld = ctx;
    char tmp[64];
    if (kl == 4 && memcmp(k, "name", 4) == 0)
        json_string_into(v, vl, fld->name, sizeof(fld->name));
    else if (kl == 4 && memcmp(k, "type", 4) == 0)
        json_string_into(v, vl, fld->type, sizeof(fld->type));
    else if (kl == 4 && memcmp(k, "size", 4) == 0) {
        json_string_into(v, vl, tmp, sizeof(tmp));
        fld->size = atoi(tmp);
    } else if (kl == 5 && memcmp(k, "scale", 5) == 0) {
        json_string_into(v, vl, tmp, sizeof(tmp));
        fld->scale = atoi(tmp);
    }
    return 0;
}

int describe_object(CliConn *c, const char *dir, const char *object, ObjectInfo *oi) {
    char *edir = cli_json_escape_alloc(dir), *eobj = cli_json_escape_alloc(object);
    char *req = (edir && eobj)
        ? cli_asprintf("{\"mode\":\"describe-object\",\"dir\":\"%s\",\"object\":\"%s\"}", edir, eobj)
        : NULL;
    free(edir); free(eobj);
    if (!req) return -1;
    char *resp = NULL;
    size_t rlen = 0;
    int qrc = cli_query(c, req, &resp, &rlen);
    free(req);
    if (qrc != 0 || !resp) {
        if (resp) free(resp);
        return -1;
    }
    /* Reject error responses early. */
    size_t vlen;
    if (cli_json_find_key(resp, "error", &vlen)) { free(resp); return -1; }

    memset(oi, 0, sizeof(*oi));
    snprintf(oi->dir,    sizeof(oi->dir),    "%s", dir);
    snprintf(oi->object, sizeof(oi->object), "%s", object);

    const char *v;
    if ((v = cli_json_find_key(resp, "splits", &vlen)))    oi->splits = atoi(v);
    if ((v = cli_json_find_key(resp, "max_key", &vlen)))   oi->max_key = atoi(v);
    if ((v = cli_json_find_key(resp, "max_value", &vlen))) oi->max_value = atoi(v);
    if ((v = cli_json_find_key(resp, "record_count", &vlen))) oi->record_count = atoi(v);

    /* fields[] */
    if ((v = cli_json_find_key(resp, "fields", &vlen)) && vlen > 0 && v[0] == '[') {
        const char *p = v + 1;
        const char *end = v + vlen - 1;
        while (p < end && oi->nfields < MAX_FIELDS_CACHED) {
            p = cli_json_skip_ws(p);
            if (*p == ']') break;
            if (*p != '{') break;
            const char *fstart = p;
            cli_json_skip_value(&p);
            walk_object(fstart, (size_t)(p - fstart), field_member_cb, &oi->fields[oi->nfields]);
            oi->nfields++;
            p = cli_json_skip_ws(p);
            if (*p == ',') p++;
        }
    }

    /* indexes[] (array of strings) */
    if ((v = cli_json_find_key(resp, "indexes", &vlen)) && vlen > 0 && v[0] == '[') {
        const char *p = v + 1;
        const char *end = v + vlen - 1;
        while (p < end && oi->nindexes < MAX_FIELDS_CACHED) {
            p = cli_json_skip_ws(p);
            if (*p == ']') break;
            const char *estart = p;
            cli_json_skip_value(&p);
            size_t elen = (size_t)(p - estart);
            json_string_into(estart, elen,
                             oi->indexes[oi->nindexes],
                             sizeof(oi->indexes[0]));
            oi->nindexes++;
            p = cli_json_skip_ws(p);
            if (*p == ',') p++;
        }
    }

    free(resp);
    return 0;
}

/* ============================================================
   Criteria builder — list-with-actions UX
   ============================================================

   See the accumulated criteria as a menu. [+] add opens a 3-field form
   (field dropdown, op dropdown, value text). ⏎ on an existing row offers
   to delete it. [✓] submit packs the rows into a JSON array. */

/* CritRow + MAX_CRIT_ROWS now declared in cli.h so callers can own the
   builder state and have it survive across re-runs. */

static const char *const OPS_ALL[] = {
    "eq","neq","lt","gt","lte","gte","between","in","not_in",
    "like","not_like","contains","not_contains","starts","ends",
    "exists","not_exists",
    /* Length filters on varchar (compare uint16 length-prefix). */
    "len_eq","len_neq","len_lt","len_gt","len_lte","len_gte","len_between",
    /* Case-insensitive substring/prefix/suffix/pattern variants. */
    "ilike","not_ilike","icontains","not_icontains","istarts","iends",
    /* Field-vs-field: value side names a sibling field on the same record. */
    "eq_field","neq_field","lt_field","gt_field","lte_field","gte_field",
    /* POSIX extended regex on varchar; full scan only. */
    "regex","not_regex",
    NULL
};

/* Open a single-criterion form. *out is in/out: pre-filled values turn this
   into an edit dialog; empty values get sensible defaults for "add new".
   Returns 0 on submit, -1 on cancel. */
static int prompt_one_criterion(const ObjectInfo *oi, CritRow *out) {
    int nfc = oi->nfields;
    if (nfc <= 0) { tui_alert("criteria", "object has no fields"); return -1; }
    const char *field_choices[MAX_FIELDS_CACHED + 1];
    for (int i = 0; i < nfc; i++) field_choices[i] = oi->fields[i].name;
    field_choices[nfc] = NULL;

    int editing = (out->field[0] != '\0');

    FormField fs[3] = {0};
    fs[0].label   = "field"; fs[0].kind = FF_CHOICE; fs[0].choices = field_choices;
    snprintf(fs[0].value, sizeof(fs[0].value), "%s",
             editing ? out->field : oi->fields[0].name);
    fs[1].label   = "op";    fs[1].kind = FF_CHOICE; fs[1].choices = OPS_ALL;
    snprintf(fs[1].value, sizeof(fs[1].value), "%s",
             editing ? out->op : "eq");
    fs[2].label   = "value"; fs[2].kind = FF_TEXT;
    snprintf(fs[2].value, sizeof(fs[2].value), "%s",
             editing ? out->value : "");

    const char *title = editing
        ? "edit criterion (←→ cycle dropdowns)"
        : "add criterion (←→ cycle dropdowns)";
    if (tui_form(title, fs, 3) != 0) return -1;
    if (!fs[0].value[0]) return -1;
    snprintf(out->field, sizeof(out->field), "%s", fs[0].value);
    snprintf(out->op,    sizeof(out->op),    "%s", fs[1].value);
    snprintf(out->value, sizeof(out->value), "%s", fs[2].value);
    return 0;
}

/* Pack accumulated rows into a JSON array string (escaped, never truncated).
   Caller frees. */
static char *pack_criteria(const CritRow *rows, int n) {
    const char **f = calloc((size_t)n + 1, sizeof(*f));
    const char **o = calloc((size_t)n + 1, sizeof(*o));
    const char **v = calloc((size_t)n + 1, sizeof(*v));
    char *out = NULL;
    if (f && o && v) {
        for (int i = 0; i < n; i++) { f[i] = rows[i].field; o[i] = rows[i].op; v[i] = rows[i].value; }
        out = cli_pack_criteria(n, f, o, v);
    }
    free(f); free(o); free(v);
    return out;
}

int tui_criteria_builder(const ObjectInfo *oi,
                         CritRow *rows, int *n_io,
                         char **criteria_out) {
    int sel = 0;

    for (;;) {
        /* Build the menu from current rows + [+ add] + [✓ submit]. */
        int n = *n_io;
        MenuItem items[MAX_CRIT_ROWS + 2];
        char labels[MAX_CRIT_ROWS + 2][160];
        int total = 0;
        for (int i = 0; i < n; i++) {
            snprintf(labels[total], sizeof(labels[0]),
                     "%-20s  %-6s  %s", rows[i].field, rows[i].op, rows[i].value);
            items[total].label = labels[total];
            items[total].hint  = "⏎ edit   d/DEL delete";
            total++;
        }
        snprintf(labels[total], sizeof(labels[0]), "[+] add criterion");
        items[total].label = labels[total];
        items[total].hint  = (n < MAX_CRIT_ROWS)
                              ? "open a form for the next field/op/value"
                              : "(max criteria reached)";
        int idx_add = total;
        total++;
        snprintf(labels[total], sizeof(labels[0]),
                 "[✓] submit  (%d criteri%s, AND'd)",
                 n, n == 1 ? "on" : "a");
        items[total].label = labels[total];
        items[total].hint  = "build the JSON array and continue";
        int idx_submit = total;
        total++;

        char title[128];
        snprintf(title, sizeof(title), "criteria for %s/%s", oi->dir, oi->object);
        int choice = tui_menu_at(title, items, total, &sel);
        if (choice < 0) {
            *criteria_out = NULL;
            return -1;
        }
        if (choice == idx_submit) {
            *criteria_out = pack_criteria(rows, n);
            return *criteria_out ? 0 : -1;
        }
        if (choice == idx_add) {
            if (n >= MAX_CRIT_ROWS) continue;
            CritRow row = {0};  /* empty → prompt uses defaults */
            if (prompt_one_criterion(oi, &row) == 0) {
                rows[n++] = row;
                *n_io = n;
                sel = idx_add;  /* keep highlight on [+ add] for fast repeat */
            }
            continue;
        }
        /* Existing row — small action menu: edit, delete. */
        MenuItem actions[] = {
            { "edit",   "change field, op, or value" },
            { "delete", "remove this criterion from the list" },
        };
        int act = tui_menu("criterion action", actions, 2);
        if (act == 0) {
            CritRow edit_row = rows[choice];
            if (prompt_one_criterion(oi, &edit_row) == 0)
                rows[choice] = edit_row;
        } else if (act == 1) {
            if (tui_confirm("delete this criterion?")) {
                for (int i = choice; i < n - 1; i++) rows[i] = rows[i + 1];
                n--;
                *n_io = n;
                if (sel >= n) sel = n;
            }
        }
    }
}
