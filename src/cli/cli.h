#ifndef SHARD_CLI_H
#define SHARD_CLI_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <ncurses.h>

#include "req.h"   /* xrealloc_or_free, SB_APPEND, request builders */

/* ============================================================
   shard-cli — ncurses TUI client for shard-db.

   Talks to a running shard-db daemon over the same TCP/JSON wire
   the existing CLI uses, with optional native TLS. Reads HOST, PORT,
   TLS_* and TOKEN from the environment or ./db.env.

   Menus: Server, Browse, Query, Bulk, Schema, Maintenance, Tenants, Auth,
   Files, Schema Transfer, Diagnostics, Stats (live refresh).
   ============================================================ */

/* ---- Connection ---- */

typedef struct CliConn CliConn;

/* Open a TCP+optionally-TLS connection to host:port. token is sent on every
   request as an "auth" field; pass NULL/"" for trusted-IP / no-auth setups.
   Returns NULL on failure (errno set or ssl error logged to stderr). */
CliConn *cli_connect(const char *host, int port);
void cli_close(CliConn *c);

/* Send one JSON request, accumulate the response up to the \0 sentinel.
   Caller frees *out_resp. Returns 0 on success, -1 on connection error or an
   incomplete reply (EOF/timeout before the terminator). The connection is reused
   across calls and transparently reopened when the daemon closed it while idle.
   The token (if set) is injected as an "auth" key — the caller's request_json
   must NOT include auth. */
int cli_query(CliConn *c, const char *request_json,
              char **out_resp, size_t *out_len);

/* ---- Connection params (loaded once at startup from environment) ---- */

extern char g_cli_host[128];
extern int  g_cli_port;
extern int  g_cli_dbenv_port;
extern int  g_cli_tls_enable;
extern char g_cli_token[256];

void cli_load_env(void);

/* ---- TUI primitives ---- */

/* Longest dir / object / field name the daemon accepts is 255 bytes. */
#define CLI_NAME_MAX 256

/* Largest prefix of s[0..len) that does not end inside a UTF-8 sequence. */
size_t cli_utf8_trim(const char *s, size_t len);

void tui_init(void);
void tui_shutdown(void);

/* Status bar at the bottom — updated when actions report back. */
void tui_status(const char *fmt, ...);

/* Modal message — single key to dismiss. */
void tui_alert(const char *title, const char *body);

/* Yes/no confirm prompt. Returns 1 for yes, 0 for no/escape. */
int  tui_confirm(const char *prompt);

/* ---- Menu widget ---- */

typedef struct {
    const char *label;        /* shown in the list */
    const char *hint;         /* one-line description shown beneath the menu */
} MenuItem;

/* Show a vertical menu, return index of selection (-1 if user pressed q/ESC). */
int tui_menu(const char *title, const MenuItem *items, int nitems);

/* Same as tui_menu but uses *sel as the initial highlight position and writes
   the user's last position back. Use this in section menus that loop on their
   own dispatch so back-navigation returns to the previously-highlighted row
   instead of jumping to the top. */
int tui_menu_at(const char *title, const MenuItem *items, int nitems, int *sel);

/* Pick a single value from a list of strings — used for tenant/object/field
   selection. Returns the chosen string (caller must NOT free) or NULL. */
const char *tui_pick(const char *title, const char *const *values, int nvalues);

/* Multi-pick: caller-owned `selected[i]` is in/out (0/1 for each value).
   Space toggles the highlighted row, ⏎ confirms, ←/q/ESC cancels.
   Returns 0 on confirm, -1 on cancel. */
int tui_multi_pick(const char *title, const char *const *values, int nvalues,
                   int *selected);

/* ---- Form widget ---- */

typedef enum {
    FF_TEXT,    /* single-line text */
    FF_NUMBER,  /* digits only */
    FF_CHOICE,  /* dropdown: choices[] is an array of strings ending with NULL */
} FormFieldKind;

typedef struct {
    const char    *label;
    FormFieldKind  kind;
    char           value[4096];      /* in/out — preset shown, user edits */
    const char *const *choices;      /* for FF_CHOICE; NULL otherwise */
} FormField;

/* Render a form, let the user edit. Returns 0 on submit, -1 on cancel. */
int tui_form(const char *title, FormField *fields, int nfields);

/* List input — TAB appends the current input to the accumulated list and
   clears the input. ENTER submits (the in-progress input is appended too if
   non-empty). BACKSPACE on empty input pops the last item back so the user
   can edit it. ↑↓ moves the highlight; DEL removes the highlighted row.
   `items` is in/out — caller pre-fills *n_io with whatever's already there
   (typically 0 on first call) and the widget updates both. ESC/← cancels.
   Returns 0 on submit, -1 on cancel. */
#define LIST_ITEM_MAX 256
int tui_list_input(const char *title, const char *item_label,
                   char items[][LIST_ITEM_MAX], int max, int *n_io);

/* ---- Output views ---- */

/* Display a multi-line text body in a scrollable pane. */
void tui_show_text(const char *title, const char *body);
char *format_explain_text(const char *json);

/* Preview a JSON request and let the user copy / run / back-out. Returns
   1 = run, 0 = back to the previous form (re-show with sticky values).
   Body is shown scrollable and unmodified so terminal-select copies the
   exact wire format. */
int tui_preview_json(const char *title, const char *body);

/* Render a JSON array of objects as a table. Caller picks columns, or we
   auto-detect from the first row's keys. Returns 0 on close, 1 if user
   pressed 'e' to request CSV export — caller re-issues with format:"csv". */
int tui_show_table(const char *title, const char *json_array);

/* Live-refresh stats: poll {"mode":"stats"} every interval_sec until user
   presses q/ESC. */
void tui_stats_live(CliConn *c, int interval_sec);

/* ---- Schema cache (filled by describe-object on demand) ----

   Used by the criteria builder to populate field/op dropdowns. */

#define MAX_FIELDS_CACHED 256   /* the daemon's MAX_FIELDS */

typedef struct {
    char  name[CLI_NAME_MAX];
    char  type[64];   /* "varchar","int","long","short","double","bool","byte",
                         "numeric","date","datetime", "enum(...)" (long lists cut) */
    int   size;
    int   scale;
} CachedField;

typedef struct {
    char        dir[CLI_NAME_MAX];
    char        object[CLI_NAME_MAX];
    int         splits;
    int         max_key;
    int         max_value;
    int         record_count;
    CachedField fields[MAX_FIELDS_CACHED];
    int         nfields;
    char        indexes[MAX_FIELDS_CACHED][CLI_NAME_MAX];
    int         nindexes;
} ObjectInfo;

/* Fetch describe-object into oi. Returns 0 on success, -1 on error. */
int describe_object(CliConn *c, const char *dir, const char *object, ObjectInfo *oi);

/* ---- Criteria builder ----

   One leaf of the criteria. Caller-owned so the builder state survives
   across re-runs (count → result → ← back keeps the rows the user typed). */
typedef struct {
    char field[CLI_NAME_MAX];
    char op[16];
    char value[4096];     /* same size as FormField.value: never cut a typed value */
} CritRow;

#define MAX_CRIT_ROWS 16

/* List-with-actions UX over an in/out CritRow array. *n_io is the current
   row count; the builder updates rows[] and n_io as the user adds, edits,
   and deletes. Returns 0 on submit with criteria_out set to a malloc'd
   JSON array (caller frees), or -1 on cancel. AND-only. */
int tui_criteria_builder(const ObjectInfo *oi,
                         CritRow *rows, int *n_io,
                         char **criteria_out);



#endif
