#include <limits.h>
#include <stdint.h>
#include <unistd.h>
/* shard-cli main entry — parses env (db.env should be sourced), opens a
   connection (lazy on first action), drives the top-level menu. */

#define _GNU_SOURCE
#include "cli.h"
#include <limits.h>
#include <stdint.h>
#include <unistd.h>
#include <sys/wait.h>
#include <spawn.h>
#include <fcntl.h>
#include <errno.h>
#include <libgen.h>
#include <sys/stat.h>

/* ---- helpers ---- */

static CliConn *g_conn = NULL;

static CliConn *get_conn(void) {
    if (g_conn) return g_conn;
    g_conn = cli_connect(g_cli_host, g_cli_port);
    if (!g_conn)
        tui_alert("connection failed",
                  "Could not connect. Is the daemon running on the expected host:port?\n"
                  "Source db.env (or set HOST/PORT/TLS_ENABLE) and run ./shard-db start.");
    return g_conn;
}

/* Allocation for the small pick-list views: out of memory ends the program
   cleanly (terminal restored) rather than dereferencing NULL. */
static void *xmalloc(size_t n) {
    void *p = calloc(1, n ? n : 1);
    if (!p) {
        tui_shutdown();
        fputs("shard-cli: out of memory\n", stderr);
        exit(1);
    }
    return p;
}

/* Escape typed text for splicing into a request. Returns a pointer into a small
   ring of heap strings (valid until 16 further calls), so it can sit inline in a
   printf argument list. The TUI is single-threaded. On OOM it returns "". */
static const char *esc(const char *s) {
    static char *ring[16];
    static unsigned next;
    unsigned i = next++ % 16;
    free(ring[i]);
    ring[i] = cli_json_escape_alloc(s ? s : "");
    if (!ring[i]) {                 /* never send a request with a value silently blanked */
        tui_shutdown();
        fputs("shard-cli: out of memory\n", stderr);
        exit(1);
    }
    return ring[i];
}

/* CSV delimiter from a form value: the first UTF-8 character, or a TAB for the
   two typed characters \t (a real TAB key moves between form rows). */
static const char *esc_delim(const char *v) {
    if (strcmp(v, "\\t") == 0) return esc("\t");
    size_t n = 1;
    while (v[n] && ((unsigned char)v[n] & 0xC0) == 0x80) n++;
    char one[8] = "";
    if (v[0]) { memcpy(one, v, n < 7 ? n : 7); one[n < 7 ? n : 7] = '\0'; }
    return esc(one);
}

/* Format a request into a fixed buffer. Truncation would send malformed JSON, so
   it empties the buffer (cli_query refuses an empty request) and says so. */
#define REQ_PRINTF(buf, ...) do {                                              \
    int _rn = snprintf((buf), sizeof(buf), __VA_ARGS__);                       \
    if (_rn < 0 || (size_t)_rn >= sizeof(buf)) {                               \
        (buf)[0] = '\0';                                                       \
        tui_alert("error", "request too long — shorten the values");           \
    }                                                                          \
} while (0)

/* ["name",...] of the fields whose sel[i] is set. Caller frees; NULL on OOM. */
static char *names_array_json(const ObjectInfo *oi, const int *sel) {
    const char **n = calloc((size_t)oi->nfields + 1, sizeof(*n));
    if (!n) return NULL;
    int k = 0;
    for (int i = 0; i < oi->nfields; i++)
        if (sel && sel[i]) n[k++] = oi->fields[i].name;
    char *r = cli_build_keys_array(k, n);
    free(n);
    return r;
}

/* Projection list for find/fetch: "[]" (all fields) unless a proper subset is picked. */
static char *projection_json(const ObjectInfo *oi, const int *sel) {
    int picked = 0;
    for (int i = 0; i < oi->nfields; i++) if (sel && sel[i]) picked++;
    if (picked > 0 && picked < oi->nfields) return names_array_json(oi, sel);
    return strdup("[]");
}

/* Typed list -> ["a","b"]. Items are separated by ';' when the text has one (a
   definition such as numeric:10,2 or enum(a,b) contains commas), else by ','.
   Items are trimmed; empty ones skipped. Caller frees; NULL on OOM. */
static char *list_to_json(const char *text) {
    char sep = strchr(text, ';') ? ';' : ',';
    size_t cap = 8, n = 0;
    char **items = calloc(cap, sizeof(*items));
    if (!items) return NULL;
    const char *p = text;
    char *out = NULL;
    int oom = 0;
    while (*p && !oom) {
        while (*p == sep || *p == ' ') p++;
        if (!*p) break;
        const char *st = p;
        while (*p && *p != sep) p++;
        size_t L = (size_t)(p - st);
        while (L > 0 && st[L - 1] == ' ') L--;
        if (n == cap) {
            char **t = realloc(items, cap * 2 * sizeof(*items));
            if (!t) { oom = 1; break; }
            memset(t + cap, 0, cap * sizeof(*t));
            items = t; cap *= 2;
        }
        items[n] = strndup(st, L);
        if (!items[n]) { oom = 1; break; }
        n++;
    }
    if (!oom) out = cli_build_keys_array((int)n, (const char *const *)items);
    for (size_t i = 0; i < n; i++) free(items[i]);
    free(items);
    return out;
}

/* Re-run a request with "explain":true and show the plan. */
static void run_explain(CliConn *c, const char *req, const char *title) {
    char *req_exp = cli_json_add_member(req, "\"explain\":true");
    if (!req_exp) { tui_alert("explain", "out of memory"); return; }
    char *resp = NULL; size_t rlen = 0;
    int rc = cli_query(c, req_exp, &resp, &rlen);
    free(req_exp);
    if (rc != 0 || !resp) { tui_alert("explain", "explain failed"); free(resp); return; }
    char *fmt = format_explain_text(resp);
    tui_show_text(title, fmt ? fmt : resp);
    free(fmt);
    free(resp);
}

/* Re-issue the request with format:"csv" and write the response body to
   `path`. Returns 0 on success; on failure *why (static text) says what went
   wrong. The file is created 0600 and a symlink at `path` is refused, so an export
   of database contents cannot be redirected or read by other users. */
static int export_csv(CliConn *c, const char *req, const char *path, const char **why) {
    *why = "request failed";
    char *csv_req = cli_json_add_member(req, "\"format\":\"csv\"");
    if (!csv_req) return -1;
    char *resp = NULL; size_t rlen = 0;
    int rc = cli_query(c, csv_req, &resp, &rlen);
    free(csv_req);
    if (rc != 0 || !resp) { free(resp); return -1; }
    const char *p = cli_json_skip_ws(resp);
    if (strncmp(p, "{\"error\"", 8) == 0) {      /* the daemon refused: not CSV */
        *why = "the server returned an error";
        free(resp);
        return -1;
    }
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0) { *why = "cannot open the file (is the path writable, not a symlink?)"; free(resp); return -1; }
    (void)fchmod(fd, 0600);          /* an existing file keeps its old mode otherwise */
    size_t off = 0;
    int ok = 1;
    while (off < rlen) {
        ssize_t w = write(fd, resp + off, rlen - off);
        if (w < 0) { if (errno == EINTR) continue; ok = 0; break; }
        off += (size_t)w;
    }
    if (close(fd) != 0) ok = 0;
    free(resp);
    if (!ok) { *why = "write failed (disk full?)"; return -1; }
    return 0;
}

/* Prompt for an output path, then export. Run after tui_show_table returns 1. */
static void prompt_and_export_csv(CliConn *c, const char *req) {
    FormField fs[1] = {0};
    fs[0].label = "output path"; fs[0].kind = FF_TEXT;
    snprintf(fs[0].value, sizeof(fs[0].value), "shard-cli-export.csv");
    if (tui_form("export → CSV file (mode 0600; ./ is the current directory)", fs, 1) != 0) return;
    if (!fs[0].value[0]) { tui_alert("export", "path required"); return; }
    if (access(fs[0].value, F_OK) == 0 && !tui_confirm("file exists — overwrite it?")) return;
    const char *why = "";
    if (export_csv(c, req, fs[0].value, &why) != 0) {
        char msg[256];
        snprintf(msg, sizeof(msg), "export failed: %s", why);
        tui_alert("export", msg);
        return;
    }
    char msg[4200];
    snprintf(msg, sizeof(msg), "exported to %s", fs[0].value);
    tui_alert("export", msg);
}

static void show_response(const char *title, const char *json) {
    if (!json || !*json) { tui_alert(title, "(empty response)"); return; }
    /* tui_show_table is the unified renderer for every JSON response shape
       the daemon emits — array of objects, array of strings, columns+rows
       envelope, results-wrapped fetch, scalar object, etc. Same UX (header,
       horizontal scroll, j/k navigation) for find / fetch / keys / count /
       aggregate / exists / get. */
    tui_show_table(title, json);
}

/* Where the daemon binary lives: next to shard-cli, else ./shard-db, else PATH. */
static const char *g_argv0 = NULL;

static const char *shard_db_exe(void) {
    static char path[PATH_MAX];
    if (g_argv0 && strchr(g_argv0, '/')) {
        char tmp[PATH_MAX];
        snprintf(tmp, sizeof(tmp), "%s", g_argv0);
        snprintf(path, sizeof(path), "%s/shard-db", dirname(tmp));
        if (access(path, X_OK) == 0) return path;
    }
    if (access("./shard-db", X_OK) == 0) return "./shard-db";
    return NULL;                                  /* fall back to PATH lookup */
}

/* The spawned ./shard-db talks to the daemon on THIS machine named by its own
   db.env (its client never reads HOST/PORT/TOKEN); it cannot follow a --host
   pointing elsewhere. Say so instead of acting on the wrong server. */
static int local_only(const char *what) {
    int loopback = strcmp(g_cli_host, "127.0.0.1") == 0 || strcmp(g_cli_host, "localhost") == 0 ||
                   strcmp(g_cli_host, "::1") == 0;
    if (loopback && g_cli_port == g_cli_dbenv_port) return 1;
    char msg[512];
    snprintf(msg, sizeof(msg),
             "%s runs ./shard-db on this machine, against the daemon named by its db.env "
             "(port %d) — not %.200s:%d, which this session is connected to. "
             "Run it against that instance directly.",
             what, g_cli_dbenv_port, g_cli_host, g_cli_port);
    tui_alert("local only", msg);
    return 0;
}

/* Run shard-db with an explicit argv (no shell, no injection) and capture its
   stdout+stderr. argv[0] is replaced by the resolved binary; argv must be
   NULL-terminated. Returns a heap NUL-terminated string (caller frees), or NULL. */
static char *run_capture_argv(char *const argv[]) {
    int pipefd[2];
    if (pipe(pipefd) != 0) return strdup("(pipe failed)");

    posix_spawn_file_actions_t fa;
    posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_adddup2(&fa, pipefd[1], STDOUT_FILENO);
    posix_spawn_file_actions_adddup2(&fa, pipefd[1], STDERR_FILENO);
    posix_spawn_file_actions_addclose(&fa, pipefd[0]);
    posix_spawn_file_actions_addclose(&fa, pipefd[1]);

    extern char **environ;
    const char *exe = shard_db_exe();
    pid_t pid;
    int rc = exe ? posix_spawn(&pid, exe, &fa, NULL, argv, environ)
                 : posix_spawnp(&pid, "shard-db", &fa, NULL, argv, environ);
    posix_spawn_file_actions_destroy(&fa);
    close(pipefd[1]);
    if (rc != 0) { close(pipefd[0]); return strdup("(spawn failed: shard-db not found next to shard-cli, in ./, or on PATH)"); }

    size_t cap = 4096, len = 0;
    char *buf = malloc(cap);
    if (!buf) { close(pipefd[0]); waitpid(pid, NULL, 0); return NULL; }
    ssize_t n;
    char tmp[4096];
    while ((n = read(pipefd[0], tmp, sizeof(tmp))) > 0 || (n < 0 && errno == EINTR)) {
        if (n < 0) continue;
        if (len + (size_t)n + 1 > cap) {
            while (len + (size_t)n + 1 > cap) cap *= 2;
            char *nb = realloc(buf, cap);
            if (!nb) { free(buf); close(pipefd[0]); waitpid(pid, NULL, 0); return NULL; }
            buf = nb;
        }
        memcpy(buf + len, tmp, (size_t)n);
        len += (size_t)n;
    }
    close(pipefd[0]);
    int status = 0;
    waitpid(pid, &status, 0);
    buf[len] = '\0';
    if (len == 0 && WIFEXITED(status) && WEXITSTATUS(status) != 0) {
        free(buf);
        return cli_asprintf("(shard-db exited with status %d and no output)", WEXITSTATUS(status));
    }
    return buf;
}

/* ---- Server menu ---- */

static void menu_server(void) {
    int sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "start",   "Daemonize ./shard-db on PORT" },
            { "stop",    "SIGTERM the running daemon (drains in-flight writes)" },
            { "status",  "Print PID/port if running" },
        };
        int choice = tui_menu_at("Server", items, 3, &sel);
        if (choice < 0) return;
        if (!local_only("Server start/stop/status")) continue;
        /* Close our connection BEFORE start/stop. Stop especially needs this:
           the daemon's shutdown waits for worker threads to exit, and a
           worker blocked on fgets reading our idle TUI connection would
           wedge pthread_join. Daemon also closes our fd on SIGTERM (see
           handle_shutdown), so this is belt-and-suspenders. */
        if (g_conn) { cli_close(g_conn); g_conn = NULL; }
        const char *cmd = NULL;
        const char *stat = NULL;
        switch (choice) {
            case 0: cmd = "start";  stat = "starting daemon..."; break;
            case 1: cmd = "stop";   stat = "stopping daemon (drains writes)..."; break;
            case 2: cmd = "status"; stat = "checking status...";  break;
        }
        tui_status("%s", stat);
        /* Quick repaint so the status bar shows the in-progress message
           before run_capture blocks. */
        int rows, cols; getmaxyx(stdscr, rows, cols);
        attron(COLOR_PAIR(3));
        mvprintw(rows - 1, 0, " %.*s", cols - 1, stat);
        attroff(COLOR_PAIR(3));
        refresh();
        char *sub = (char *)cmd;
        char *argv[] = { "./shard-db", sub, NULL };
        char *out = run_capture_argv(argv);
        tui_status("connected to %s:%d  tls=%s",
                   g_cli_host, g_cli_port, g_cli_tls_enable ? "on" : "off");
        tui_alert(items[choice].label, out ? out : "(no output)");
        free(out);
    }
}

/* ---- Browse menu ---- */

static void browse_object(CliConn *c, const char *dir, const char *object) {
    char req[8192];
    REQ_PRINTF(req,
             "{\"mode\":\"describe-object\",\"dir\":\"%s\",\"object\":\"%s\"}",
             dir, object);
    char *resp = NULL;
    size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) {
        tui_alert("error", "describe-object failed");
        return;
    }
    char title[128];
    snprintf(title, sizeof(title), "%s/%s", dir, object);
    show_response(title, resp);
    free(resp);
}

static int transfer_hex(unsigned char c){
    if(c>='0'&&c<='9')return c-'0';
    if(c>='a'&&c<='f')return c-'a'+10;
    if(c>='A'&&c<='F')return c-'A'+10;
    return -1;
}
static int transfer_code(const char **text,unsigned *code){
    unsigned value=0;
    for(int i=0;i<4;i++){
        int digit=transfer_hex((unsigned char)**text);if(digit<0)return -1;
        (*text)++;value=value*16+(unsigned)digit;
    }
    *code=value;return 0;
}
static char *transfer_string(const char **text){
    const char *start=*text;if(*start!='"')return NULL;
    const char *end=start;cli_json_skip_value(&end);
    size_t raw=(size_t)(end-start);
    if(raw<2||end[-1]!='"')return NULL;
    char *out=malloc(raw);if(!out)return NULL;
    size_t n=0;const char *p=start+1;
    while(p<end-1){
        unsigned code=(unsigned char)*p++;
        if(code<32)goto fail;
        if(code=='\\'){
            unsigned char e=(unsigned char)*p++;
            switch(e){
            case '"':code='"';break;case '\\':code='\\';break;case '/':code='/';break;
            case 'b':code=8;break;case 'f':code=12;break;case 'n':code=10;break;
            case 'r':code=13;break;case 't':code=9;break;
            case 'u':
                if(end-1-p<4||transfer_code(&p,&code))goto fail;
                if(code>=0xd800&&code<=0xdbff){
                    unsigned low=0;
                    if(end-1-p<6||p[0]!='\\'||p[1]!='u')goto fail;
                    p+=2;if(transfer_code(&p,&low)||low<0xdc00||low>0xdfff)goto fail;
                    code=0x10000+((code-0xd800)<<10)+(low-0xdc00);
                }else if(code>=0xdc00&&code<=0xdfff)goto fail;
                if(!code)goto fail;
                if(code>=0x10000){out[n++]=(char)(0xf0|(code>>18));out[n++]=(char)(0x80|((code>>12)&63));}
                else if(code>=0x800)out[n++]=(char)(0xe0|(code>>12));
                if(code>=0x80)out[n++]=(char)(code>=0x800?0x80|((code>>6)&63):0xc0|(code>>6));
                code=code<0x80?code:0x80|(code&63);break;
            default:goto fail;
            }
        }
        out[n++]=(char)code;
    }
    out[n]=0;*text=end;return out;
fail:free(out);return NULL;
}
static int collect_string_array(const char *resp,const char *key,char ***out_arr,int *out_n){
    if(!out_arr||!out_n)return -1;
    *out_arr=NULL;*out_n=0;
    size_t length=0;const char *array=key?cli_json_find_key(resp,key,&length):resp;
    const char *p=array?cli_json_skip_ws(array):NULL;
    if(!p||*p++!='[')return -1;
    char **rows=NULL;int count=0;size_t capacity=0;
    p=cli_json_skip_ws(p);
    while(*p!=']'){
        char *value=transfer_string(&p);if(!value)goto fail;
        if((size_t)count==capacity){
            size_t next=capacity?capacity*2:16;
            if(next>SIZE_MAX/sizeof(*rows)||next>INT_MAX){free(value);goto fail;}
            char **grown=realloc(rows,next*sizeof(*rows));if(!grown){free(value);goto fail;}
            rows=grown;capacity=next;
        }
        rows[count++]=value;p=cli_json_skip_ws(p);
        if(*p==']')break;
        if(*p++!=',')goto fail;
        p=cli_json_skip_ws(p);if(*p==']')goto fail;
    }
    if(!key&&*cli_json_skip_ws(p+1))goto fail;
    *out_arr=rows;*out_n=count;return 0;
fail:
    for(int i=0;i<count;i++)free(rows[i]);
    free(rows);return -1;
}

/* Loop at the object-pick level: ←/q goes back to tenant pick; describe view
   closes back to the object pick. Each level loops until user backs out. */
static void menu_browse_object_list(CliConn *c, const char *dir) {
    for (;;) {
        char req[8192];
        REQ_PRINTF(req, "{\"mode\":\"list-objects\",\"dir\":\"%s\"}", dir);
        char *resp = NULL;
        size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) {
            tui_alert("error", "list-objects failed");
            return;
        }
        char **objs;
        int n = 0;
        if (collect_string_array(resp, "objects", &objs, &n) != 0 || n == 0) {
            if (n == 0) tui_alert(dir, "(no objects in this tenant)");
            else        tui_alert("parse error", resp);
            free(resp);
            return;
        }
        free(resp);
        char title[128];
        snprintf(title, sizeof(title), "%s — pick object", dir);
        const char **view = xmalloc(n * sizeof(*view));
        for (int i = 0; i < n; i++) view[i] = objs[i];
        const char *picked = tui_pick(title, view, n);
        free(view);
        char obj_copy[CLI_NAME_MAX] = "";
        if (picked) snprintf(obj_copy, sizeof(obj_copy), "%s", picked);
        for (int i = 0; i < n; i++) free(objs[i]);
        free(objs);
        if (!obj_copy[0]) return;  /* user backed out → return to tenant pick */
        browse_object(c, dir, obj_copy);
        /* describe view dismissed → loop back to object pick */
    }
}

static void menu_browse(void) {
    CliConn *c = get_conn();
    if (!c) return;
    /* Tenant-pick loop: ← in tenant pick returns to the main menu. */
    for (;;) {
        char *resp = NULL;
        size_t rlen = 0;
        if (cli_query(c, "{\"mode\":\"db-dirs\"}", &resp, &rlen) != 0) {
            tui_alert("error", "db-dirs failed");
            return;
        }
        char **dirs;
        int n = 0;
        if (collect_string_array(resp, NULL, &dirs, &n) != 0 || n == 0) {
            if (n == 0) tui_alert("Browse", "(no allowed tenants — add to dirs.conf)");
            else        tui_alert("parse error", resp);
            free(resp);
            return;
        }
        free(resp);
        const char **view = xmalloc(n * sizeof(*view));
        for (int i = 0; i < n; i++) view[i] = dirs[i];
        const char *picked = tui_pick("Browse — pick tenant", view, n);
        free(view);
        char dir_copy[CLI_NAME_MAX] = "";
        if (picked) snprintf(dir_copy, sizeof(dir_copy), "%s", picked);
        for (int i = 0; i < n; i++) free(dirs[i]);
        free(dirs);
        if (!dir_copy[0]) return;  /* ← in tenant pick → back to main menu */
        menu_browse_object_list(c, dir_copy);
    }
}

/* ---- Query menu ---- */

/* Pick a tenant + object via two list pickers; populate ObjectInfo.
   Loops at each level so ←/q in object pick re-shows the tenant pick;
   ←/q in tenant pick returns -1 (caller drops back to its menu). */
static int pick_object(CliConn *c, ObjectInfo *oi) {
    for (;;) {
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, "{\"mode\":\"db-dirs\"}", &resp, &rlen) != 0) {
            tui_alert("error", "db-dirs failed");
            return -1;
        }
        char **dirs = NULL; int ndirs = 0;
        collect_string_array(resp, NULL, &dirs, &ndirs);
        free(resp);
        if (ndirs == 0) { tui_alert("query", "no tenants — add to dirs.conf"); return -1; }

        const char **vd = xmalloc(ndirs * sizeof(*vd));
        for (int i = 0; i < ndirs; i++) vd[i] = dirs[i];
        const char *dir = tui_pick("pick tenant", vd, ndirs);
        free(vd);
        char dir_copy[CLI_NAME_MAX] = "";
        if (dir) snprintf(dir_copy, sizeof(dir_copy), "%s", dir);
        for (int i = 0; i < ndirs; i++) free(dirs[i]);
        free(dirs);
        if (!dir_copy[0]) return -1;  /* ← in tenant pick → back to caller's menu */

        /* Object pick loop: ← here re-shows tenant pick. */
        for (;;) {
            char req[8192];
            REQ_PRINTF(req, "{\"mode\":\"list-objects\",\"dir\":\"%s\"}", dir_copy);
            if (cli_query(c, req, &resp, &rlen) != 0) {
                tui_alert("error", "list-objects failed");
                return -1;
            }
            char **objs = NULL; int nobjs = 0;
            collect_string_array(resp, "objects", &objs, &nobjs);
            free(resp);
            if (nobjs == 0) { tui_alert(dir_copy, "(no objects)"); break; }

            const char **vo = xmalloc(nobjs * sizeof(*vo));
            for (int i = 0; i < nobjs; i++) vo[i] = objs[i];
            const char *obj = tui_pick("pick object", vo, nobjs);
            free(vo);
            char obj_copy[CLI_NAME_MAX] = "";
            if (obj) snprintf(obj_copy, sizeof(obj_copy), "%s", obj);
            for (int i = 0; i < nobjs; i++) free(objs[i]);
            free(objs);
            if (!obj_copy[0]) break;  /* ← in object pick → re-show tenant pick */

            if (describe_object(c, dir_copy, obj_copy, oi) != 0) {
                tui_alert("error", "describe-object failed");
                continue;  /* let user pick a different object */
            }
            return 0;
        }
    }
}

static void query_insert(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;

    /* Form: key + one row per writable field. Sticky across re-runs so the
       user can change just the key (or one field) and submit again. */
    int nf = oi.nfields + 1;
    FormField *fs = calloc((size_t)nf, sizeof(*fs));
    if (!fs) { tui_alert("error", "out of memory"); return; }
    fs[0].label = "key";
    fs[0].kind  = FF_TEXT;
    for (int i = 0; i < oi.nfields; i++) {
        fs[1 + i].label = oi.fields[i].name;
        fs[1 + i].kind  = FF_TEXT;
    }
    char title[128];
    snprintf(title, sizeof(title), "insert into %s/%s", oi.dir, oi.object);
    tui_status("empty = default   <null> = store NULL   <empty> = store an empty string");

    for (;;) {
        if (tui_form(title, fs, nf) != 0) { free(fs); return; }
        if (!fs[0].value[0]) { tui_alert("insert", "key required"); continue; }

        const char **names = malloc((size_t)oi.nfields * sizeof(*names) + 1);
        const char **vals  = malloc((size_t)oi.nfields * sizeof(*vals) + 1);
        char *req = NULL;
        if (names && vals) {
            for (int i = 0; i < oi.nfields; i++) { names[i] = oi.fields[i].name; vals[i] = fs[1 + i].value; }
            req = cli_build_insert_request(oi.dir, oi.object, fs[0].value, oi.nfields, names, vals);
        }
        free(names); free(vals);
        if (!req) { tui_alert("error", "out of memory"); continue; }

        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "insert failed");
        else { show_response("insert result", resp); free(resp); }
        free(req);
        /* result dismissed → loop back to form with sticky values */
    }
}

/* Single-key form for get/exists. Loops on form ↔ result so ← in result
   re-shows the form with the previous key pre-filled. ← in form exits. */
static void query_single_key(CliConn *c, const char *mode, const char *result_title) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;

    FormField fs[1] = {0};
    fs[0].label = "key";
    fs[0].kind  = FF_TEXT;
    char title[128];
    snprintf(title, sizeof(title), "%s in %s/%s", mode, oi.dir, oi.object);

    for (;;) {
        if (tui_form(title, fs, 1) != 0) return;  /* ← in form → exit op */
        if (!fs[0].value[0]) { tui_alert(mode, "key required"); continue; }

        char req[8192];
        REQ_PRINTF(req,
            "{\"mode\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\",\"key\":\"%s\"}",
            mode, oi.dir, oi.object, esc(fs[0].value));
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) { tui_alert("error", mode); continue; }
        show_response(result_title, resp);
        free(resp);
        /* result dismissed → loop back to form with sticky value */
    }
}

static void query_get(CliConn *c)    { query_single_key(c, "get",    "get result"); }
static void query_exists(CliConn *c) { query_single_key(c, "exists", "exists");     }

/* Multi-key wrapper for get/exists. Both daemon modes accept a `keys` array
   and return shapes the unified renderer handles. */
static void query_keys_op(CliConn *c, const char *mode, const char *result_title) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;

    /* Sticky list across re-runs — comes back from the result with the
       same keys still entered. */
    char keys[64][LIST_ITEM_MAX];
    memset(keys, 0, sizeof(keys));
    int n_keys = 0;

    char title[128];
    snprintf(title, sizeof(title), "%s multiple in %s/%s — TAB adds, ⏎ submits",
             mode, oi.dir, oi.object);

    for (;;) {
        if (tui_list_input(title, "key", keys, 64, &n_keys) != 0) return;

        /* Build keys JSON array from the accumulated list (escaped, never truncated). */
        const char *key_ptrs[64];
        for (int i = 0; i < n_keys; i++) key_ptrs[i] = keys[i];
        char *keys_json = cli_build_keys_array(n_keys, key_ptrs);
        char *req = keys_json
            ? cli_asprintf("{\"mode\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\",\"keys\":%s}",
                           mode, oi.dir, oi.object, keys_json)
            : NULL;
        free(keys_json);
        if (!req) { tui_alert("error", "out of memory"); continue; }

        char preview_title[128];
        snprintf(preview_title, sizeof(preview_title),
                 "%s multiple — query JSON (r=run  ←=back to edit)", mode);
        int act = tui_preview_json(preview_title, req);
        if (act != 1) { free(req); continue; }

        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) {
            tui_alert("error", mode); free(req); continue;
        }
        int act_after = tui_show_table(result_title, resp);
        free(resp);
        if (act_after == 1) prompt_and_export_csv(c, req);
        free(req);
    }
}

static void query_get_many(CliConn *c)    { query_keys_op(c, "get",    "get multiple");    }
static void query_exists_many(CliConn *c) { query_keys_op(c, "exists", "exists multiple"); }

static void query_delete(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    FormField fs[1] = {0};
    fs[0].label = "key"; fs[0].kind = FF_TEXT;
    char title[128];
    snprintf(title, sizeof(title), "delete from %s/%s", oi.dir, oi.object);
    for (;;) {
        if (tui_form(title, fs, 1) != 0) return;
        if (!fs[0].value[0]) { tui_alert("delete", "key required"); continue; }
        char prompt[256];
        snprintf(prompt, sizeof(prompt), "delete '%s' from %s/%s?",
                 fs[0].value, oi.dir, oi.object);
        if (!tui_confirm(prompt)) continue;
        char req[8192];
        REQ_PRINTF(req,
            "{\"mode\":\"delete\",\"dir\":\"%s\",\"object\":\"%s\",\"key\":\"%s\"}",
            oi.dir, oi.object, esc(fs[0].value));
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) { tui_alert("error", "delete failed"); continue; }
        show_response("delete result", resp);
        free(resp);
    }
}

/* Update: form with key + one row per field. Empty fields are skipped on
   submit (server keeps the existing value), so the user only fills in what
   they want to change. */
static void query_update(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    int nf = oi.nfields + 1;
    FormField *fs = calloc((size_t)nf, sizeof(*fs));
    if (!fs) { tui_alert("error", "out of memory"); return; }
    fs[0].label = "key"; fs[0].kind = FF_TEXT;
    for (int i = 0; i < oi.nfields; i++) {
        fs[1 + i].label = oi.fields[i].name;
        fs[1 + i].kind  = FF_TEXT;
    }
    char title[128];
    snprintf(title, sizeof(title), "update %s/%s", oi.dir, oi.object);
    tui_status("empty = keep current value   <null> = set NULL   <empty> = set empty string");

    for (;;) {
        if (tui_form(title, fs, nf) != 0) { free(fs); return; }
        if (!fs[0].value[0]) { tui_alert("update", "key required"); continue; }

        const char **names = malloc((size_t)oi.nfields * sizeof(*names) + 1);
        const char **vals  = malloc((size_t)oi.nfields * sizeof(*vals) + 1);
        char *req = NULL;
        if (names && vals) {
            for (int i = 0; i < oi.nfields; i++) { names[i] = oi.fields[i].name; vals[i] = fs[1 + i].value; }
            req = cli_build_update_request(oi.dir, oi.object, fs[0].value, oi.nfields, names, vals);
        }
        free(names); free(vals);
        if (!req) { tui_alert("error", "out of memory"); continue; }

        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "update failed");
        else { show_response("update result", resp); free(resp); }
        free(req);
    }
}

/* Keys: paginated key listing (no values). Server always returns
   ["k1","k2",...]; tui_show_table renders as a single-column table. */
static void query_keys(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    FormField fs[2] = {0};
    fs[0].label = "offset"; fs[0].kind = FF_NUMBER; snprintf(fs[0].value, sizeof(fs[0].value), "0");
    fs[1].label = "limit";  fs[1].kind = FF_NUMBER; snprintf(fs[1].value, sizeof(fs[1].value), "100");
    for (;;) {
        if (tui_form("keys — paging", fs, 2) != 0) return;
        char req[8192];
        REQ_PRINTF(req,
            "{\"mode\":\"keys\",\"dir\":\"%s\",\"object\":\"%s\","
            "\"offset\":%d,\"limit\":%d}",
            oi.dir, oi.object, atoi(fs[0].value), atoi(fs[1].value));
        int act = tui_preview_json("keys — query JSON (r=run  ←=back to edit)", req);
        if (act != 1) continue;
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) { tui_alert("error", "keys failed"); continue; }
        int act_after = tui_show_table("keys", resp);
        free(resp);
        if (act_after == 1) prompt_and_export_csv(c, req);
    }
}

/* Fetch: paginated record listing without criteria. Same UX as find but
   without the criteria builder (server walks stable (shard, hash16) order;
   offset paging keeps working without a cursor). */
static void query_fetch(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    FormField fs[2] = {0};
    fs[0].label = "offset"; fs[0].kind = FF_NUMBER; snprintf(fs[0].value, sizeof(fs[0].value), "0");
    fs[1].label = "limit";  fs[1].kind = FF_NUMBER; snprintf(fs[1].value, sizeof(fs[1].value), "50");

    int *fld_sel = calloc(oi.nfields, sizeof(int));
    if (fld_sel) for (int i = 0; i < oi.nfields; i++) fld_sel[i] = 1;
    const char *fld_choices[MAX_FIELDS_CACHED + 1];
    for (int i = 0; i < oi.nfields; i++) fld_choices[i] = oi.fields[i].name;
    fld_choices[oi.nfields] = NULL;

    for (;;) {
        if (tui_form("fetch — paging", fs, 2) != 0) { free(fld_sel); return; }
        if (tui_multi_pick("fields to project (space toggle, ⏎ confirm)",
                           fld_choices, oi.nfields, fld_sel) != 0) continue;

        char *fields_json = projection_json(&oi, fld_sel);
        if (!fields_json) { tui_alert("error", "out of memory"); continue; }

        char req[8192];
        REQ_PRINTF(req,
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\","
            "\"offset\":%d,\"limit\":%d,\"fields\":%s}",
            oi.dir, oi.object, atoi(fs[0].value), atoi(fs[1].value), fields_json);
        free(fields_json);
        int act = tui_preview_json("fetch — query JSON (r=run  ←=back to edit)", req);
        if (act != 1) continue;
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) { tui_alert("error", "fetch failed"); continue; }
        int act_after = tui_show_table("fetch result", resp);
        free(resp);
        if (act_after == 1) prompt_and_export_csv(c, req);
    }
}

/* Aggregate spec — one row per (fn, field, alias). count and exists don't
   need a field; sum/avg/min/max do. List-with-actions UX same as criteria. */
typedef struct {
    char fn[16];
    char field[CLI_NAME_MAX];
    char alias[CLI_NAME_MAX];
} AggRow;

#define MAX_AGG_ROWS 8

static const char *const AGG_FNS[] = { "count", "sum", "avg", "min", "max", NULL };

/* *out is in/out — pre-filled values turn this into an edit dialog,
   empty values get sensible defaults for "add new". */
static int prompt_one_agg(const ObjectInfo *oi, AggRow *out) {
    const char *field_choices[MAX_FIELDS_CACHED + 2];
    field_choices[0] = "(none)";
    for (int i = 0; i < oi->nfields; i++) field_choices[1 + i] = oi->fields[i].name;
    field_choices[1 + oi->nfields] = NULL;

    int editing = (out->fn[0] != '\0');

    FormField fs[3] = {0};
    fs[0].label = "function"; fs[0].kind = FF_CHOICE; fs[0].choices = AGG_FNS;
    snprintf(fs[0].value, sizeof(fs[0].value), "%s",
             editing ? out->fn : "count");
    fs[1].label = "field";    fs[1].kind = FF_CHOICE; fs[1].choices = field_choices;
    snprintf(fs[1].value, sizeof(fs[1].value), "%s",
             editing && out->field[0] ? out->field : "(none)");
    fs[2].label = "alias";    fs[2].kind = FF_TEXT;
    snprintf(fs[2].value, sizeof(fs[2].value), "%s",
             editing ? out->alias : "");

    const char *title = editing
        ? "edit aggregate (sum/avg/min/max need field; count is optional)"
        : "add aggregate (sum/avg/min/max need field; count is optional)";
    if (tui_form(title, fs, 3) != 0) return -1;
    snprintf(out->fn,    sizeof(out->fn),    "%s", fs[0].value);
    snprintf(out->field, sizeof(out->field), "%s", fs[1].value);
    if (fs[2].value[0]) {
        snprintf(out->alias, sizeof(out->alias), "%s", fs[2].value);
    } else if (fs[1].value[0] && strcmp(fs[1].value, "(none)") != 0) {
        snprintf(out->alias, sizeof(out->alias), "%s_%s",
                 fs[0].value, fs[1].value);
    } else {
        snprintf(out->alias, sizeof(out->alias), "%s", fs[0].value);
    }
    return 0;
}

static char *pack_aggs(const AggRow *rows, int n) {
    if (n <= 0) return strdup("[]");
    char *out = strdup("[");
    for (int i = 0; out && i < n; i++) {
        char *item;
        if (strcmp(rows[i].field, "(none)") == 0 || rows[i].field[0] == '\0')
            item = cli_asprintf("{\"fn\":\"%s\",\"alias\":\"%s\"}",
                                esc(rows[i].fn), esc(rows[i].alias));
        else
            item = cli_asprintf("{\"fn\":\"%s\",\"field\":\"%s\",\"alias\":\"%s\"}",
                                esc(rows[i].fn), esc(rows[i].field), esc(rows[i].alias));
        char *next = item ? cli_asprintf("%s%s%s", out, i ? "," : "", item) : NULL;
        free(item);
        free(out);
        out = next;
    }
    if (!out) return NULL;
    char *fin = cli_asprintf("%s]", out);
    free(out);
    return fin;
}

/* Sticky variant — caller owns rows[]/n_io so the spec list survives
   across re-runs (same pattern as tui_criteria_builder). */
static int build_agg_specs(const ObjectInfo *oi,
                           AggRow *rows, int *n_io,
                           char **specs_out) {
    int sel = 0;
    for (;;) {
        int n = *n_io;
        MenuItem items[MAX_AGG_ROWS + 2];
        char labels[MAX_AGG_ROWS + 2][128];
        int total = 0;
        for (int i = 0; i < n; i++) {
            const char *f = (rows[i].field[0] && strcmp(rows[i].field, "(none)") != 0)
                            ? rows[i].field : "*";
            snprintf(labels[total], sizeof(labels[0]),
                     "%-6s %-20s as %s", rows[i].fn, f, rows[i].alias);
            items[total].label = labels[total];
            items[total].hint  = "⏎ edit   d/DEL delete";
            total++;
        }
        snprintf(labels[total], sizeof(labels[0]), "[+] add aggregate");
        items[total].label = labels[total];
        items[total].hint  = "open form for the next fn/field/alias";
        int idx_add = total;
        total++;
        snprintf(labels[total], sizeof(labels[0]), "[✓] submit (%d aggregate%s)",
                 n, n == 1 ? "" : "s");
        items[total].label = labels[total];
        items[total].hint  = "build the JSON aggregates array and continue";
        int idx_submit = total;
        total++;

        int choice = tui_menu_at("aggregate spec builder", items, total, &sel);
        if (choice < 0) { *specs_out = NULL; return -1; }
        if (choice == idx_submit) { *specs_out = pack_aggs(rows, n); return 0; }
        if (choice == idx_add) {
            if (n >= MAX_AGG_ROWS) { tui_alert("aggregate", "max specs reached"); continue; }
            AggRow row = {0};  /* empty → prompt uses defaults */
            if (prompt_one_agg(oi, &row) == 0) {
                rows[n++] = row;
                *n_io = n;
                sel = idx_add;
            }
            continue;
        }
        /* Existing row — small action menu: edit, delete. */
        MenuItem actions[] = {
            { "edit",   "change function, field, or alias" },
            { "delete", "remove this aggregate from the list" },
        };
        int act = tui_menu("aggregate action", actions, 2);
        if (act == 0) {
            AggRow edit_row = rows[choice];
            if (prompt_one_agg(oi, &edit_row) == 0)
                rows[choice] = edit_row;
        } else if (act == 1) {
            if (tui_confirm("delete this aggregate?")) {
                for (int i = choice; i < n - 1; i++) rows[i] = rows[i + 1];
                n--;
                *n_io = n;
                if (sel >= n) sel = n;
            }
        }
    }
}

/* Extract aggregate aliases from a packed specs JSON, e.g.
   [{"fn":"sum","field":"amount","alias":"total"},...] → ["total","..."].
   Used to populate the order_by dropdown so the user picks an alias by name
   instead of typing it. Returns count; out is filled with NULL-term'd
   pointers into the heap (caller frees each + the array). */
static int extract_agg_aliases(const char *specs, char ***out) {
    int cap = 8, n = 0;
    char **arr = malloc(cap * sizeof(char *));
    const char *p = specs;
    while (*p) {
        const char *q = strstr(p, "\"alias\"");
        if (!q) break;
        q = strchr(q, ':');
        if (!q) break;
        q++;
        while (*q == ' ' || *q == '\t') q++;
        if (*q != '"') { p = q; continue; }
        q++;
        const char *s = q;
        while (*q && *q != '"') q++;
        size_t L = (size_t)(q - s);
        if (n >= cap) {
            cap *= 2;
            char **t = xrealloc_or_free(arr, (size_t)cap * sizeof(char *));
            if (!t) { *out = NULL; return 0; }
            arr = t;
        }
        arr[n] = malloc(L + 1);
        memcpy(arr[n], s, L);
        arr[n][L] = '\0';
        n++;
        p = q + 1;
    }
    *out = arr;
    return n;
}

static void query_aggregate(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;

    /* Sticky group_by selection across re-runs. */
    int *grp_sel = calloc(oi.nfields, sizeof(int));
    const char *fld_choices[MAX_FIELDS_CACHED + 1];
    for (int i = 0; i < oi.nfields; i++) fld_choices[i] = oi.fields[i].name;
    fld_choices[oi.nfields] = NULL;

    /* Sticky criteria + agg-spec + having rows across re-runs.
       Zero-initialised so the row-count counters and the underlying field
       buffers start in a known state — cppcheck flags reads of agg_rows[i]
       before the user has filled row i, even though the loop only iterates
       up to *_n which starts at 0. Defensive zero-init removes the
       warning and costs nothing in practice. */
    CritRow crit_rows[MAX_CRIT_ROWS] = {0};
    int crit_n = 0;
    AggRow agg_rows[MAX_AGG_ROWS] = {0};
    int agg_n = 0;
    CritRow having_rows[MAX_CRIT_ROWS] = {0};
    int having_n = 0;

    /* Sticky form fields for limit / order_by / order — kept outside all
       loops so the user's choices persist when they ← from the result. */
    static const char *const ord_dir[] = { "asc", "desc", NULL };
    FormField fs[3] = {0};
    fs[0].label = "limit";    fs[0].kind = FF_NUMBER;
    snprintf(fs[0].value, sizeof(fs[0].value), "100");
    fs[1].label = "order_by"; fs[1].kind = FF_CHOICE;
    snprintf(fs[1].value, sizeof(fs[1].value), "(none)");
    fs[2].label = "order";    fs[2].kind = FF_CHOICE;
    fs[2].choices = ord_dir;
    snprintf(fs[2].value, sizeof(fs[2].value), "desc");

    /* Outer loop: criteria. ← in criteria → exit op. */
    for (;;) {
        char *crit = NULL;
        if (tui_criteria_builder(&oi, crit_rows, &crit_n, &crit) != 0) { free(grp_sel); return; }

        /* Spec loop: ← in specs → re-show criteria. */
        for (;;) {
            char *specs = NULL;
            if (build_agg_specs(&oi, agg_rows, &agg_n, &specs) != 0) { free(crit); crit = NULL; break; }

            /* Aliases drive order_by dropdown — rebuilt each time the spec
               list changes. */
            char **aliases;
            int n_aliases = extract_agg_aliases(specs, &aliases);
            const char **ord_choices = malloc((n_aliases + 2) * sizeof(*ord_choices));
            ord_choices[0] = "(none)";
            for (int i = 0; i < n_aliases; i++) ord_choices[1 + i] = aliases[i];
            ord_choices[1 + n_aliases] = NULL;
            fs[1].choices = ord_choices;

            /* If the previously-chosen order_by alias no longer exists in
               the rebuilt list, reset it to (none). */
            int found = 0;
            for (int i = 0; ord_choices[i]; i++)
                if (strcmp(ord_choices[i], fs[1].value) == 0) { found = 1; break; }
            if (!found) snprintf(fs[1].value, sizeof(fs[1].value), "(none)");

            /* having — second criteria layer that operates on aggregate
               aliases instead of object fields. Build a synthetic
               ObjectInfo whose fields[] holds the aliases so the same
               criteria builder works. */
            ObjectInfo having_oi;
            memset(&having_oi, 0, sizeof(having_oi));
            snprintf(having_oi.dir,    sizeof(having_oi.dir),    "%s", oi.dir);
            snprintf(having_oi.object, sizeof(having_oi.object), "%s — having (post-group filter)",
                     oi.object);
            having_oi.nfields = n_aliases > MAX_FIELDS_CACHED ? MAX_FIELDS_CACHED : n_aliases;
            for (int i = 0; i < having_oi.nfields; i++) {
                snprintf(having_oi.fields[i].name, sizeof(having_oi.fields[i].name),
                         "%s", aliases[i]);
            }

            char *having_json = NULL;
            if (having_oi.nfields == 0) {
                /* No aliases yet — skip having entirely. */
                having_json = strdup("[]");
            } else if (tui_criteria_builder(&having_oi, having_rows, &having_n,
                                            &having_json) != 0) {
                /* ← in having → re-show spec builder. */
                for (int i = 0; i < n_aliases; i++) free(aliases[i]);
                free(aliases);
                free(ord_choices);
                free(specs);
                continue;
            }

            /* group_by + form loop: ← in form → re-show group_by;
               ← in group_by → re-show specs. */
            for (;;) {
                if (tui_multi_pick(
                        "group_by — fields to group on (skip → no grouping)",
                        fld_choices, oi.nfields, grp_sel) != 0) break;

                /* Form ↔ result inner loop. */
                for (;;) {
                    if (tui_form("aggregate — limit / order_by / order", fs, 3) != 0)
                        goto next_group;  /* ← in form → re-show group_by */

                    /* Build group_by JSON array. */
                    char *grp_json = names_array_json(&oi, grp_sel);

                    int limv = atoi(fs[0].value);
                    if (limv < 0) limv = 0;

                    /* order_by is optional. (none) → omit the field. */
                    char *ob_clause = NULL;
                    if (strcmp(fs[1].value, "(none)") != 0 && fs[1].value[0])
                        ob_clause = cli_asprintf(",\"order_by\":\"%s\"", esc(fs[1].value));

                    char *req = (grp_json)
                        ? cli_asprintf(
                            "{\"mode\":\"aggregate\",\"dir\":\"%s\",\"object\":\"%s\","
                            "\"criteria\":%s,\"aggregates\":%s,\"group_by\":%s,"
                            "\"having\":%s%s,\"order\":\"%s\",\"limit\":%d}",
                            oi.dir, oi.object, crit, specs, grp_json,
                            having_json, ob_clause ? ob_clause : "", esc(fs[2].value), limv)
                        : NULL;
                    free(grp_json);
                    free(ob_clause);
                    if (!req) { tui_alert("error", "out of memory"); continue; }

                    int act = tui_preview_json(
                        "aggregate — query JSON (r=run  ←=back to edit)", req);
                    if (act == 2) {
                        run_explain(c, req, "explain — aggregate plan");
                        free(req);
                        continue;
                    }
                    if (act != 1) { free(req); continue; }

                    char *resp = NULL; size_t rlen = 0;
                    int rc = cli_query(c, req, &resp, &rlen);
                    if (rc != 0 || !resp) {
                        tui_alert("error", "aggregate failed");
                        free(resp); free(req); continue;
                    }
                    int act_after = tui_show_table("aggregate result", resp);
                    free(resp);
                    if (act_after == 1) prompt_and_export_csv(c, req);
                    free(req);
                }
            next_group:
                /* group_by/form layer exited — break to re-show spec builder. */
                break;
            }
            for (int i = 0; i < n_aliases; i++) free(aliases[i]);
            free(aliases);
            free(ord_choices);
            free(specs);
            free(having_json);
        }
        if (crit) free(crit);
    }
}

static void query_count(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;

    /* Caller-owned criteria state — sticky across runs so ← from result
       returns to a builder still showing the rows you typed. */
    CritRow crit_rows[MAX_CRIT_ROWS];
    int crit_n = 0;

    /* Loop: criteria builder → preview → result. ← in builder exits the op,
       ← in preview returns to criteria, ← in result returns to criteria. */
    for (;;) {
        char *crit = NULL;
        if (tui_criteria_builder(&oi, crit_rows, &crit_n, &crit) != 0) return;

        char *req = cli_asprintf(
            "{\"mode\":\"count\",\"dir\":\"%s\",\"object\":\"%s\",\"criteria\":%s}",
            oi.dir, oi.object, crit);
        free(crit);
        if (!req) { tui_alert("error", "out of memory"); continue; }

        int act = tui_preview_json("count — query JSON (r=run  ←=back to edit)", req);
        if (act == 2) {
            run_explain(c, req, "explain — count plan");
            free(req);
            continue;
        }
        if (act != 1) { free(req); continue; }

        char *resp = NULL; size_t rlen = 0;
        int rc = cli_query(c, req, &resp, &rlen);
        if (rc != 0) { tui_alert("error", "count failed"); free(req); continue; }
        int act_after = tui_show_table("count result", resp);
        free(resp);
        if (act_after == 1) prompt_and_export_csv(c, req);
        free(req);
    }
}

static void query_find(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;

    /* Sticky paging form values across re-runs. */
    static const char *const ord_dir_find[] = { "asc", "desc", NULL };
    /* order_by choices = "(none)" + each object field name. */
    const char *ord_by_choices[MAX_FIELDS_CACHED + 2];
    ord_by_choices[0] = "(none)";
    for (int i = 0; i < oi.nfields; i++) ord_by_choices[1 + i] = oi.fields[i].name;
    ord_by_choices[1 + oi.nfields] = NULL;

    FormField fs[4] = {0};
    fs[0].label = "offset";   fs[0].kind = FF_NUMBER;
    snprintf(fs[0].value, sizeof(fs[0].value), "0");
    fs[1].label = "limit";    fs[1].kind = FF_NUMBER;
    snprintf(fs[1].value, sizeof(fs[1].value), "50");
    fs[2].label = "order_by"; fs[2].kind = FF_CHOICE;
    fs[2].choices = ord_by_choices;
    snprintf(fs[2].value, sizeof(fs[2].value), "(none)");
    fs[3].label = "order";    fs[3].kind = FF_CHOICE;
    fs[3].choices = ord_dir_find;
    snprintf(fs[3].value, sizeof(fs[3].value), "asc");

    /* Sticky field selection — start with all fields selected. */
    int *fld_sel = calloc(oi.nfields, sizeof(int));
    if (fld_sel) for (int i = 0; i < oi.nfields; i++) fld_sel[i] = 1;
    const char *fld_choices[MAX_FIELDS_CACHED + 1];
    for (int i = 0; i < oi.nfields; i++) fld_choices[i] = oi.fields[i].name;
    fld_choices[oi.nfields] = NULL;

    /* Sticky criteria — survive across re-runs of the find loop. */
    CritRow crit_rows[MAX_CRIT_ROWS];
    int crit_n = 0;

    /* Outer loop: criteria → form → result → form → result …
       ← in form → re-show criteria. ← in criteria → exit op. */
    for (;;) {
        char *crit = NULL;
        if (tui_criteria_builder(&oi, crit_rows, &crit_n, &crit) != 0) { free(fld_sel); return; }

        for (;;) {
            if (tui_form("find — paging / order", fs, 4) != 0) {
                /* ← in paging form → back to criteria builder */
                free(crit);
                break;
            }

            /* Field picker: multi-select from oi.fields. ← here → back to form. */
            if (tui_multi_pick("fields to project (space toggle, ⏎ confirm, ← back)",
                               fld_choices, oi.nfields, fld_sel) != 0) {
                /* user cancelled field pick → re-show form */
                continue;
            }

            /* Build fields JSON array. Empty selection → empty array (= all
               fields in the response). */
            char *fields_json = projection_json(&oi, fld_sel);
            if (!fields_json) { tui_alert("error", "out of memory"); continue; }

            int offv = atoi(fs[0].value);
            int limv = atoi(fs[1].value);
            if (limv <= 0) limv = 50;

            /* order_by is optional. (none) → omit. */
            char *ob_clause = NULL;
            if (strcmp(fs[2].value, "(none)") != 0 && fs[2].value[0])
                ob_clause = cli_asprintf(",\"order_by\":\"%s\",\"order\":\"%s\"",
                                         esc(fs[2].value), esc(fs[3].value));

            /* No format hint — tui_show_table handles every shape the
               daemon emits today (default array-of-objects, format=rows
               envelope, scalars, plain objects). One render path for all
               data-returning queries. */
            char *req = cli_asprintf(
                "{\"mode\":\"find\",\"dir\":\"%s\",\"object\":\"%s\",\"criteria\":%s,"
                "\"offset\":%d,\"limit\":%d,\"fields\":%s%s}",
                oi.dir, oi.object, crit, offv, limv, fields_json, ob_clause ? ob_clause : "");
            free(fields_json);
            free(ob_clause);
            if (!req) { tui_alert("error", "out of memory"); continue; }

            int act = tui_preview_json("find — query JSON (r=run  ←=back to edit)", req);
            if (act == 2) {
                run_explain(c, req, "explain — find plan");
                free(req);
                continue;
            }
            if (act != 1) { free(req); continue; }

            char *resp = NULL; size_t rlen = 0;
            int rc = cli_query(c, req, &resp, &rlen);
            if (rc != 0 || !resp) {
                tui_alert("error", "find failed"); free(resp); free(req); continue;
            }
            int act_after = tui_show_table("find result", resp);
            free(resp);
            if (act_after == 1) prompt_and_export_csv(c, req);
            free(req);
            /* result dismissed → loop back to paging form */
        }
        /* form loop exited → re-show criteria builder */
    }
}

static void menu_query(void) {
    CliConn *c = get_conn();
    if (!c) return;
    int sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "insert",       "single insert by key with field values" },
            { "get",          "fetch a single record by key" },
            { "get multiple", "fetch multiple records by key (TAB adds each)" },
            { "update",       "update fields on an existing record" },
            { "delete",       "delete a single record by key (confirms)" },
            { "exists",       "check whether a key is present" },
            { "exists multiple", "check presence of multiple keys (TAB adds each)" },
            { "find",         "criteria builder + offset/limit, table output" },
            { "count",        "criteria builder, returns matching count" },
            { "aggregate",    "sum/avg/min/max/count + group_by + criteria" },
            { "keys",         "paginated key listing (no values)" },
            { "fetch",        "paginated record listing (no criteria)" },
        };
        int choice = tui_menu_at("Query", items, 12, &sel);
        if (choice < 0) return;
        switch (choice) {
            case 0:  query_insert(c);       break;
            case 1:  query_get(c);          break;
            case 2:  query_get_many(c);     break;
            case 3:  query_update(c);       break;
            case 4:  query_delete(c);       break;
            case 5:  query_exists(c);       break;
            case 6:  query_exists_many(c);  break;
            case 7:  query_find(c);         break;
            case 8:  query_count(c);        break;
            case 9:  query_aggregate(c);    break;
            case 10: query_keys(c);         break;
            case 11: query_fetch(c);        break;
        }
    }
}

/* ---- Schema menu ---- */

/* Pick a tenant alone (no object). Returns malloc'd dir or NULL when user
   backs out (←/q at the picker). Single-level pick — caller handles its own
   loop / fallback if it wants to repeat. */
static char *pick_tenant(CliConn *c) {
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, "{\"mode\":\"db-dirs\"}", &resp, &rlen) != 0) return NULL;
    char **dirs = NULL; int n = 0;
    collect_string_array(resp, NULL, &dirs, &n);
    free(resp);
    if (n == 0) { tui_alert("(none)", "no tenants in dirs.conf"); return NULL; }
    /* calloc (vs malloc) is just to keep -Wmaybe-uninitialized happy
       under -O2 + LTO; the loop below would populate every slot anyway. */
    const char **vd = calloc((size_t)n, sizeof(*vd));
    if (!vd) {
        for (int i = 0; i < n; i++) free(dirs[i]);
        free(dirs);
        return NULL;
    }
    for (int i = 0; i < n; i++) vd[i] = dirs[i];
    const char *picked = tui_pick("pick tenant", vd, n);
    free(vd);
    char *out = picked ? strdup(picked) : NULL;
    for (int i = 0; i < n; i++) free(dirs[i]);
    free(dirs);
    return out;
}

static void schema_create_object(CliConn *c) {
    char *dir = pick_tenant(c);
    if (!dir) return;

    FormField fs[5] = {0};
    fs[0].label = "object";  fs[0].kind = FF_TEXT;
    fs[1].label = "splits";  fs[1].kind = FF_NUMBER; snprintf(fs[1].value, sizeof(fs[1].value), "16");
    fs[2].label = "max_key"; fs[2].kind = FF_NUMBER; snprintf(fs[2].value, sizeof(fs[2].value), "64");
    fs[3].label = "fields";  fs[3].kind = FF_TEXT;   /* e.g. "name:varchar:64,age:int"; use ; when a definition has commas */
    fs[4].label = "indexes"; fs[4].kind = FF_TEXT;   /* comma-separated */
    if (tui_form("create-object", fs, 5) != 0) { free(dir); return; }
    if (!fs[0].value[0] || !fs[3].value[0]) {
        tui_alert("create-object", "object name and fields are required");
        free(dir); return;
    }

    /* Build fields[] and indexes[] arrays from the typed lists. */
    char *fields_json = list_to_json(fs[3].value);
    char *indexes_json = list_to_json(fs[4].value);
    if (!fields_json || !indexes_json) {
        tui_alert("error", "out of memory");
        free(fields_json); free(indexes_json); free(dir);
        return;
    }

    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"%s\","
        "\"splits\":%d,\"max_key\":%d,\"fields\":%s,\"indexes\":%s}",
        esc(dir), esc(fs[0].value), atoi(fs[1].value), atoi(fs[2].value), fields_json, indexes_json);
    free(dir);
    free(fields_json);
    free(indexes_json);

    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "create-object failed");
    else { show_response("create-object", resp); free(resp); }
}

static void schema_drop_object(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    char prompt[128];
    snprintf(prompt, sizeof(prompt), "drop %s/%s — delete all data?", oi.dir, oi.object);
    if (!tui_confirm(prompt)) return;
    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"drop-object\",\"dir\":\"%s\",\"object\":\"%s\"}", oi.dir, oi.object);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "drop failed");
    else { show_response("drop-object", resp); free(resp); }
}

static void schema_add_field(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    FormField fs[1] = {0};
    fs[0].label = "fields"; fs[0].kind = FF_TEXT;  /* CSV, e.g. "city:varchar:32,age:int" */
    if (tui_form("add-field (list; use ; when a definition has commas)", fs, 1) != 0) return;
    if (!fs[0].value[0]) return;

    char *fields_json = list_to_json(fs[0].value);
    if (!fields_json) { tui_alert("error", "out of memory"); return; }

    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"add-field\",\"dir\":\"%s\",\"object\":\"%s\",\"fields\":%s}",
        oi.dir, oi.object, fields_json);
    free(fields_json);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "add-field failed");
    else { show_response("add-field", resp); free(resp); }
}

static const char *pick_field(const ObjectInfo *oi, const char *title) {
    if (oi->nfields == 0) { tui_alert(title, "(no fields)"); return NULL; }
    const char **vf = xmalloc(oi->nfields * sizeof(*vf));
    for (int i = 0; i < oi->nfields; i++) vf[i] = oi->fields[i].name;
    const char *picked = tui_pick(title, vf, oi->nfields);
    free(vf);
    return picked;  /* points into oi — valid until oi changes */
}

static void schema_remove_field(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    const char *fld = pick_field(&oi, "remove field");
    if (!fld) return;
    char prompt[128];
    snprintf(prompt, sizeof(prompt), "tombstone field '%s'?", fld);
    if (!tui_confirm(prompt)) return;

    char req[8192];
    char *efld = cli_json_escape_alloc(fld);
    if (!efld) return;
    REQ_PRINTF(req,
        "{\"mode\":\"remove-field\",\"dir\":\"%s\",\"object\":\"%s\",\"fields\":[\"%s\"]}",
        oi.dir, oi.object, efld);
    free(efld);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "remove-field failed");
    else { show_response("remove-field", resp); free(resp); }
}

static void schema_rename_field(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    const char *old = pick_field(&oi, "rename — old name");
    if (!old) return;
    char old_copy[CLI_NAME_MAX]; snprintf(old_copy, sizeof(old_copy), "%s", old);

    FormField fs[1] = {0};
    fs[0].label = "new name"; fs[0].kind = FF_TEXT;
    if (tui_form("rename-field", fs, 1) != 0) return;
    if (!fs[0].value[0]) return;

    char req[8192];
    char *eold = cli_json_escape_alloc(old_copy), *enew = cli_json_escape_alloc(fs[0].value);
    if (!eold || !enew) { free(eold); free(enew); return; }
    REQ_PRINTF(req,
        "{\"mode\":\"rename-field\",\"dir\":\"%s\",\"object\":\"%s\",\"old\":\"%s\",\"new\":\"%s\"}",
        oi.dir, oi.object, eold, enew);
    free(eold); free(enew);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "rename-field failed");
    else { show_response("rename-field", resp); free(resp); }
}

static void schema_add_index(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    FormField fs[1] = {0};
    fs[0].label = "field (or a+b)"; fs[0].kind = FF_TEXT;
    if (tui_form("add-index", fs, 1) != 0) return;
    if (!fs[0].value[0]) return;

    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"add-index\",\"dir\":\"%s\",\"object\":\"%s\",\"field\":\"%s\"}",
        oi.dir, oi.object, esc(fs[0].value));
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "add-index failed");
    else { show_response("add-index", resp); free(resp); }
}

static void schema_reindex(CliConn *c) {
    MenuItem items[] = {
        { "all",      "rebuild every index in every tenant (slow on big DBs)" },
        { "tenant",   "rebuild every index in one tenant" },
        { "object",   "rebuild indexes for a single object" },
    };
    int sel = tui_menu("reindex scope", items, 3);
    if (sel < 0) return;

    char req[8192];
    if (sel == 0) {
        if (!tui_confirm("reindex EVERYTHING — this can take minutes")) return;
        REQ_PRINTF(req, "{\"mode\":\"reindex\"}");
    } else if (sel == 1) {
        char *dir = pick_tenant(c);
        if (!dir) return;
        REQ_PRINTF(req, "{\"mode\":\"reindex\",\"dir\":\"%s\"}", dir);
        free(dir);
    } else {
        ObjectInfo oi;
        if (pick_object(c, &oi) != 0) return;
        REQ_PRINTF(req,
            "{\"mode\":\"reindex\",\"dir\":\"%s\",\"object\":\"%s\"}",
            oi.dir, oi.object);
    }
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "reindex failed");
    else { show_response("reindex", resp); free(resp); }
}

static void schema_remove_index(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    if (oi.nindexes == 0) { tui_alert("remove-index", "(no indexes)"); return; }
    const char **vi = xmalloc(oi.nindexes * sizeof(*vi));
    for (int i = 0; i < oi.nindexes; i++) vi[i] = oi.indexes[i];
    const char *picked = tui_pick("remove which index", vi, oi.nindexes);
    free(vi);
    if (!picked) return;
    char picked_copy[CLI_NAME_MAX]; snprintf(picked_copy, sizeof(picked_copy), "%s", picked);

    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"remove-index\",\"dir\":\"%s\",\"object\":\"%s\",\"field\":\"%s\"}",
        oi.dir, oi.object, picked_copy);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "remove-index failed");
    else { show_response("remove-index", resp); free(resp); }
}

static void menu_schema(void) {
    CliConn *c = get_conn();
    if (!c) return;
    /* Loop the schema menu so ← inside a sub-action returns here, not all
       the way to the main menu. ← in this menu returns to the main menu.
       sel persists across iterations so back-nav lands on the previously-
       used row, not at the top. */
    int sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "create-object", "name + splits + max_key + fields/indexes CSV" },
            { "drop-object",   "delete an object and all its data (confirm prompt)" },
            { "add-field",     "extend schema by appending typed fields" },
            { "remove-field",  "tombstone a field (data reclaimed on vacuum)" },
            { "rename-field",  "metadata-only rename, preserves data" },
            { "add-index",     "build a new index (single or composite)" },
            { "remove-index",  "drop an existing index" },
            { "reindex",       "rebuild indexes (all / tenant / object)" },
        };
        int choice = tui_menu_at("Schema", items, 8, &sel);
        if (choice < 0) return;
        switch (choice) {
            case 0: schema_create_object(c); break;
            case 1: schema_drop_object(c);   break;
            case 2: schema_add_field(c);     break;
            case 3: schema_remove_field(c);  break;
            case 4: schema_rename_field(c);  break;
            case 5: schema_add_index(c);     break;
            case 6: schema_remove_index(c);  break;
            case 7: schema_reindex(c);       break;
        }
    }
}

/* ---- Maintenance menu ---- */

static void simple_op(CliConn *c, const char *mode, const char *title, int confirm) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    if (confirm) {
        char p[128];
        snprintf(p, sizeof(p), "%s %s/%s — proceed?", mode, oi.dir, oi.object);
        if (!tui_confirm(p)) return;
    }
    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\"}",
        mode, oi.dir, oi.object);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", title);
    else { show_response(title, resp); free(resp); }
}

/* Form-driven vacuum — exposes the optional `compact` and `splits` flags so
   operators can drop tombstoned fields and/or reshard from inside the TUI.
   Empty splits = no reshard; empty compact = vacuum without dropping
   removed fields' bytes. */
static void maintenance_vacuum(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;

    static const char *YESNO[] = { "no", "yes", NULL };
    FormField fs[2] = {0};
    fs[0].label = "compact";  fs[0].kind = FF_CHOICE; fs[0].choices = YESNO;
    fs[1].label = "splits";   fs[1].kind = FF_NUMBER;
    /* Pre-fill splits with current value as a reminder of the starting point. */
    snprintf(fs[1].value, sizeof(fs[1].value), "%d", oi.splits);
    if (tui_form("vacuum — compact tombstones / reshard", fs, 2) != 0) return;

    int compact = (fs[0].value[0] == 'y' || fs[0].value[0] == 'Y' || fs[0].value[0] == '1');
    int new_splits = atoi(fs[1].value);
    if (new_splits == oi.splits) new_splits = 0; /* no reshard */

    /* Build optional flag fragments — server treats omitted fields as defaults. */
    char compact_frag[32] = "";
    char splits_frag[32]  = "";
    if (compact)         snprintf(compact_frag, sizeof(compact_frag), ",\"compact\":true");
    if (new_splits > 0)  snprintf(splits_frag, sizeof(splits_frag),  ",\"splits\":%d", new_splits);

    if (compact || new_splits > 0) {
        char p[160];
        snprintf(p, sizeof(p), "vacuum %s/%s — compact=%s splits=%s — proceed?",
                 oi.dir, oi.object,
                 compact ? "yes" : "no",
                 new_splits > 0 ? fs[1].value : "(no reshard)");
        if (!tui_confirm(p)) return;
    }

    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"vacuum\",\"dir\":\"%s\",\"object\":\"%s\"%s%s}",
        oi.dir, oi.object, compact_frag, splits_frag);

    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "vacuum");
    else { show_response("vacuum", resp); free(resp); }
}

static void menu_maintenance(void) {
    CliConn *c = get_conn();
    if (!c) return;
    int sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "vacuum",   "compact tombstones + (optional) reshard" },
            { "truncate", "delete all records (confirm)" },
            { "backup",   "snapshot copy of the object's data" },
        };
        int choice = tui_menu_at("Maintenance", items, 3, &sel);
        if (choice < 0) return;
        switch (choice) {
            case 0: maintenance_vacuum(c); break;
            case 1: simple_op(c, "truncate", "truncate", 1); break;
            case 2: simple_op(c, "backup",   "backup",   0); break;
        }
    }
}

/* ---- Auth menu ---- */

static void auth_list_tokens(CliConn *c) {
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, "{\"mode\":\"list-tokens\"}", &resp, &rlen) != 0) {
        tui_alert("error", "list-tokens failed"); return;
    }
    tui_show_table("tokens", resp);
    free(resp);
}

static void auth_list_ips(CliConn *c) {
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, "{\"mode\":\"list-ips\"}", &resp, &rlen) != 0) {
        tui_alert("error", "list-ips failed"); return;
    }
    show_response("allowed IPs", resp);
    free(resp);
}

static const char *const SCOPE_CHOICES[] = { "global", "tenant", "object", NULL };
static const char *const PERM_CHOICES[]  = { "r", "rw", "rwx", NULL };

/* Read 16 random bytes from /dev/urandom and emit as 32 hex chars. */
static int gen_random_token(char *out, size_t out_sz) {
    if (out_sz < 33) return -1;
    FILE *f = fopen("/dev/urandom", "rb");
    if (!f) return -1;
    unsigned char raw[16];
    size_t n = fread(raw, 1, sizeof(raw), f);
    fclose(f);
    if (n != sizeof(raw)) return -1;
    static const char *hex = "0123456789abcdef";
    for (int i = 0; i < 16; i++) {
        out[i*2]     = hex[raw[i] >> 4];
        out[i*2 + 1] = hex[raw[i] & 0x0f];
    }
    out[32] = '\0';
    return 0;
}

static void auth_add_token(CliConn *c) {
    /* Step 1: scope */
    FormField fs0[1] = {0};
    fs0[0].label = "scope"; fs0[0].kind = FF_CHOICE; fs0[0].choices = SCOPE_CHOICES;
    snprintf(fs0[0].value, sizeof(fs0[0].value), "global");
    if (tui_form("add-token: pick scope (←→ cycle)", fs0, 1) != 0) return;

    char chosen_dir[CLI_NAME_MAX] = "", chosen_obj[CLI_NAME_MAX] = "";

    /* Step 2: tenant + (optionally) object pickers when scope demands. */
    if (strcmp(fs0[0].value, "tenant") == 0) {
        char *d = pick_tenant(c);
        if (!d) return;
        snprintf(chosen_dir, sizeof(chosen_dir), "%s", d);
        free(d);
    } else if (strcmp(fs0[0].value, "object") == 0) {
        ObjectInfo oi;
        if (pick_object(c, &oi) != 0) return;
        snprintf(chosen_dir, sizeof(chosen_dir), "%s", oi.dir);
        snprintf(chosen_obj, sizeof(chosen_obj), "%s", oi.object);
    }

    /* Step 3: perm */
    FormField fs1[1] = {0};
    fs1[0].label = "perm"; fs1[0].kind = FF_CHOICE; fs1[0].choices = PERM_CHOICES;
    snprintf(fs1[0].value, sizeof(fs1[0].value), "rw");
    if (tui_form("add-token: pick perm (r=read, rw=write, rwx=admin)", fs1, 1) != 0) return;

    /* Step 4: auto-generate the token. */
    char tok[64];
    if (gen_random_token(tok, sizeof(tok)) != 0) {
        tui_alert("add-token", "could not read /dev/urandom"); return;
    }

    char req[8192];
    if (chosen_dir[0] && chosen_obj[0]) {
        REQ_PRINTF(req,
            "{\"mode\":\"add-token\",\"token\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\",\"perm\":\"%s\"}",
            tok, chosen_dir, chosen_obj, fs1[0].value);
    } else if (chosen_dir[0]) {
        REQ_PRINTF(req,
            "{\"mode\":\"add-token\",\"token\":\"%s\",\"dir\":\"%s\",\"perm\":\"%s\"}",
            tok, chosen_dir, fs1[0].value);
    } else {
        REQ_PRINTF(req,
            "{\"mode\":\"add-token\",\"token\":\"%s\",\"perm\":\"%s\"}",
            tok, fs1[0].value);
    }
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) {
        tui_alert("error", "add-token failed"); return;
    }
    if (strstr(resp, "\"error\"")) {
        tui_alert("add-token", resp);
    } else {
        char body[1024];
        snprintf(body, sizeof(body),
            "Token created. SAVE THIS — it is shown only once:\n\n"
            "  %s\n\n"
            "scope: %s%s%s%s\n"
            "perm : %s\n",
            tok,
            chosen_dir[0] ? chosen_dir : "global",
            chosen_obj[0] ? "/" : "",
            chosen_obj[0] ? chosen_obj : "",
            chosen_dir[0] ? "" : "",
            fs1[0].value);
        tui_alert("add-token — copy this token", body);
    }
    free(resp);
}

/* Pick a token row from the list-tokens response. Returns the chosen
   fingerprint (caller frees) or NULL. */
static char *pick_token_fingerprint(CliConn *c) {
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, "{\"mode\":\"list-tokens\"}", &resp, &rlen) != 0) {
        tui_alert("error", "list-tokens failed"); return NULL;
    }
    /* Walk array, build one menu line per token: "fp   scope   perm". */
    int max = 256;
    char (*labels)[160] = malloc(max * sizeof(*labels));
    char (*fps)[64]     = malloc(max * sizeof(*fps));
    int n = 0;
    const char *p = resp;
    while (*p && *p != '[') p++;
    if (*p != '[') { free(labels); free(fps); free(resp); tui_alert("tokens", "(empty)"); return NULL; }
    p++;
    while (*p && n < max) {
        while (*p == ' ' || *p == ',' || *p == '\n' || *p == '\t') p++;
        if (*p == ']' || !*p) break;
        if (*p != '{') break;
        const char *start = p;
        int depth = 0;
        do {
            if (*p == '{') depth++;
            else if (*p == '}') depth--;
            if (*p) p++;
        } while (depth > 0 && *p);
        size_t L = (size_t)(p - start);
        /* Pull fp/scope/perm from this object slice. */
        char fp[64] = "", scope[64] = "", perm[8] = "";
        const char *q = start;
        const char *end = start + L;
        while (q < end) {
            if (*q != '"') { q++; continue; }
            q++;
            const char *ks = q;
            while (q < end && *q != '"') q++;
            size_t klen = (size_t)(q - ks);
            if (q < end) q++;
            while (q < end && (*q == ' ' || *q == ':' || *q == '\t')) q++;
            if (*q != '"') continue;
            q++;
            const char *vs = q;
            while (q < end && *q != '"') { if (*q == '\\' && q+1<end) q++; q++; }
            size_t vlen = (size_t)(q - vs);
            if (q < end) q++;
            if (klen == 5 && memcmp(ks, "token", 5) == 0)
                snprintf(fp, sizeof(fp), "%.*s", (int)vlen, vs);
            else if (klen == 5 && memcmp(ks, "scope", 5) == 0)
                snprintf(scope, sizeof(scope), "%.*s", (int)vlen, vs);
            else if (klen == 4 && memcmp(ks, "perm", 4) == 0)
                snprintf(perm, sizeof(perm), "%.*s", (int)vlen, vs);
        }
        snprintf(labels[n], sizeof(labels[0]), "%-15s  %-30s  %s", fp, scope, perm);
        snprintf(fps[n], sizeof(fps[0]), "%s", fp);
        n++;
    }
    free(resp);
    if (n == 0) {
        free(labels); free(fps);
        tui_alert("tokens", "(no tokens registered)");
        return NULL;
    }
    MenuItem *items = calloc(n, sizeof(*items));
    for (int i = 0; i < n; i++) items[i].label = labels[i];
    int idx = tui_menu("pick token to remove (fingerprint  scope  perm)", items, n);
    free(items);
    char *out = NULL;
    if (idx >= 0) out = strdup(fps[idx]);
    free(labels); free(fps);
    return out;
}

static void auth_remove_token(CliConn *c) {
    char *fp = pick_token_fingerprint(c);
    if (!fp) return;
    char prompt[128];
    snprintf(prompt, sizeof(prompt), "remove token '%s' ?", fp);
    if (!tui_confirm(prompt)) { free(fp); return; }
    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"remove-token\",\"fingerprint\":\"%s\"}", fp);
    free(fp);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "remove-token failed");
    else { show_response("remove-token", resp); free(resp); }
}

static void auth_add_ip(CliConn *c) {
    FormField fs[1] = {0};
    fs[0].label = "ip"; fs[0].kind = FF_TEXT;
    if (tui_form("add-ip (v4 or v6)", fs, 1) != 0) return;
    if (!fs[0].value[0]) return;
    char req[8192];
    REQ_PRINTF(req, "{\"mode\":\"add-ip\",\"ip\":\"%s\"}", esc(fs[0].value));
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "add-ip failed");
    else { show_response("add-ip", resp); free(resp); }
}

static void auth_remove_ip(CliConn *c) {
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, "{\"mode\":\"list-ips\"}", &resp, &rlen) != 0) {
        tui_alert("error", "list-ips failed"); return;
    }
    char **ips = NULL; int n = 0;
    collect_string_array(resp, NULL, &ips, &n);
    free(resp);
    if (n == 0) { tui_alert("remove-ip", "(no allowed IPs)"); return; }
    const char **vi = xmalloc(n * sizeof(*vi));
    for (int i = 0; i < n; i++) vi[i] = ips[i];
    const char *picked = tui_pick("remove which IP", vi, n);
    free(vi);
    char picked_copy[CLI_NAME_MAX] = "";
    if (picked) snprintf(picked_copy, sizeof(picked_copy), "%s", picked);
    for (int i = 0; i < n; i++) free(ips[i]);
    free(ips);
    if (!picked_copy[0]) return;
    if (!tui_confirm("remove this IP?")) return;
    char req[8192];
    REQ_PRINTF(req, "{\"mode\":\"remove-ip\",\"ip\":\"%s\"}", picked_copy);
    char *resp2 = NULL; size_t rlen2 = 0;
    if (cli_query(c, req, &resp2, &rlen2) != 0) tui_alert("error", "remove-ip failed");
    else { show_response("remove-ip", resp2); free(resp2); }
}

static void menu_auth(void) {
    CliConn *c = get_conn();
    if (!c) return;
    int sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "list-tokens",  "fingerprint + scope + perm of every token" },
            { "add-token",    "global / tenant / object scope, r|rw|rwx perm" },
            { "remove-token", "paste full token to remove" },
            { "list-ips",     "trusted IPs (bypass token check)" },
            { "add-ip",       "add a trusted IP (v4 or v6)" },
            { "remove-ip",    "pick a trusted IP to remove" },
        };
        int choice = tui_menu_at("Auth", items, 6, &sel);
        if (choice < 0) return;
        switch (choice) {
            case 0: auth_list_tokens(c);  break;
            case 1: auth_add_token(c);    break;
            case 2: auth_remove_token(c); break;
            case 3: auth_list_ips(c);     break;
            case 4: auth_add_ip(c);       break;
            case 5: auth_remove_ip(c);    break;
        }
    }
}

/* ---- Schema Transfer menu ---- schema export/import for local→prod bootstrap.
   No data, no tokens — just object/dir/index definitions. Roundtrip uses
   the existing db-dirs, list-objects, describe-object, and create-object
   modes; no server-side changes needed. */

/* Reconstruct the "name:type[:size][:scale]" spec string the daemon expects
   when it parses a fields.conf entry. describe-object emits the on-disk
   varchar size (= N+2 for the length prefix), so we strip 2 to recover the
   user-facing N. Numeric P (precision) isn't preserved — describe-object
   only round-trips S (scale) — so we default P=18 (max int64 digits) on
   export. P is informational; it doesn't affect storage. */


static int transfer_quote(FILE *out,const char *s,size_t n){
    static const char hex[]="0123456789abcdef";
    if(fputc('"',out)==EOF)return -1;
    for(size_t i=0;i<n;i++){
        unsigned char c=(unsigned char)s[i];
        if(c=='"'||c=='\\'){if(fputc('\\',out)==EOF||fputc(c,out)==EOF)return -1;}
        else if(c<32){char escape[6]={'\\','u','0','0',hex[c>>4],hex[c&15]};if(fwrite(escape,1,6,out)!=6)return -1;}
        else if(fputc(c,out)==EOF)return -1;
    }
    return fputc('"',out)==EOF?-1:0;
}
static int transfer_specs(FILE *out,const char *array,size_t length){
    if(length<2||array[0]!='['||array[length-1]!=']')return -1;
    const char *p=array+1,*end=array+length-1;int first=1;
    while((p=cli_json_skip_ws(p))<end){
        if(*p!='{')return -1;
        const char *start=p;cli_json_skip_value(&p);if(p>end)return -1;
        size_t n=0;const char *spec=cli_json_find_key(start,"spec",&n);
        if(!spec||n<2||spec[0]!='"'||spec[n-1]!='"'||spec+n>p)return -1;
        if((!first&&fputc(',',out)==EOF)||fwrite(spec,1,n,out)!=n)return -1;
        first=0;p=cli_json_skip_ws(p);
        if(p<end){if(*p++!=',')return -1;if(cli_json_skip_ws(p)==end)return -1;}
    }
    return 0;
}
static int transfer_publish(FILE *stage,const char *path){
    if(ferror(stage)||fflush(stage)||fseek(stage,0,SEEK_SET))return -1;
    size_t n=strlen(path);if(n>SIZE_MAX-16)return -1;
    char *temporary=malloc(n+16);if(!temporary)return -1;
    snprintf(temporary,n+16,"%s.tmp.XXXXXX",path);int fd=mkstemp(temporary);
    if(fd<0){free(temporary);return -1;}
    FILE *out=fdopen(fd,"w");if(!out){close(fd);unlink(temporary);free(temporary);return -1;}
    int error=0;char block[8192];size_t take;
    while((take=fread(block,1,sizeof(block),stage)))if(fwrite(block,1,take,out)!=take){error=1;break;}
    if(ferror(stage)||ferror(out)||fflush(out)||fsync(fileno(out)))error=1;
    if(fclose(out))error=1;
    if(!error&&rename(temporary,path))error=1;
    if(error)unlink(temporary);
    free(temporary);return error?-1:0;
}
static int transfer_request(CliConn *c,const char *mode,const char *dir,
    const char *object,char **response,size_t *length){
    *response=NULL;*length=0;
    char *request=NULL;size_t n=0;FILE *out=open_memstream(&request,&n);
    if(!out)return -1;
    int error=fputs("{\"mode\":",out)==EOF||transfer_quote(out,mode,strlen(mode));
    if(!error&&dir)error=fputs(",\"dir\":",out)==EOF||transfer_quote(out,dir,strlen(dir));
    if(!error&&object)error=fputs(",\"object\":",out)==EOF||transfer_quote(out,object,strlen(object));
    if(fputc('}',out)==EOF)error=1;
    if(fclose(out))error=1;
    if(!error)error=cli_query(c,request,response,length)!=0;
    free(request);
    if(!error&&(!*response||cli_json_find_key(*response,"error",length)))error=1;
    return error?-1:0;
}
static void schema_transfer_export(CliConn *c){
    FormField field[1]={0};field[0].label="output path";field[0].kind=FF_TEXT;
    snprintf(field[0].value,sizeof(field[0].value),"schema.json");
    if(tui_form("export-schema → file",field,1))return;
    if(!field[0].value[0]){tui_alert("export","output path required");return;}
    FILE *stage=tmpfile();if(!stage){tui_alert("export","cannot stage schema manifest");return;}
    char *response=NULL;size_t length=0;char **dirs=NULL;int ndirs=0,total=0,first=1,error=0;
    if(transfer_request(c,"db-dirs",NULL,NULL,&response,&length))error=1;
    if(!error&&collect_string_array(response,NULL,&dirs,&ndirs))error=1;
    free(response);response=NULL;
    if(fputs("{\"dirs\":[",stage)==EOF)error=1;
    for(int i=0;i<ndirs&&!error;i++)if((i&&fputc(',',stage)==EOF)||transfer_quote(stage,dirs[i],strlen(dirs[i])))error=1;
    if(fputs("],\"objects\":[",stage)==EOF)error=1;
    for(int i=0;i<ndirs&&!error;i++){
        char **objects=NULL;int count=0;
        if(transfer_request(c,"list-objects",dirs[i],NULL,&response,&length))error=1;
        if(!error&&collect_string_array(response,"objects",&objects,&count))error=1;
        free(response);response=NULL;
        for(int j=0;j<count&&!error;j++){
            if(transfer_request(c,"describe-object",dirs[i],objects[j],&response,&length)){error=1;free(response);response=NULL;break;}
            size_t fn=0,in=0;const char *fields=cli_json_find_key(response,"fields",&fn),*indexes=cli_json_find_key(response,"indexes",&in);
            if(!fields||!indexes){error=1;free(response);response=NULL;break;}
            if((!first&&fputc(',',stage)==EOF)||fputs("{\"dir\":",stage)==EOF||transfer_quote(stage,dirs[i],strlen(dirs[i]))||
               fputs(",\"object\":",stage)==EOF||transfer_quote(stage,objects[j],strlen(objects[j])))error=1;
            const char *names[]={"splits","max_key","streams","auto_key","declaration_layout"};
            for(size_t k=0;k<sizeof(names)/sizeof(names[0])&&!error;k++){
                size_t n=0;const char *value=cli_json_find_key(response,names[k],&n);
                if(value&&(fprintf(stage,",\"%s\":",names[k])<0||fwrite(value,1,n,stage)!=n))error=1;
            }
            if(!error&&(fputs(",\"fields\":[",stage)==EOF||transfer_specs(stage,fields,fn)||
                fputs("],\"indexes\":",stage)==EOF||fwrite(indexes,1,in,stage)!=in||fputc('}',stage)==EOF))error=1;
            first=0;total++;free(response);response=NULL;
        }
        for(int j=0;j<count;j++)free(objects[j]);
        free(objects);
    }
    if(fputs("]}\n",stage)==EOF)error=1;
    if(!error&&transfer_publish(stage,field[0].value))error=1;
    if(fclose(stage))error=1;
    for(int i=0;i<ndirs;i++)free(dirs[i]);
    free(dirs);free(response);
    if(error)tui_alert("export","schema export failed; no complete new manifest published");
    else{char message[128];snprintf(message,sizeof(message),"exported %d objects",total);tui_alert("export-schema",message);}
}


/* Walk a JSON array of object entries and dispatch one create-object per row.
   Each row has dir/object/splits/max_key/fields[]/indexes[]. We pass the
   entry's `fields` and `indexes` arrays through verbatim — the manifest's
   shape exactly matches what create-object expects. */
typedef struct {
    CliConn *c;
    int      created;
    int      skipped;   /* if_not_exists hit */
    int      failed;
    int      if_not_exists;
} ImportCtx;

static int import_object_cb(const char *elem, size_t len, void *ctx) {
    ImportCtx *ic = (ImportCtx *)ctx;

    /* Wedge "if_not_exists":true into the create-object request between
       its closing brace and the elem's bytes. Easiest: copy elem verbatim,
       prepend mode + suffix-inject the flag. */
    char dir[CLI_NAME_MAX] = "", object[CLI_NAME_MAX] = "";
    /* We need dir+object to log progress; everything else passed through. */
    /* Tiny manual scan for our two keys. */
    const char *p = elem, *end = elem + len;
    while (p < end) {
        const char *k = strchr(p, '"');
        if (!k || k >= end) break;
        k++;
        const char *kend = strchr(k, '"');
        if (!kend || kend >= end) break;
        size_t klen = (size_t)(kend - k);
        const char *colon = strchr(kend, ':');
        if (!colon || colon >= end) break;
        const char *vs = colon + 1;
        while (vs < end && (*vs == ' ' || *vs == '\t')) vs++;
        if (vs >= end) break;
        if (klen == 3 && memcmp(k, "dir", 3) == 0 && *vs == '"') {
            const char *ve = strchr(vs + 1, '"');
            if (ve && (size_t)(ve - vs - 1) < sizeof(dir)) {
                memcpy(dir, vs + 1, ve - vs - 1);
                dir[ve - vs - 1] = '\0';
            }
        } else if (klen == 6 && memcmp(k, "object", 6) == 0 && *vs == '"') {
            const char *ve = strchr(vs + 1, '"');
            if (ve && (size_t)(ve - vs - 1) < sizeof(object)) {
                memcpy(object, vs + 1, ve - vs - 1);
                object[ve - vs - 1] = '\0';
            }
        }
        p = colon + 1;
        /* Skip past this value naively — fine since we only care about two
           keys and any miss just means we move on. */
        const char *next = strchr(p, ',');
        if (!next || next >= end) break;
        p = next + 1;
    }

    /* Build request: prepend mode, append if_not_exists if requested. */
    if(len<2||len>INT_MAX||len>SIZE_MAX-256){ic->failed++;return 0;}
    size_t req_cap=len+256;
    char *req=malloc(req_cap);
    if(!req){ic->failed++;return 0;}
    /* The manifest entry is {"dir":"...","object":"...","splits":...,...}.
       create-object expects the same shape under mode "create-object", so
       we just prepend "mode":"create-object", into the entry. */
    if (len < 2) { free(req); ic->failed++; return 0; }
    int n;
    if (ic->if_not_exists) {
        n = snprintf(req, req_cap,
            "{\"mode\":\"create-object\",\"if_not_exists\":true,%.*s",
            (int)(len - 1), elem + 1);
    } else {
        n = snprintf(req, req_cap,
            "{\"mode\":\"create-object\",%.*s",
            (int)(len - 1), elem + 1);
    }
    if(n<0||(size_t)n>=req_cap){free(req);ic->failed++;return 0;}

    char *resp = NULL; size_t rlen = 0;
    int rc = cli_query(ic->c, req, &resp, &rlen);
    free(req);
    if (rc != 0 || !resp) { ic->failed++; if (resp) free(resp); return 0; }
    /* Parse status/error from response. */
    if (strstr(resp, "\"status\":\"created\""))    ic->created++;
    else if (strstr(resp, "\"status\":\"exists\""))ic->skipped++;
    else if (strstr(resp, "\"error\":"))           ic->failed++;
    else                                           ic->created++;
    free(resp);
    return 0;
}

/* Walk the JSON manifest array. Reuses the json_array_iter logic from views.c
   indirectly via collect_string_array isn't quite the right shape — we need
   the per-element raw slice. So mini-walker inline. */
static int import_walk_objects(const char *manifest, ImportCtx *ic) {
    /* Find "objects": [ ... ]. */
    const char *p = strstr(manifest, "\"objects\"");
    if (!p) return -1;
    p = strchr(p, '[');
    if (!p) return -1;
    p++;
    int depth = 0;
    const char *elem_start = NULL;
    while (*p) {
        if (*p == '"') {
            p++;
            while (*p && *p != '"') {
                if (*p == '\\' && p[1]) p++;
                p++;
            }
            if (*p == '"') p++;
            continue;
        }
        if (*p == '{') {
            if (depth == 0) elem_start = p;
            depth++;
        } else if (*p == '}') {
            depth--;
            if (depth == 0 && elem_start) {
                size_t len = (size_t)(p - elem_start + 1);
                import_object_cb(elem_start, len, ic);
                elem_start = NULL;
            }
        } else if (*p == ']' && depth == 0) {
            return 0;
        }
        p++;
    }
    return 0;
}

static void schema_transfer_import(CliConn *c) {
    FormField fs[2] = {0};
    fs[0].label = "input path"; fs[0].kind = FF_TEXT;
    snprintf(fs[0].value, sizeof(fs[0].value), "schema.json");
    static const char *const ne_choices[] = { "skip-existing", "fail-on-collision", NULL };
    fs[1].label = "on collision"; fs[1].kind = FF_CHOICE; fs[1].choices = ne_choices;
    snprintf(fs[1].value, sizeof(fs[1].value), "skip-existing");
    if (tui_form("import-schema ← file", fs, 2) != 0) return;
    if (!fs[0].value[0]) { tui_alert("import", "input path required"); return; }

    FILE *in = fopen(fs[0].value, "r");
    if (!in) { tui_alert("import", "cannot open file for reading"); return; }
    fseek(in, 0, SEEK_END);
    long sz = ftell(in);
    fseek(in, 0, SEEK_SET);
    if (sz <= 0 || sz > 100*1024*1024) {
        tui_alert("import", "manifest is empty or larger than 100 MB");
        fclose(in); return;
    }
    char *buf = malloc((size_t)sz + 1);
    if (!buf) { tui_alert("import", "out of memory"); fclose(in); return; }
    if (fread(buf, 1, (size_t)sz, in) != (size_t)sz) {
        tui_alert("import", "short read");
        free(buf); fclose(in); return;
    }
    buf[sz] = '\0';
    fclose(in);

    ImportCtx ic = { c, 0, 0, 0,
                     strcmp(fs[1].value, "skip-existing") == 0 ? 1 : 0 };
    if (import_walk_objects(buf, &ic) != 0) {
        tui_alert("import", "manifest is missing 'objects' array — not a valid export");
        free(buf); return;
    }
    free(buf);

    char msg[512];
    snprintf(msg, sizeof(msg),
        "import complete:\n"
        "  created : %d\n"
        "  skipped : %d   (already existed)\n"
        "  failed  : %d\n\n"
        "no data was copied — only schema/index definitions.",
        ic.created, ic.skipped, ic.failed);
    tui_alert("import-schema", msg);
}

static void menu_schema_transfer(void) {
    CliConn *c = get_conn();
    if (!c) return;
    int sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "export schema", "write all dir/object/index definitions to a JSON file (no data)" },
            { "import schema", "replay an exported manifest against this DB (recreate objects)" },
        };
        int choice = tui_menu_at("Schema Transfer", items, 2, &sel);
        if (choice < 0) return;
        switch (choice) {
            case 0: schema_transfer_export(c); break;
            case 1: schema_transfer_import(c); break;
        }
    }
}

/* ---- Bulk menu ---- mass-insert / update / delete via files or criteria.

   bulk-insert (JSON file): server reads a JSON array of {"id":"k","data":{...}}
   bulk-insert-delimited:    server reads a CSV file with header row
   bulk-update (criteria):   updates fields on every record matching criteria
   bulk-update (JSON file):  per-key partial update; only fields present in `data` overwrite
   bulk-update-delimited:    CSV with key + per-field overrides
   bulk-delete (criteria):   deletes every matching record (with limit/dry_run)

   We pass file paths through `file` so the daemon does the file I/O — keeps
   the wire small even for huge imports. dry_run on the criteria-driven ops
   reports what would be affected without making changes. */

static void bulk_insert_json(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    static const char *const yn[] = { "no", "yes", NULL };
    FormField fs[2] = {0};
    fs[0].label = "JSON file path"; fs[0].kind = FF_TEXT;
    fs[1].label = "if_not_exists (skip dupes)"; fs[1].kind = FF_CHOICE;
    fs[1].choices = yn;
    snprintf(fs[1].value, sizeof(fs[1].value), "no");
    for (;;) {
        if (tui_form("bulk-insert from JSON file", fs, 2) != 0) return;
        if (!fs[0].value[0]) { tui_alert("bulk-insert", "path required"); continue; }
        int ifne = strcmp(fs[1].value, "yes") == 0;
        char req[8192];
        REQ_PRINTF(req,
            "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"%s\",\"file\":\"%s\"%s}",
            oi.dir, oi.object, esc(fs[0].value),
            ifne ? ",\"if_not_exists\":true" : "");
        int act = tui_preview_json("bulk-insert — query JSON", req);
        if (act != 1) continue;
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) {
            tui_alert("error", "bulk-insert failed"); continue;
        }
        show_response("bulk-insert result", resp);
        free(resp);
    }
}

static void bulk_insert_csv(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    static const char *const yn[] = { "no", "yes", NULL };
    FormField fs[3] = {0};
    fs[0].label = "CSV file path"; fs[0].kind = FF_TEXT;
    fs[1].label = "delimiter";     fs[1].kind = FF_TEXT;
    snprintf(fs[1].value, sizeof(fs[1].value), "|");
    fs[2].label = "if_not_exists (skip dupes)"; fs[2].kind = FF_CHOICE;
    fs[2].choices = yn;
    snprintf(fs[2].value, sizeof(fs[2].value), "no");
    for (;;) {
        if (tui_form("bulk-insert from CSV file", fs, 3) != 0) return;
        if (!fs[0].value[0]) { tui_alert("bulk-insert", "path required"); continue; }
        if (!fs[1].value[0]) { tui_alert("bulk-insert", "delimiter required"); continue; }
        int ifne = strcmp(fs[2].value, "yes") == 0;
        char req[8192];
        REQ_PRINTF(req,
            "{\"mode\":\"bulk-insert-delimited\",\"dir\":\"%s\",\"object\":\"%s\","
            "\"file\":\"%s\",\"delimiter\":\"%s\"%s}",
            oi.dir, oi.object, esc(fs[0].value), esc_delim(fs[1].value),
            ifne ? ",\"if_not_exists\":true" : "");
        int act = tui_preview_json("bulk-insert-delimited — query JSON", req);
        if (act != 1) continue;
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) {
            tui_alert("error", "bulk-insert-delimited failed"); continue;
        }
        show_response("bulk-insert result", resp);
        free(resp);
    }
}

static void bulk_update_criteria(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;

    /* Sticky matching-criteria, CAS-guard criteria, and new-values across
       re-runs. The CAS guard is re-verified per record under the wrlock,
       closing the phase-1/phase-2 race window — same semantics as the
       single-op `if`. */
    CritRow crit_rows[MAX_CRIT_ROWS];
    int crit_n = 0;
    CritRow if_rows[MAX_CRIT_ROWS];
    int if_n = 0;

    /* "value" form has one field per writable schema field. Empty fields
       are skipped (no change applied); non-empty become the new value. */
    int nf = oi.nfields;
    FormField *value_fs = calloc(nf, sizeof(*value_fs));
    for (int i = 0; i < nf; i++) {
        value_fs[i].label = oi.fields[i].name;
        value_fs[i].kind  = FF_TEXT;
    }

    /* Final form: limit + dry_run + optional CAS guard. */
    static const char *const yn[] = { "yes", "no", NULL };
    static const char *const ny[] = { "no", "yes", NULL };
    FormField extra_fs[3] = {0};
    extra_fs[0].label = "limit (0 = all)"; extra_fs[0].kind = FF_NUMBER;
    snprintf(extra_fs[0].value, sizeof(extra_fs[0].value), "0");
    extra_fs[1].label = "dry_run";          extra_fs[1].kind = FF_CHOICE;
    extra_fs[1].choices = yn;
    snprintf(extra_fs[1].value, sizeof(extra_fs[1].value), "yes");
    extra_fs[2].label = "with `if` CAS guard?"; extra_fs[2].kind = FF_CHOICE;
    extra_fs[2].choices = ny;
    snprintf(extra_fs[2].value, sizeof(extra_fs[2].value), "no");

    for (;;) {
        char *crit = NULL;
        if (tui_criteria_builder(&oi, crit_rows, &crit_n, &crit) != 0) {
            free(value_fs); return;
        }
        for (;;) {
            if (tui_form("bulk-update — values to set (empty = leave alone)",
                         value_fs, nf) != 0) { free(crit); break; }
            if (tui_form("bulk-update — limit / dry_run / CAS guard",
                         extra_fs, 3) != 0) continue;

            char *if_json = NULL;
            if (strcmp(extra_fs[2].value, "yes") == 0) {
                if (tui_criteria_builder(&oi, if_rows, &if_n, &if_json) != 0)
                    continue;
            }

            /* Build "value" object from non-empty fields (escaped). */
            const char **vnames = calloc((size_t)nf + 1, sizeof(*vnames));
            const char **vvals  = calloc((size_t)nf + 1, sizeof(*vvals));
            char *value_json = NULL;
            if (vnames && vvals) {
                for (int i = 0; i < nf; i++) { vnames[i] = oi.fields[i].name; vvals[i] = value_fs[i].value; }
                value_json = cli_build_value_object(nf, vnames, vvals);
            }
            free(vnames); free(vvals);
            if (!value_json) { tui_alert("error", "out of memory"); free(if_json); continue; }

            int dry = strcmp(extra_fs[1].value, "yes") == 0;
            int limv = atoi(extra_fs[0].value);

            /* Empty if-array (user said yes but added zero rows) → omit
               the field; daemon's `cas_ncrit > 0` gate would skip it
               anyway, but keeping the wire small is clearer. */
            int has_if = (if_json && if_n > 0);

            size_t req_cap = strlen(crit) + strlen(value_json) + 2048
                             + (has_if ? strlen(if_json) : 0);
            char *req = malloc(req_cap);
            if (!req) { tui_alert("error", "out of memory"); free(value_json); free(if_json); continue; }
            if (has_if) {
                snprintf(req, req_cap,
                    "{\"mode\":\"bulk-update\",\"dir\":\"%s\",\"object\":\"%s\","
                    "\"criteria\":%s,\"value\":%s,\"if\":%s,"
                    "\"limit\":%d,\"dry_run\":%s}",
                    oi.dir, oi.object, crit, value_json, if_json,
                    limv, dry ? "true" : "false");
            } else {
                snprintf(req, req_cap,
                    "{\"mode\":\"bulk-update\",\"dir\":\"%s\",\"object\":\"%s\","
                    "\"criteria\":%s,\"value\":%s,\"limit\":%d,\"dry_run\":%s}",
                    oi.dir, oi.object, crit, value_json,
                    limv, dry ? "true" : "false");
            }
            free(if_json);
            free(value_json);

            int act = tui_preview_json("bulk-update — query JSON", req);
            if (act != 1) { free(req); continue; }
            if (!dry && !tui_confirm("dry_run=no — really update all matching records?")) {
                free(req);
                continue;
            }
            char *resp = NULL; size_t rlen = 0;
            int rc = cli_query(c, req, &resp, &rlen);
            free(req);
            if (rc != 0 || !resp) {
                tui_alert("error", "bulk-update failed");
                free(resp); continue;
            }
            show_response("bulk-update result", resp);
            free(resp);
        }
    }
}

static void bulk_update_json(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    FormField fs[1] = {0};
    fs[0].label = "JSON file path"; fs[0].kind = FF_TEXT;
    for (;;) {
        if (tui_form("bulk-update from JSON file (per-key partial)", fs, 1) != 0) return;
        if (!fs[0].value[0]) { tui_alert("bulk-update", "path required"); continue; }
        char req[8192];
        REQ_PRINTF(req,
            "{\"mode\":\"bulk-update\",\"dir\":\"%s\",\"object\":\"%s\",\"file\":\"%s\"}",
            oi.dir, oi.object, esc(fs[0].value));
        int act = tui_preview_json("bulk-update (JSON) — query JSON", req);
        if (act != 1) continue;
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) {
            tui_alert("error", "bulk-update failed"); continue;
        }
        show_response("bulk-update result", resp);
        free(resp);
    }
}

static void bulk_update_csv(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    FormField fs[2] = {0};
    fs[0].label = "CSV file path"; fs[0].kind = FF_TEXT;
    fs[1].label = "delimiter";     fs[1].kind = FF_TEXT;
    snprintf(fs[1].value, sizeof(fs[1].value), ",");
    for (;;) {
        if (tui_form("bulk-update from CSV (key + field overrides)", fs, 2) != 0) return;
        if (!fs[0].value[0]) { tui_alert("bulk-update", "path required"); continue; }
        char req[8192];
        REQ_PRINTF(req,
            "{\"mode\":\"bulk-update-delimited\",\"dir\":\"%s\",\"object\":\"%s\","
            "\"file\":\"%s\",\"delimiter\":\"%s\"}",
            oi.dir, oi.object, esc(fs[0].value), esc_delim(fs[1].value));
        int act = tui_preview_json("bulk-update-delimited — query JSON", req);
        if (act != 1) continue;
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) {
            tui_alert("error", "bulk-update-delimited failed"); continue;
        }
        show_response("bulk-update result", resp);
        free(resp);
    }
}

static void bulk_delete_criteria(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;

    /* Sticky matching-criteria + CAS-guard criteria across re-runs. */
    CritRow crit_rows[MAX_CRIT_ROWS];
    int crit_n = 0;
    CritRow if_rows[MAX_CRIT_ROWS];
    int if_n = 0;

    static const char *const yn[] = { "yes", "no", NULL };
    static const char *const ny[] = { "no", "yes", NULL };
    FormField extra_fs[3] = {0};
    extra_fs[0].label = "limit (0 = all)"; extra_fs[0].kind = FF_NUMBER;
    snprintf(extra_fs[0].value, sizeof(extra_fs[0].value), "0");
    extra_fs[1].label = "dry_run";          extra_fs[1].kind = FF_CHOICE;
    extra_fs[1].choices = yn;
    snprintf(extra_fs[1].value, sizeof(extra_fs[1].value), "yes");
    extra_fs[2].label = "with `if` CAS guard?"; extra_fs[2].kind = FF_CHOICE;
    extra_fs[2].choices = ny;
    snprintf(extra_fs[2].value, sizeof(extra_fs[2].value), "no");

    for (;;) {
        char *crit = NULL;
        if (tui_criteria_builder(&oi, crit_rows, &crit_n, &crit) != 0) return;

        for (;;) {
            if (tui_form("bulk-delete — limit / dry_run / CAS guard",
                         extra_fs, 3) != 0) {
                free(crit); break;
            }
            int dry = strcmp(extra_fs[1].value, "yes") == 0;
            int limv = atoi(extra_fs[0].value);

            char *if_json = NULL;
            if (strcmp(extra_fs[2].value, "yes") == 0) {
                if (tui_criteria_builder(&oi, if_rows, &if_n, &if_json) != 0)
                    continue;
            }

            if (!dry && !tui_confirm("dry_run=no — really delete matching records?")) {
                free(if_json); continue;
            }

            int has_if = (if_json && if_n > 0);

            size_t req_cap = strlen(crit) + 2048 + (has_if ? strlen(if_json) : 0);
            char *req = malloc(req_cap);
            if (!req) { tui_alert("error", "out of memory"); free(if_json); continue; }
            if (has_if) {
                snprintf(req, req_cap,
                    "{\"mode\":\"bulk-delete\",\"dir\":\"%s\",\"object\":\"%s\","
                    "\"criteria\":%s,\"if\":%s,\"limit\":%d,\"dry_run\":%s}",
                    oi.dir, oi.object, crit, if_json,
                    limv, dry ? "true" : "false");
            } else {
                snprintf(req, req_cap,
                    "{\"mode\":\"bulk-delete\",\"dir\":\"%s\",\"object\":\"%s\","
                    "\"criteria\":%s,\"limit\":%d,\"dry_run\":%s}",
                    oi.dir, oi.object, crit, limv, dry ? "true" : "false");
            }
            free(if_json);

            int act = tui_preview_json("bulk-delete — query JSON", req);
            if (act != 1) { free(req); continue; }
            char *resp = NULL; size_t rlen = 0;
            int rc = cli_query(c, req, &resp, &rlen);
            free(req);
            if (rc != 0 || !resp) {
                tui_alert("error", "bulk-delete failed");
                free(resp); continue;
            }
            show_response("bulk-delete result", resp);
            free(resp);
        }
    }
}

static void menu_bulk(void) {
    CliConn *c = get_conn();
    if (!c) return;
    int sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "bulk-insert (JSON file)",     "import a JSON array of {id, data} entries" },
            { "bulk-insert (CSV file)",      "import a delimited file with header row" },
            { "bulk-update (criteria)",      "change fields on every record matching" },
            { "bulk-update (JSON file)",     "JSON per-key partial update (only fields in `data` overwrite)" },
            { "bulk-update (CSV file)",      "CSV per-key overrides (key + new field values)" },
            { "bulk-delete (criteria)",      "delete every matching record (dry_run by default)" },
        };
        int choice = tui_menu_at("Bulk", items, 6, &sel);
        if (choice < 0) return;
        switch (choice) {
            case 0: bulk_insert_json(c);     break;
            case 1: bulk_insert_csv(c);      break;
            case 2: bulk_update_criteria(c); break;
            case 3: bulk_update_json(c);     break;
            case 4: bulk_update_csv(c);      break;
            case 5: bulk_delete_criteria(c); break;
        }
    }
}

/* ---- Tenants menu ---- add/remove tenant directories. */

static void tenants_list(CliConn *c) {
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, "{\"mode\":\"db-dirs\"}", &resp, &rlen) != 0) {
        tui_alert("error", "db-dirs failed"); return;
    }
    tui_show_text("tenants", resp);
    free(resp);
}

static void tenants_add(CliConn *c) {
    FormField fs[1] = {0};
    fs[0].label = "tenant name"; fs[0].kind = FF_TEXT;
    if (tui_form("add-dir (no /, \\, .., control chars; max 64 bytes)", fs, 1) != 0) return;
    if (!fs[0].value[0]) { tui_alert("add-dir", "name required"); return; }
    char req[8192];
    REQ_PRINTF(req, "{\"mode\":\"add-dir\",\"dir\":\"%s\"}", esc(fs[0].value));
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "add-dir failed");
    else { show_response("add-dir", resp); free(resp); }
}

static void tenants_remove(CliConn *c) {
    char *dir = pick_tenant(c);
    if (!dir) return;

    /* Default: empty-check enforced. Offer a "force" choice. */
    static const char *const force_choices[] = { "no (refuse if non-empty)", "yes (force)", NULL };
    FormField fs[1] = {0};
    fs[0].label = "force"; fs[0].kind = FF_CHOICE; fs[0].choices = force_choices;
    snprintf(fs[0].value, sizeof(fs[0].value), "no (refuse if non-empty)");
    if (tui_form("remove-dir options", fs, 1) != 0) { free(dir); return; }
    int force = (fs[0].value[0] == 'y');

    char prompt[128];
    snprintf(prompt, sizeof(prompt), "remove tenant '%s'?%s",
             dir, force ? " (force, even if non-empty)" : "");
    if (!tui_confirm(prompt)) { free(dir); return; }

    char req[8192];
    if (force) REQ_PRINTF(req,
        "{\"mode\":\"remove-dir\",\"dir\":\"%s\",\"check_empty\":\"false\"}", dir);
    else       REQ_PRINTF(req,
        "{\"mode\":\"remove-dir\",\"dir\":\"%s\"}", dir);
    free(dir);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "remove-dir failed");
    else { show_response("remove-dir", resp); free(resp); }
}

static void menu_tenants(void) {
    CliConn *c = get_conn();
    if (!c) return;
    int sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "list",       "show all tenant directories" },
            { "add-dir",    "register a new tenant (creates the on-disk dir too)" },
            { "remove-dir", "remove a tenant from dirs.conf (data preserved on disk)" },
        };
        int choice = tui_menu_at("Tenants", items, 3, &sel);
        if (choice < 0) return;
        switch (choice) {
            case 0: tenants_list(c);   break;
            case 1: tenants_add(c);    break;
            case 2: tenants_remove(c); break;
        }
    }
}

/* ---- Files menu ---- put/get shell out to ./shard-db (file I/O + base64
   already there); delete-file is a plain JSON request via cli_query. */

static void files_put(CliConn *c) {
    (void)c;
    if (!local_only("put-file")) return;
    ObjectInfo oi;
    if (pick_object(get_conn(), &oi) != 0) return;
    FormField fs[1] = {0};
    fs[0].label = "local file path"; fs[0].kind = FF_TEXT;
    for (;;) {
        if (tui_form("put-file ← local path", fs, 1) != 0) return;
        if (!fs[0].value[0]) { tui_alert("put-file", "path required"); continue; }
        char *argv[] = { "./shard-db", "put-file", oi.dir, oi.object, fs[0].value, NULL };
        char *out = run_capture_argv(argv);
        tui_alert("put-file", out ? out : "(no output)");
        free(out);
    }
}

static void files_get(CliConn *c) {
    (void)c;
    if (!local_only("get-file")) return;
    ObjectInfo oi;
    if (pick_object(get_conn(), &oi) != 0) return;
    FormField fs[2] = {0};
    fs[0].label = "filename";    fs[0].kind = FF_TEXT;
    fs[1].label = "save-as path"; fs[1].kind = FF_TEXT;  /* blank = stdout */
    for (;;) {
        if (tui_form("get-file → local path", fs, 2) != 0) return;
        if (!fs[0].value[0]) { tui_alert("get-file", "filename required"); continue; }
        char *argv[7] = { "./shard-db", "get-file", oi.dir, oi.object, fs[0].value, NULL, NULL };
        if (fs[1].value[0]) {
            argv[5] = fs[1].value;
        }
        char *out = run_capture_argv(argv);
        if (!fs[1].value[0] && out && strlen(out) > 4096) out[4096] = '\0';  /* preview cap */
        tui_alert("get-file", out ? out : "(no output)");
        free(out);
    }
}

static void files_delete(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    FormField fs[1] = {0};
    fs[0].label = "filename"; fs[0].kind = FF_TEXT;
    for (;;) {
        if (tui_form("delete-file", fs, 1) != 0) return;
        if (!fs[0].value[0]) { tui_alert("delete-file", "filename required"); continue; }
        char prompt[256];
        snprintf(prompt, sizeof(prompt), "delete '%s' from %s/%s?",
                 fs[0].value, oi.dir, oi.object);
        if (!tui_confirm(prompt)) continue;
        char *edir = cli_json_escape_alloc(oi.dir);
        char *eobj = cli_json_escape_alloc(oi.object);
        char *efn  = cli_json_escape_alloc(fs[0].value);
        char req[8192];
        int rn = -1;
        if (edir && eobj && efn) {
            rn = snprintf(req, sizeof(req),
                "{\"mode\":\"delete-file\",\"dir\":\"%s\",\"object\":\"%s\",\"filename\":\"%s\"}",
                edir, eobj, efn);
        }
        free(edir); free(eobj); free(efn);
        if (rn < 0 || (size_t)rn >= sizeof(req)) { tui_alert("error", rn < 0 ? "out of memory" : "name too long"); continue; }
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) tui_alert("error", "delete-file failed");
        else { show_response("delete-file", resp); free(resp); }
    }
}

static void files_list(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    FormField fs[3] = {0};
    fs[0].label = "prefix (optional)"; fs[0].kind = FF_TEXT;
    fs[1].label = "offset"; fs[1].kind = FF_NUMBER;
    snprintf(fs[1].value, sizeof(fs[1].value), "0");
    fs[2].label = "limit (0 = GLOBAL_LIMIT)"; fs[2].kind = FF_NUMBER;
    snprintf(fs[2].value, sizeof(fs[2].value), "0");
    for (;;) {
        if (tui_form("list-files", fs, 3) != 0) return;
        long offl = strtol(fs[1].value, NULL, 10);
        long liml = strtol(fs[2].value, NULL, 10);
        int off = offl < 0 ? 0 : offl > INT_MAX ? INT_MAX : (int)offl;
        int lim = liml < 0 ? 0 : liml > INT_MAX ? INT_MAX : (int)liml;
        char *edir = cli_json_escape_alloc(oi.dir);
        char *eobj = cli_json_escape_alloc(oi.object);
        char *epat = cli_json_escape_alloc(fs[0].value);
        char req[8192];
        int rn = -1;
        if (edir && eobj && epat) {
            if (fs[0].value[0]) {
                rn = snprintf(req, sizeof(req),
                    "{\"mode\":\"list-files\",\"dir\":\"%s\",\"object\":\"%s\","
                    "\"prefix\":\"%s\",\"offset\":%d,\"limit\":%d}",
                    edir, eobj, epat, off, lim);
            } else {
                rn = snprintf(req, sizeof(req),
                    "{\"mode\":\"list-files\",\"dir\":\"%s\",\"object\":\"%s\","
                    "\"offset\":%d,\"limit\":%d}",
                    edir, eobj, off, lim);
            }
        }
        free(edir); free(eobj); free(epat);
        if (rn < 0 || (size_t)rn >= sizeof(req)) { tui_alert("error", rn < 0 ? "out of memory" : "pattern too long"); continue; }
        char *resp = NULL; size_t rlen = 0;
        if (cli_query(c, req, &resp, &rlen) != 0) {
            tui_alert("error", "list-files failed"); continue;
        }
        show_response("list-files", resp);
        free(resp);
    }
}

static void menu_files(void) {
    CliConn *c = get_conn();
    if (!c) return;
    int sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "list-files",  "browse stored files (prefix filter + pagination)" },
            { "put-file",    "upload a local file to <dir>/<obj>/files/" },
            { "get-file",    "download a stored file to a local path" },
            { "delete-file", "remove a stored file by name (confirms)" },
        };
        int choice = tui_menu_at("Files", items, 4, &sel);
        if (choice < 0) return;
        switch (choice) {
            case 0: files_list(c);   break;
            case 1: files_put(c);    break;
            case 2: files_get(c);    break;
            case 3: files_delete(c); break;
        }
    }
}

/* ---- Diagnostics menu ---- per-shard, vacuum advisory, quick size. */

static void diag_shard_stats(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"shard-stats\",\"dir\":\"%s\",\"object\":\"%s\"}",
        oi.dir, oi.object);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) {
        tui_alert("error", "shard-stats failed"); return;
    }
    char title[128];
    snprintf(title, sizeof(title), "shard-stats %s/%s", oi.dir, oi.object);
    /* Response is a JSON array of {shard, slots, used, ...} per shard. */
    if (resp[0] == '[') tui_show_table(title, resp);
    else                show_response(title, resp);
    free(resp);
}

static void diag_vacuum_check(CliConn *c) {
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, "{\"mode\":\"vacuum-check\"}", &resp, &rlen) != 0) {
        tui_alert("error", "vacuum-check failed"); return;
    }
    if (resp[0] == '[') {
        /* Empty array → "no objects need vacuum". */
        if (strncmp(resp, "[]", 2) == 0)
            tui_alert("vacuum-check", "no objects currently need vacuum");
        else
            tui_show_table("vacuum-check", resp);
    } else {
        show_response("vacuum-check", resp);
    }
    free(resp);
}

static void diag_size(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"size\",\"dir\":\"%s\",\"object\":\"%s\"}",
        oi.dir, oi.object);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) {
        tui_alert("error", "size failed"); return;
    }
    char title[128];
    snprintf(title, sizeof(title), "size %s/%s (live)", oi.dir, oi.object);
    show_response(title, resp);
    free(resp);
}

static void diag_orphaned(CliConn *c) {
    ObjectInfo oi;
    if (pick_object(c, &oi) != 0) return;
    char req[8192];
    REQ_PRINTF(req,
        "{\"mode\":\"orphaned\",\"dir\":\"%s\",\"object\":\"%s\"}",
        oi.dir, oi.object);
    char *resp = NULL; size_t rlen = 0;
    if (cli_query(c, req, &resp, &rlen) != 0) {
        tui_alert("error", "orphaned failed"); return;
    }
    char title[128];
    snprintf(title, sizeof(title), "orphaned %s/%s (tombstoned slots)", oi.dir, oi.object);
    show_response(title, resp);
    free(resp);
}

static void menu_diagnostics(void) {
    CliConn *c = get_conn();
    if (!c) return;
    int sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "shard-stats",  "per-shard load table for one object (find hot shards)" },
            { "vacuum-check", "objects with high tombstone ratios" },
            { "size",         "live record count for one object (O(1) metadata read)" },
            { "orphaned",     "tombstoned slot count for one object (vacuum reclaims these)" },
        };
        int choice = tui_menu_at("Diagnostics", items, 4, &sel);
        if (choice < 0) return;
        switch (choice) {
            case 0: diag_shard_stats(c);  break;
            case 1: diag_vacuum_check(c); break;
            case 2: diag_size(c);         break;
            case 3: diag_orphaned(c);     break;
        }
    }
}

/* ---- Stats menu ---- */

static void menu_stats(void) {
    CliConn *c = get_conn();
    if (!c) return;
    tui_stats_live(c, 5);
}

/* ---- Top-level ---- */

int main(int argc, char **argv) {
    g_argv0 = argc > 0 ? argv[0] : NULL;
    int cli_token_set = 0, cli_host_set = 0, cli_port_set = 0;
    char cli_token_arg[sizeof(g_cli_token)] = "", cli_host_arg[sizeof(g_cli_host)] = "";
    int cli_port_arg = 0;

    /* --token/--host/--port override the environment (applied after cli_load_env,
       which would otherwise overwrite them). A token on the command line is blanked
       in argv once copied so it does not stay visible in `ps`; prefer TOKEN in the
       environment or db.env. */
    for (int i = 1; i < argc; i++) {
        if ((strcmp(argv[i], "--token") == 0 || strcmp(argv[i], "-t") == 0) && i + 1 < argc) {
            snprintf(cli_token_arg, sizeof(cli_token_arg), "%s", argv[i + 1]);
            memset(argv[i + 1], 0, strlen(argv[i + 1]));
            cli_token_set = 1;
            i++;
        } else if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) {
            snprintf(cli_host_arg, sizeof(cli_host_arg), "%s", argv[++i]);
            cli_host_set = 1;
        } else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
            char *end = NULL;
            long pn = strtol(argv[++i], &end, 10);
            if (end == argv[i] || *end || pn < 1 || pn > 65535) {
                fprintf(stderr, "shard-cli: invalid --port '%s'\n", argv[i]);
                return 2;
            }
            cli_port_arg = (int)pn;
            cli_port_set = 1;
        } else if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            fprintf(stderr,
                    "shard-cli — ncurses TUI for shard-db\n"
                    "Reads HOST/PORT/TLS_ENABLE/TLS_CA/TOKEN from env (source db.env).\n"
                    "Usage: shard-cli [--host H] [--port P] [--token T]\n"
                    "(prefer TOKEN in the environment or db.env over --token)\n");
            return 0;
        }
    }
    cli_load_env();
    if (cli_token_set) snprintf(g_cli_token, sizeof(g_cli_token), "%s", cli_token_arg);
    if (cli_host_set)  snprintf(g_cli_host, sizeof(g_cli_host), "%s", cli_host_arg);
    if (cli_port_set)  g_cli_port = cli_port_arg;
    memset(cli_token_arg, 0, sizeof(cli_token_arg));

    tui_init();
    atexit(tui_shutdown);
    tui_status("connected to %s:%d  tls=%s",
               g_cli_host, g_cli_port, g_cli_tls_enable ? "on" : "off");

    int top_sel = 0;
    for (;;) {
        MenuItem items[] = {
            { "Server",      "start / stop / status" },
            { "Browse",      "tenants → objects → describe" },
            { "Query",       "insert / get / update / delete / find / count / aggregate / keys / fetch / exists" },
            { "Bulk",        "bulk-insert / bulk-update / bulk-delete (file or criteria)" },
            { "Schema",      "create/drop object, fields, indexes, reindex" },
            { "Maintenance", "vacuum / truncate / backup" },
            { "Tenants",     "list / add / remove tenant directories" },
            { "Auth",        "tokens and trusted-IP allowlist" },
            { "Files",       "put-file / get-file / delete-file (per object)" },
            { "Schema Transfer", "export/import schema to bootstrap another DB (no data)" },
            { "Diagnostics", "shard-stats / vacuum-check / size" },
            { "Stats",       "live counters, refreshes every 5s" },
            { "Quit",        "exit shard-cli" },
        };
        int choice = tui_menu_at("main menu", items, 13, &top_sel);
        if (choice < 0 || choice == 12) break;
        switch (choice) {
            case 0:  menu_server();      break;
            case 1:  menu_browse();      break;
            case 2:  menu_query();       break;
            case 3:  menu_bulk();        break;
            case 4:  menu_schema();      break;
            case 5:  menu_maintenance(); break;
            case 6:  menu_tenants();     break;
            case 7:  menu_auth();        break;
            case 8:  menu_files();       break;
            case 9:  menu_schema_transfer(); break;
            case 10: menu_diagnostics(); break;
            case 11: menu_stats();       break;
        }
    }

    if (g_conn) cli_close(g_conn);
    return 0;
}
