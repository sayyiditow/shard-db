/* Primitive ncurses widgets — menu, pick, alert, confirm, form, status bar.
   Stays generic; views.c composes these for shard-db-specific output. */

#define _GNU_SOURCE
#include "cli.h"

#include <stdarg.h>
#include <locale.h>
#include <signal.h>
#include <termios.h>
#include <unistd.h>
#include <wchar.h>

static char g_status_buf[256] = "ready";

/* ---- UTF-8 helpers ---- */

size_t cli_utf8_trim(const char *s, size_t len) {
    size_t n = len;
    /* If the cut would land inside a sequence (s[len] is a continuation byte),
       back up to that sequence's lead byte. */
    while (n > 0 && ((unsigned char)s[n] & 0xC0) == 0x80) n--;
    return n;
}

/* Remove the last UTF-8 character of s. */
static void utf8_pop(char *s) {
    size_t L = strlen(s);
    if (L == 0) return;
    do { L--; } while (L > 0 && ((unsigned char)s[L] & 0xC0) == 0x80);
    s[L] = '\0';
}

/* Printable ASCII, or a byte of a multi-byte character (getch returns the bytes
   of a UTF-8 sequence one by one; key codes are all above 255). */
static int text_key_ok(int ch) {
    return (ch >= 32 && ch < 127) || (ch >= 128 && ch <= 255);
}

/* Keep the selected row of an n-row list visible in a window of `view` rows:
   returns the new first visible index. */
static int scroll_to(int sel, int top, int view, int n) {
    if (view < 1) view = 1;
    if (sel < top) top = sel;
    if (sel >= top + view) top = sel - view + 1;
    if (top > n - view) top = n - view;
    if (top < 0) top = 0;
    return top;
}

/* ---- Terminal restore on fatal signals ----
   atexit(tui_shutdown) does not run when a signal ends the process, which left
   the terminal in raw/no-echo mode on Ctrl-C. The handler uses only
   async-signal-safe calls: restore the saved termios, leave the alternate
   screen, show the cursor. */
static struct termios g_saved_tio;
static int g_have_tio = 0;

static void fatal_signal(int sig) {
    static const char reset[] = "\033[?1l\033>\033[?1049l\033[?25h\033[0m";
    if (g_have_tio) (void)tcsetattr(STDIN_FILENO, TCSANOW, &g_saved_tio);
    ssize_t w = write(STDOUT_FILENO, reset, sizeof(reset) - 1);
    (void)w;
    /* Die of the signal itself so a calling shell loop sees Ctrl-C. */
    signal(sig, SIG_DFL);
    sigset_t unblock;                 /* the signal is blocked while its handler runs */
    sigemptyset(&unblock);
    sigaddset(&unblock, sig);
    sigprocmask(SIG_UNBLOCK, &unblock, NULL);
    raise(sig);
    _exit(128 + sig);
}

void tui_init(void) {
    /* Inherit the user's locale so ncurses renders UTF-8 correctly.
       Without this, multi-byte characters (e.g. `→`, `↑`, `↓`) come
       through as `~X~Y~Z` — ncurses's caret-style fallback for
       high-bit bytes, which surfaced as the "[N items, ~F~R drill]"
       garbage in describe-object views. */
    setlocale(LC_ALL, "");
    if (tcgetattr(STDIN_FILENO, &g_saved_tio) == 0) g_have_tio = 1;
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = fatal_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGHUP, &sa, NULL);
    sigaction(SIGQUIT, &sa, NULL);
    initscr();
    cbreak();
    noecho();
    keypad(stdscr, TRUE);
    curs_set(0);
    /* ncurses default ESCDELAY is 1000ms — way too slow for "ESC = back".
       25ms is the standard recommendation; fast enough that single ESC
       feels instant, slow enough that real escape sequences (arrow keys
       etc) still arrive together. */
    set_escdelay(25);
    if (has_colors()) {
        start_color();
        use_default_colors();
        init_pair(1, COLOR_CYAN,   -1);   /* titles */
        init_pair(2, COLOR_GREEN,  -1);   /* selected row */
        init_pair(3, COLOR_YELLOW, -1);   /* hints / status */
        init_pair(4, COLOR_RED,    -1);   /* errors */
    }
}

void tui_shutdown(void) {
    endwin();
}

void tui_status(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(g_status_buf, sizeof(g_status_buf), fmt, ap);
    va_end(ap);
}

static void draw_status_bar(void) {
    int rows, cols;
    getmaxyx(stdscr, rows, cols);
    move(rows - 1, 0);
    clrtoeol();
    attron(COLOR_PAIR(3));
    mvprintw(rows - 1, 0, " %.*s", cols - 1, g_status_buf);
    attroff(COLOR_PAIR(3));
}

static void draw_title(const char *title) {
    int cols;
    cols = getmaxx(stdscr);
    attron(COLOR_PAIR(1) | A_BOLD);
    mvprintw(0, 0, "  shard-cli  ");
    attroff(A_BOLD);
    mvprintw(0, 14, "| %.*s", cols - 16, title);
    attroff(COLOR_PAIR(1));
    mvhline(1, 0, ACS_HLINE, cols);
}

/* Number of bytes of the UTF-8 character at p (1 for invalid bytes). */
static int utf8_len_at(const char *p) {
    mbstate_t st;
    memset(&st, 0, sizeof(st));
    size_t n = mbrlen(p, 4, &st);
    return (n == (size_t)-1 || n == (size_t)-2 || n == 0) ? 1 : (int)n;
}

void tui_alert(const char *title, const char *body) {
    int rows, cols;
    getmaxyx(stdscr, rows, cols);
    int w = cols * 3 / 4;
    if (w < 40) w = (cols < 40 ? cols - 4 : 40);
    if (w < 12) w = cols < 12 ? cols : 12;
    if (w > cols) w = cols;
    int inner = w - 4;                              /* text columns per line */
    if (inner < 1) inner = 1;

    /* Count wrapped lines (one cell per UTF-8 character). */
    int lc = 1, ll = 0;
    for (const char *p = body; *p; ) {
        if (*p == '\n') { lc++; ll = 0; p++; continue; }
        if (ll >= inner) { lc++; ll = 0; }
        ll++;
        p += utf8_len_at(p);
    }
    int h = lc + 4;
    if (h > rows - 2) h = rows - 2;
    if (h < 5) h = rows < 5 ? rows : 5;
    int y = (rows - h) / 2;
    int x = (cols - w) / 2;
    if (y < 0) y = 0;
    if (x < 0) x = 0;

    WINDOW *win = newwin(h, w, y, x);
    if (!win) return;
    box(win, 0, 0);
    wattron(win, COLOR_PAIR(1) | A_BOLD);
    mvwprintw(win, 0, 2, " %.*s ", w > 6 ? w - 6 : 0, title ? title : "");
    wattroff(win, COLOR_PAIR(1) | A_BOLD);

    /* Render the body with simple wrap, whole characters at a time. */
    int row = 1, col = 2;
    for (const char *p = body; *p && row < h - 2; ) {
        if (*p == '\n') { row++; col = 2; p++; continue; }
        if (col >= w - 2) { row++; col = 2; }
        int n = utf8_len_at(p);
        if (row < h - 2 && (unsigned char)*p >= 32) mvwaddnstr(win, row, col, p, n);
        col++;
        p += n;
    }
    mvwprintw(win, h - 2, 2, "[press any key]");
    wrefresh(win);
    wgetch(win);
    delwin(win);
    touchwin(stdscr);
    refresh();
}

int tui_confirm(const char *prompt) {
    int rows, cols;
    getmaxyx(stdscr, rows, cols);
    int w = (int)strlen(prompt) + 16;
    if (w > cols - 4) w = cols - 4;
    if (w < 14) w = cols < 14 ? cols : 14;
    int h = 5;
    int y = (rows - h) / 2;
    int x = (cols - w) / 2;
    if (y < 0) y = 0;
    if (x < 0) x = 0;
    WINDOW *win = newwin(h, w, y, x);
    if (!win) return 0;
    box(win, 0, 0);
    wattron(win, COLOR_PAIR(3) | A_BOLD);
    mvwprintw(win, 0, 2, " confirm ");
    wattroff(win, COLOR_PAIR(3) | A_BOLD);
    mvwprintw(win, 1, 2, "%.*s", w - 4, prompt);
    mvwprintw(win, 3, 2, "[y]es / [n]o");
    wrefresh(win);
    int rc = 0;
    for (;;) {
        int ch = wgetch(win);
        if (ch == 'y' || ch == 'Y') { rc = 1; break; }
        if (ch == 'n' || ch == 'N' || ch == 27 /* ESC */ || ch == 'q') { rc = 0; break; }
    }
    delwin(win);
    touchwin(stdscr);
    refresh();
    return rc;
}

int tui_menu_at(const char *title, const MenuItem *items, int nitems, int *sel_io) {
    if (nitems == 0) return -1;
    int sel = (sel_io && *sel_io >= 0 && *sel_io < nitems) ? *sel_io : 0;
    int off = 0;
    for (;;) {
        int rows, cols;
        getmaxyx(stdscr, rows, cols);
        erase();
        draw_title(title);

        int top = 3;
        int view = rows - 6;                       /* rows top .. rows-4 */
        off = scroll_to(sel, off, view, nitems);
        for (int i = off; i < nitems && i < off + view; i++) {
            int row = top + (i - off);
            if (i == sel) attron(COLOR_PAIR(2) | A_REVERSE);
            mvprintw(row, 4, " %2d. %-30s ", i + 1, items[i].label);
            if (i == sel) attroff(COLOR_PAIR(2) | A_REVERSE);
        }
        if (off > 0) mvprintw(top - 1, cols > 8 ? cols - 8 : 0, " ▲ more");
        if (off + view < nitems) mvprintw(rows - 4, cols > 8 ? cols - 8 : 0, " ▼ more");

        if (items[sel].hint) {
            attron(COLOR_PAIR(3));
            mvprintw(rows - 3, 4, "%.*s", cols - 8, items[sel].hint);
            attroff(COLOR_PAIR(3));
        }
        mvprintw(rows - 2, 4, "↑↓/jk select   →/⏎ open   ←/q/ESC back");
        draw_status_bar();
        refresh();

        int ch = getch();
        switch (ch) {
            case KEY_UP:    case 'k': if (sel > 0) sel--; break;
            case KEY_DOWN:  case 'j': if (sel < nitems - 1) sel++; break;
            case KEY_PPAGE: sel -= view > 1 ? view - 1 : 1; if (sel < 0) sel = 0; break;
            case KEY_NPAGE: sel += view > 1 ? view - 1 : 1; if (sel > nitems - 1) sel = nitems - 1; break;
            case KEY_HOME:  case 'g': sel = 0; break;
            case KEY_END:   case 'G': sel = nitems - 1; break;
            case '\n': case '\r': case KEY_ENTER:
            case KEY_RIGHT: case 'l':
                if (sel_io) *sel_io = sel;
                return sel;
            case 'q': case 27: case KEY_LEFT: case 'h':
                if (sel_io) *sel_io = sel;
                return -1;
            default:
                if (ch >= '1' && ch <= '9') {
                    int n = ch - '1';
                    if (n < nitems) {
                        sel = n;
                        if (sel_io) *sel_io = sel;
                        return n;
                    }
                }
                break;
        }
    }
}

int tui_menu(const char *title, const MenuItem *items, int nitems) {
    int local = 0;
    return tui_menu_at(title, items, nitems, &local);
}

int tui_multi_pick(const char *title, const char *const *values, int nvalues,
                   int *selected) {
    if (nvalues <= 0) {
        tui_alert(title, "(no items)");
        return -1;
    }
    int sel = 0, off = 0;
    for (;;) {
        int rows, cols;
        getmaxyx(stdscr, rows, cols);
        erase();
        attron(COLOR_PAIR(1) | A_BOLD);
        mvprintw(0, 0, " %s ", title ? title : "");
        attroff(COLOR_PAIR(1) | A_BOLD);
        mvhline(1, 0, ACS_HLINE, cols);

        int top = 3;
        int view = rows - 6;
        off = scroll_to(sel, off, view, nvalues);
        for (int i = off; i < nvalues && i < off + view; i++) {
            int row = top + (i - off);
            const char *check = selected[i] ? "[x]" : "[ ]";
            if (i == sel) attron(COLOR_PAIR(2) | A_REVERSE);
            mvprintw(row, 4, " %s  %-30s ", check, values[i]);
            if (i == sel) attroff(COLOR_PAIR(2) | A_REVERSE);
        }
        if (off > 0) mvprintw(top - 1, cols > 8 ? cols - 8 : 0, " ▲ more");
        if (off + view < nvalues) mvprintw(rows - 4, cols > 8 ? cols - 8 : 0, " ▼ more");

        attron(COLOR_PAIR(3));
        mvprintw(rows - 2, 4, "↑↓/jk move   space toggle   ⏎ confirm   ←/q/ESC cancel");
        attroff(COLOR_PAIR(3));
        refresh();

        int ch = getch();
        switch (ch) {
            case KEY_UP: case 'k':   if (sel > 0) sel--; break;
            case KEY_DOWN: case 'j': if (sel < nvalues - 1) sel++; break;
            case KEY_PPAGE: sel -= view > 1 ? view - 1 : 1; if (sel < 0) sel = 0; break;
            case KEY_NPAGE: sel += view > 1 ? view - 1 : 1; if (sel > nvalues - 1) sel = nvalues - 1; break;
            case KEY_HOME: case 'g': sel = 0; break;
            case KEY_END:  case 'G': sel = nvalues - 1; break;
            case ' ':                selected[sel] = !selected[sel]; break;
            case '\n': case '\r': case KEY_ENTER:
                return 0;
            case 'q': case 27: case KEY_LEFT: case 'h':
                return -1;
        }
    }
}

const char *tui_pick(const char *title, const char *const *values, int nvalues) {
    if (nvalues <= 0) {
        tui_alert(title, "(no items)");
        return NULL;
    }
    /* Reuse menu by adapting the MenuItem array. */
    MenuItem *items = calloc((size_t)nvalues, sizeof(MenuItem));
    if (!items) { tui_alert(title, "out of memory"); return NULL; }
    for (int i = 0; i < nvalues; i++) items[i].label = values[i];
    int idx = tui_menu(title, items, nvalues);
    free(items);
    return idx >= 0 ? values[idx] : NULL;
}

int tui_list_input(const char *title, const char *item_label,
                   char items[][LIST_ITEM_MAX], int max, int *n_io) {
    char input[LIST_ITEM_MAX] = "";
    int sel = -1;  /* -1 = focus on input; 0..n-1 = focus on a row */
    int off = 0;

    for (;;) {
        int rows, cols;
        getmaxyx(stdscr, rows, cols);
        erase();
        attron(COLOR_PAIR(1) | A_BOLD);
        mvprintw(0, 0, "  shard-cli  ");
        attroff(A_BOLD);
        mvprintw(0, 14, "| %.*s", cols - 16, title ? title : "");
        attroff(COLOR_PAIR(1));
        mvhline(1, 0, ACS_HLINE, cols);

        int top = 3;
        int n = *n_io;
        int view = rows - 9;                        /* rows top .. rows-7 */
        off = scroll_to(sel < 0 ? n - 1 : sel, off, view, n);
        for (int i = off; i < n && i < off + view; i++) {
            int row = top + (i - off);
            if (i == sel) attron(COLOR_PAIR(2) | A_REVERSE);
            mvprintw(row, 4, " %2d. %-*.*s ",
                     i + 1, cols - 12 > 0 ? cols - 12 : 0, cols - 12 > 0 ? cols - 12 : 0, items[i]);
            if (i == sel) attroff(COLOR_PAIR(2) | A_REVERSE);
        }
        if (n == 0) {
            attron(COLOR_PAIR(3));
            mvprintw(top, 4, "(empty — type a %s and press TAB to add)",
                     item_label ? item_label : "value");
            attroff(COLOR_PAIR(3));
        }

        int input_row = rows - 5;
        attron(sel < 0 ? (COLOR_PAIR(2) | A_REVERSE) : A_UNDERLINE);
        int lw = cols - 12 - (int)strlen(item_label ? item_label : "value");
        if (lw < 1) lw = 1;
        size_t IL = strlen(input);
        size_t keep = IL > (size_t)lw ? IL - (size_t)lw : 0;       /* show the tail */
        while (keep < IL && ((unsigned char)input[keep] & 0xC0) == 0x80) keep++;
        mvprintw(input_row, 4, " %s: %-*s ",
                 item_label ? item_label : "value", lw, input + keep);
        attroff(sel < 0 ? (COLOR_PAIR(2) | A_REVERSE) : A_UNDERLINE);

        attron(COLOR_PAIR(3));
        if (sel < 0)
            mvprintw(rows - 3, 4,
                "type to enter   TAB add to list   ⏎ submit (%d item%s)   "
                "BACKSPACE pop last   ESC back",
                n, n == 1 ? "" : "s");
        else
            mvprintw(rows - 3, 4,
                "↑↓ navigate   d/DEL remove   ⏎ edit   TAB back to input   "
                "←/q/ESC cancel");
        attroff(COLOR_PAIR(3));
        refresh();

        int ch = getch();

        /* Item-row focus mode. */
        if (sel >= 0) {
            switch (ch) {
                case KEY_UP: case 'k':   if (sel > 0) sel--; break;
                case KEY_DOWN: case 'j': if (sel < n - 1) sel++; break;
                case '\t':                sel = -1; break;
                case 'd': case KEY_DC: case 127: case 8: case KEY_BACKSPACE:
                    /* Remove highlighted. */
                    for (int i = sel; i < n - 1; i++)
                        memcpy(items[i], items[i + 1], LIST_ITEM_MAX);
                    items[n - 1][0] = '\0';
                    n--;
                    *n_io = n;
                    if (sel >= n) sel = n - 1;
                    if (n == 0) sel = -1;
                    break;
                case '\n': case '\r': case KEY_ENTER:
                    /* Pull the row back into the input for editing. */
                    snprintf(input, sizeof(input), "%s", items[sel]);
                    for (int i = sel; i < n - 1; i++)
                        memcpy(items[i], items[i + 1], LIST_ITEM_MAX);
                    items[n - 1][0] = '\0';
                    n--;
                    *n_io = n;
                    sel = -1;
                    break;
                case 'q': case 27: case KEY_LEFT: case 'h':
                    return -1;
            }
            continue;
        }

        /* Input focus mode. */
        size_t L = strlen(input);
        switch (ch) {
            case '\t':
                if (L > 0) {
                    if (n >= max) { tui_alert(title, "list is full"); break; }
                    snprintf(items[n], LIST_ITEM_MAX, "%s", input);
                    *n_io = ++n;
                    input[0] = '\0';
                }
                break;
            case '\n': case '\r': case KEY_ENTER:
                if (L > 0) {
                    if (n >= max) { tui_alert(title, "list is full"); break; }
                    snprintf(items[n], LIST_ITEM_MAX, "%s", input);
                    *n_io = ++n;
                    input[0] = '\0';
                }
                if (*n_io == 0) {
                    tui_alert(title, "list is empty — type a value and TAB or ⏎ to add");
                    break;
                }
                return 0;
            case KEY_BACKSPACE: case 127: case 8:
                if (L > 0) {
                    utf8_pop(input);
                } else if (n > 0) {
                    /* Pop last item back into input for re-edit. */
                    snprintf(input, sizeof(input), "%s", items[n - 1]);
                    items[n - 1][0] = '\0';
                    *n_io = --n;
                }
                break;
            case KEY_UP:
                if (n > 0) sel = n - 1;
                break;
            case 27:
                /* Only ESC cancels in input mode — q is a valid key character
                   the user might type, and ←/h could be cursor navigation
                   (not supported yet, but reserved). To exit, press ↑ to
                   move focus to a list row and use q/←/ESC there. */
                return -1;
            default:
                if (text_key_ok(ch) && L < LIST_ITEM_MAX - 1) {
                    input[L] = (char)ch;
                    input[L + 1] = '\0';
                }
                break;
        }
    }
}

int tui_form(const char *title, FormField *fields, int nfields) {
    int sel = 0, off = 0;
    if (nfields <= 0) return -1;

    for (;;) {
        int rows, cols;
        getmaxyx(stdscr, rows, cols);
        erase();
        draw_title(title);

        int top = 3;
        int view = (rows - 8) / 2;                  /* two screen rows per field */
        if (view < 1) view = 1;
        off = scroll_to(sel, off, view, nfields);
        for (int i = off; i < nfields && i < off + view; i++) {
            int row = top + (i - off) * 2;
            if (i == sel) attron(A_BOLD);
            mvprintw(row, 4, "%-16.16s :", fields[i].label);
            if (i == sel) attroff(A_BOLD);

            /* Field value box: when the value is wider than the box, show its tail
               (where the cursor is) so typing stays visible. */
            int xv = 24;
            int wv = cols - xv - 4;
            if (wv < 1) wv = 1;
            const char *val = fields[i].value;
            size_t VL = strlen(val);
            size_t keep = VL > (size_t)wv ? VL - (size_t)wv : 0;
            while (keep < VL && ((unsigned char)val[keep] & 0xC0) == 0x80) keep++;
            if (i == sel) attron(COLOR_PAIR(2) | A_REVERSE);
            else          attron(A_UNDERLINE);
            mvprintw(row, xv, " %-*s ", wv, val + keep);
            if (i == sel) attroff(COLOR_PAIR(2) | A_REVERSE);
            else          attroff(A_UNDERLINE);

            if (fields[i].kind == FF_CHOICE && fields[i].choices) {
                /* Hint listing all choices */
                attron(COLOR_PAIR(3));
                int x = 4;
                int row2 = row + 1;
                for (int j = 0; fields[i].choices[j]; j++) {
                    int len = (int)strlen(fields[i].choices[j]) + 2;
                    if (x + len > cols - 4) break;
                    mvprintw(row2, x, " %s ", fields[i].choices[j]);
                    x += len + 1;
                }
                attroff(COLOR_PAIR(3));
            }
        }
        if (off > 0) mvprintw(top - 1, cols > 8 ? cols - 8 : 0, " ▲ more");
        if (off + view < nfields) mvprintw(rows - 5, cols > 8 ? cols - 8 : 0, " ▼ more");

        const char *help = sel < nfields && fields[sel].kind == FF_CHOICE
                       ? "↑↓ choose row  ←→ cycle choice  ⏎ submit  ESC cancel"
                       : "↑↓ choose row  type to edit  ⏎ submit  ESC cancel";
        mvprintw(rows - 2, 4, "%s", help);
        draw_status_bar();
        refresh();

        int ch = getch();
        if (ch == 27) return -1;
        if (ch == '\n' || ch == '\r' || ch == KEY_ENTER) return 0;
        if (ch == KEY_UP || ch == KEY_BTAB) {
            if (sel > 0) sel--;
            continue;
        }
        if (ch == KEY_DOWN || ch == '\t') {
            if (sel < nfields - 1) sel++;
            continue;
        }

        FormField *f = &fields[sel];

        /* Choice cycling. A choice field takes no typed text: its value is always
           one of the offered choices (or the preset it started with). */
        if (f->kind == FF_CHOICE && f->choices) {
            if (ch == KEY_LEFT || ch == KEY_RIGHT) {
                int cur = -1, ncho = 0;
                for (int j = 0; f->choices[j]; j++) {
                    if (strcmp(f->choices[j], f->value) == 0) cur = j;
                    ncho++;
                }
                if (ncho == 0) continue;
                if (cur < 0) cur = 0;
                if (ch == KEY_LEFT)  cur = (cur == 0 ? ncho - 1 : cur - 1);
                if (ch == KEY_RIGHT) cur = (cur + 1) % ncho;
                snprintf(f->value, sizeof(f->value), "%s", f->choices[cur]);
            }
            continue;
        }

        /* Text editing */
        if (ch == KEY_BACKSPACE || ch == 127 || ch == 8) {
            utf8_pop(f->value);
            continue;
        }
        if (text_key_ok(ch)) {
            if (f->kind == FF_NUMBER) {
                size_t NL = strlen(f->value);
                int digit = ch >= '0' && ch <= '9';
                int sign = ch == '-' && NL == 0;
                int dot = ch == '.' && strchr(f->value, '.') == NULL;
                if (!digit && !sign && !dot) continue;
            }
            size_t L = strlen(f->value);
            if (L < sizeof(f->value) - 1) {
                f->value[L]     = (char)ch;
                f->value[L + 1] = '\0';
            }
        }
    }
}
