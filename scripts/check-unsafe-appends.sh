#!/bin/sh
# Fail on the accumulating-snprintf idiom `off += snprintf(buf + off, ...)`:
# snprintf returns the would-be length, so `off` can pass the buffer and
# `cap - off` underflow (CodeQL "potentially overflowing snprintf").
# Use SB_APPEND (src/db, src/cli), BENCH_SB_APPEND (src/bench) or
# tappendf (src/test/bappend.h). Lines that are comments (leading * or //,
# or quoting the idiom in backticks) are ignored.
cd "$(dirname "$0")/.." || exit 2
find src -name '*.[ch]' -exec awk '
    FNR == 1 { hold = "" }
    { l = $0 }
    hold != "" { l = hold " " l; hold = "" }
    l ~ /^[ \t]*(\*|\/\*|\/\/)/ || index(l, "`") { next }
    l ~ /\+=[ \t]*(\([a-z_ ]+\))?[ \t]*$/ { hold = l; next }
    l ~ /\+=[ \t]*(\([a-z_ ]+\)[ \t]*)?snprintf[ \t]*\(/ {
        printf "%s:%d: unsafe append: %s\n", FILENAME, FNR, l; bad = 1
    }
    END { exit bad }
' {} +
