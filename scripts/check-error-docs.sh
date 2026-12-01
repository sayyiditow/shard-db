#!/bin/sh
# Fails when an {"error":"..."} literal in src/db/*.c has no matching text in
# docs/reference/error-codes.md.
#
# Match rule: for each {\"error\":\"<text> literal, adjacent C string literals
# split across source lines are joined; the text is taken up to the first '%' or
# backslash (an escape, including the closing quote) and trimmed. The literal is
# documented iff that prefix is a substring of docs/reference/error-codes.md.
# Literals that start with '%' have an empty prefix and are not matched; the doc
# carries one manual section for them ("Dynamic error text (starts with a
# formatted value)"), checked for below.
#
# Usage: scripts/check-error-docs.sh [--list]   (--list prints every prefix)
set -eu
cd "$(dirname "$0")/.."
DOC=docs/reference/error-codes.md
[ -f "$DOC" ] || { echo "missing $DOC" >&2; exit 2; }

prefixes() {
    for f in src/db/*.c; do
        perl -0777 -ne '
            s/"\s*\n\s*"//g;
            while (/\{\\"error\\":\\"(.*?)(?=%|\\)/gs) {
                my $t = $1; $t =~ s/^\s+|\s+$//g; print "$t\n";
            }' "$f"
    done | LC_ALL=C sort -u
}

if [ "${1:-}" = "--list" ]; then prefixes; exit 0; fi

missing=0
empty=0
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
prefixes > "$tmp"
while IFS= read -r p; do
    if [ -z "$p" ]; then empty=$((empty + 1)); continue; fi
    if ! grep -qF -- "$p" "$DOC"; then
        echo "UNDOCUMENTED: $p"
        missing=$((missing + 1))
    fi
done < "$tmp"
total=$(grep -c . "$tmp" || true)
# Literals starting with '%' have no static prefix: the doc must carry the
# manual line below.
if [ "$empty" -gt 0 ]; then
    if ! grep -qF -- 'Dynamic error text (starts with a formatted value)' "$DOC"; then
        echo "UNDOCUMENTED: literals that start with %: add the 'Dynamic error text (starts with a formatted value)' section"
        missing=$((missing + 1))
    fi
fi
echo "error-docs: $total distinct prefixes, $empty start with %, $missing undocumented"
[ "$missing" -eq 0 ]
