#include "packed_record.h"
#include <limits.h>
#include <string.h>

static uint32_t get32(const uint8_t *p) {
    return (uint32_t)p[0] << 24 | (uint32_t)p[1] << 16 |
           (uint32_t)p[2] << 8 | p[3];
}
static void put32(uint8_t *p, uint32_t n) {
    p[0] = (uint8_t)(n >> 24); p[1] = (uint8_t)(n >> 16);
    p[2] = (uint8_t)(n >> 8); p[3] = (uint8_t)n;
}
static int uint_token(const char **s, uint32_t limit, uint32_t *out) {
    const char *p = *s;
    if (*p < '0' || *p > '9') return 0;
    uint32_t n = 0;
    do {
        uint32_t d = (uint32_t)(*p - '0');
        if (n > limit / 10 || (n == limit / 10 && d > limit % 10)) return 0;
        n = n * 10 + d; p++;
    } while (*p >= '0' && *p <= '9');
    *s = p; *out = n; return 1;
}
static uint32_t numeric_cap(int32_t precision) {
    /* Canonical coefficient strips zero padding even for negative S or S>P;
       a constrained value needs at most P significant coefficient digits. */
    return precision < 0 ? DEC_PAYLOAD_MAX :
           DEC_PAYLOAD_HEADER + ((uint32_t)precision + 1) / 2;
}
static int field_ok(const PkrField *f) {
    if (!f || f->bare > 1 || f->currency > 1) return 0;
    if (f->kind == PKR_FIXED)
        return f->width >= 1 && f->width <= 16 && !f->payload_max &&
               !f->precision && !f->scale && !f->bare && !f->currency;
    if (f->width != PKR_DESCRIPTOR_BYTES) return 0;
    if (f->kind == PKR_VARCHAR)
        return f->payload_max >= 1 && f->payload_max <= PKR_VARCHAR_MAX &&
               (!f->bare || f->payload_max == PKR_VARCHAR_MAX) &&
               !f->precision && !f->scale && !f->currency;
    if (f->kind != PKR_NUMERIC) return 0;
    if (f->bare)
        return f->precision == -1 && !f->scale && !f->currency &&
               f->payload_max == DEC_PAYLOAD_MAX;
    return f->precision >= 1 && f->precision <= DEC_MAX_PRECISION &&
           f->scale >= DEC_MIN_SCALE && f->scale <= DEC_MAX_SCALE &&
           (!f->currency || (f->precision == 19 && f->scale == 4)) &&
           f->payload_max == numeric_cap(f->precision);
}

dec_status pkr_field_fixed(uint32_t width, PkrField *out) {
    if (!out) return DEC_ERR_INVALID;
    memset(out, 0, sizeof(*out));
    if (!width || width > 16) return DEC_ERR_INVALID;
    out->kind = PKR_FIXED; out->width = width; return DEC_OK;
}
dec_status pkr_field_parse(const char *type, PkrField *out) {
    if (!out) return DEC_ERR_INVALID;
    memset(out, 0, sizeof(*out));
    if (!type) return DEC_ERR_INVALID;
    PkrField f = {0}; f.width = PKR_DESCRIPTOR_BYTES;
    if (!strcmp(type, "varchar")) {
        f.kind = PKR_VARCHAR; f.bare = 1; f.payload_max = PKR_VARCHAR_MAX;
    } else if (!strncmp(type, "varchar:", 8)) {
        const char *p = type + 8; uint32_t n;
        if (!uint_token(&p, PKR_VARCHAR_MAX, &n) || *p || !n)
            return DEC_ERR_INVALID;
        f.kind = PKR_VARCHAR; f.payload_max = n;
    } else if (!strcmp(type, "numeric")) {
        f.kind = PKR_NUMERIC; f.bare = 1; f.precision = -1;
        f.payload_max = DEC_PAYLOAD_MAX;
    } else if (!strcmp(type, "currency")) {
        f.kind = PKR_NUMERIC; f.precision = 19; f.scale = 4; f.currency = 1;
        f.payload_max = numeric_cap(f.precision);
    } else if (!strncmp(type, "numeric:", 8)) {
        const char *p = type + 8; uint32_t precision, scale = 0; int neg = 0;
        if (!uint_token(&p, DEC_MAX_PRECISION, &precision) || !precision)
            return DEC_ERR_INVALID;
        if (*p == ',') {
            p++;
            if (*p == '-' || *p == '+') { neg = *p == '-'; p++; }
            if (!uint_token(&p, DEC_MAX_SCALE, &scale)) return DEC_ERR_INVALID;
        }
        if (*p) return DEC_ERR_INVALID;
        f.kind = PKR_NUMERIC; f.precision = (int32_t)precision;
        f.scale = neg ? -(int32_t)scale : (int32_t)scale;
        f.payload_max = numeric_cap(f.precision);
    } else return DEC_ERR_INVALID;
    *out = f; return DEC_OK;
}

dec_status pkr_schema_build(const PkrField *fields, size_t n, PkrSchema *out) {
    if (!out) return DEC_ERR_INVALID;
    /* Local assembly permits rebuilding from out->fields without mutation
       while validation is in progress. No field owns dynamic memory. */
    PkrSchema next = {0};
    if (!fields || !n || n > PKR_MAX_FIELDS) {
        memset(out, 0, sizeof(*out)); return DEC_ERR_INVALID;
    }
    uint64_t directory = 0, payloads = 0;
    for (size_t i = 0; i < n; i++) {
        if (!field_ok(&fields[i])) {
            memset(out, 0, sizeof(*out)); return DEC_ERR_INVALID;
        }
        next.fields[i] = fields[i];
        next.fields[i].offset = (uint32_t)directory;
        directory += fields[i].width; payloads += fields[i].payload_max;
    }
    uint64_t prefix = 1 + (n + 7) / 8, maximum = prefix + directory + payloads;
    if (maximum > INT32_MAX) {
        memset(out, 0, sizeof(*out)); return DEC_ERR_RANGE;
    }
    next.nfields = (uint32_t)n; next.prefix = (uint32_t)prefix;
    next.directory = (uint32_t)directory; next.maximum = (uint32_t)maximum;
    *out = next; return DEC_OK;
}
static int schema_ok(const PkrSchema *s) {
    if (!s || !s->nfields || s->nfields > PKR_MAX_FIELDS ||
        s->prefix != 1 + (s->nfields + 7) / 8) return 0;
    uint64_t dir = 0, payload = 0;
    for (size_t i = 0; i < s->nfields; i++) {
        const PkrField *f = &s->fields[i];
        if (!field_ok(f) || f->offset != dir) return 0;
        dir += f->width; payload += f->payload_max;
    }
    return dir == s->directory && s->prefix + dir + payload <= INT32_MAX &&
           s->maximum == s->prefix + dir + payload;
}

dec_status pkr_schema_validate(const PkrSchema *schema) {
    return schema_ok(schema)?DEC_OK:DEC_ERR_INVALID;
}

dec_status pkr_numeric_encode(const PkrField *f, const char *text, size_t n,
                              uint8_t *out, size_t cap, size_t *used,
                              char *err, size_t errsz) {
    if (err && errsz) err[0] = '\0';
    if (!used) return DEC_ERR_INVALID;
    *used = 0;
    if (!field_ok(f) || f->kind != PKR_NUMERIC || !text || !out)
        return DEC_ERR_INVALID;
    if (pkr_numeric_fast_encode(f, text, n, out, cap, used, err, errsz))
        return DEC_OK;
    dec_t parsed, rounded;
    uint16_t pb[DEC_INLINE_LIMBS], rb[DEC_INLINE_LIMBS];
    dec_init_buf(&parsed, pb, DEC_INLINE_LIMBS); dec_init_buf(&rounded, rb, DEC_INLINE_LIMBS);
    dec_status st = dec_parse(text, n, &parsed, err, errsz);
    const dec_t *value = &parsed;
    if (st == DEC_OK && !f->bare) {
        st = dec_apply_precision(&parsed, f->precision, f->scale,
                                 &rounded, err, errsz);
        value = &rounded;
    }
    if (st == DEC_OK && dec_payload_len(value) > f->payload_max) st = DEC_ERR_RANGE;
    if (st == DEC_OK) st = dec_pack(value, out, cap, used);
    dec_free(&rounded); dec_free(&parsed); return st;
}
#if defined(__SIZEOF_INT128__)
typedef unsigned __int128 fastmag_t;
#else
typedef uint64_t fastmag_t;
#endif
#define FAST_MAX_PREC PKR_NUMERIC_FAST_MAX_PREC
#define FASTMAG_MAX ((fastmag_t)~(fastmag_t)0)

/* Emit the canonical packed payload for |value| = mag * 10^-scale. */
static int pack_scaled_mag(int neg, fastmag_t mag, int32_t scale,
                           uint8_t *out, size_t cap, size_t *used) {
    if (mag == 0) {
        return dec_pack_coeff(DEC_SIGN_ZERO, NULL, 0, 0, scale,
                              out, cap, used) == DEC_OK;
    }
    int t = 0;
    while (mag % 10 == 0) { mag /= 10; t++; }
    char rev[48], digits[48];
    size_t nd = 0;
    while (mag) {
        rev[nd++] = (char)('0' + (unsigned)(mag % 10));
        mag /= 10;
    }
    for (size_t i = 0; i < nd; i++) digits[i] = rev[nd - 1 - i];
    int32_t m = (int32_t)t - scale;
    dec_sign sign = neg ? DEC_SIGN_NEG : DEC_SIGN_POS;
    return dec_pack_coeff(sign, digits, nd, m, scale, out, cap, used) == DEC_OK;
}

int pkr_numeric_fast_encode(const PkrField *f, const char *text, size_t n,
                            uint8_t *out, size_t cap, size_t *used,
                            char *err, size_t errsz) {
    if (err && errsz) err[0] = '\0';
    if (!used) return 0;
    *used = 0;
    if (!f || f->kind != PKR_NUMERIC || !text || !out) return 0;
    int bare = f->bare ? 1 : 0;
    int scale = 0;
    if (!bare) {
        if (f->precision < 1 || f->precision > FAST_MAX_PREC ||
            f->scale < 0 || f->scale > f->precision)
            return 0;
        scale = f->scale;
    }
    /* Simple decimal grammar: optional sign, digits, optional .digits.
       Anything else falls back so the general parser owns diagnostics. */
    size_t i = 0;
    int neg = 0;
    if (i < n && (text[i] == '-' || text[i] == '+')) {
        neg = text[i] == '-';
        i++;
    }
    fastmag_t mag = 0;
    int any_digit = 0;
    while (i < n && text[i] >= '0' && text[i] <= '9') {
        unsigned d = (unsigned)(text[i] - '0');
        if (mag > (FASTMAG_MAX - d) / 10) return 0;
        mag = mag * 10 + d;
        any_digit = 1;
        i++;
    }
    size_t frac_kept = 0, frac_seen = 0;
    int round_up = 0;
    if (i < n && text[i] == '.') {
        i++;
        while (i < n && text[i] >= '0' && text[i] <= '9') {
            unsigned d = (unsigned)(text[i] - '0');
            any_digit = 1;
            if (bare) {
                if (frac_seen >= (size_t)DEC_MAX_DSCALE) return 0;
                if (mag > (FASTMAG_MAX - d) / 10) return 0;
                mag = mag * 10 + d;
                frac_seen++;
            } else if ((int)frac_seen < scale) {
                if (mag > (FASTMAG_MAX - d) / 10) return 0;
                mag = mag * 10 + d;
                frac_kept++;
                frac_seen++;
            } else {
                if ((int)frac_seen == scale && d >= 5) round_up = 1;
                frac_seen++;
            }
            i++;
        }
    }
    if (!any_digit || i != n) return 0;
    if (bare) {
        if (frac_seen > (size_t)DEC_MAX_DSCALE) return 0;
        if (pack_scaled_mag(neg, mag, (int32_t)frac_seen, out, cap, used))
            return 1;
        return 0;
    }
    /* Keep the historical rejection for over-wide fractional input: fall
       back to dec_parse, which refuses display scales above DEC_MAX_DSCALE. */
    if (frac_seen > (size_t)DEC_MAX_DSCALE) return 0;
    while ((int)frac_kept < scale) {
        if (mag > FASTMAG_MAX / 10) return 0;
        mag *= 10;
        frac_kept++;
    }
    if (round_up) {
        if (mag == FASTMAG_MAX) return 0;
        mag++;
    }
    fastmag_t limit = 1;
    for (int k = 0; k < f->precision; k++) {
        if (limit > FASTMAG_MAX / 10) { limit = FASTMAG_MAX; break; }
        limit *= 10;
    }
    if (mag >= limit) return 0;
    if (!pack_scaled_mag(neg, mag, scale, out, cap, used))
        return 0;
    return 1;
}

/* Parse an unsigned simple decimal magnitude at frac_digits scale (no
   rounding); returns 1 when the text is in the fast grammar and fits. */
static int fast_parse_simple(const char *text, size_t n, fastmag_t *mag,
                             size_t *frac_digits) {
    size_t i = 0;
    fastmag_t v = 0;
    int any = 0;
    while (i < n && text[i] >= '0' && text[i] <= '9') {
        unsigned d = (unsigned)(text[i] - '0');
        if (v > (FASTMAG_MAX - d) / 10) return 0;
        v = v * 10 + d;
        any = 1;
        i++;
    }
    size_t frac = 0;
    if (i < n && text[i] == '.') {
        i++;
        while (i < n && text[i] >= '0' && text[i] <= '9') {
            unsigned d = (unsigned)(text[i] - '0');
            if (v > (FASTMAG_MAX - d) / 10) return 0;
            v = v * 10 + d;
            frac++;
            any = 1;
            i++;
        }
    }
    if (!any || i != n) return 0;
    if (frac > (size_t)DEC_MAX_DSCALE) return 0;
    *mag = v;
    *frac_digits = frac;
    return 1;
}

int pkr_numeric_fast_increment(const PkrField *f, const uint8_t *oldp,
                               size_t oldlen, const char *delta, size_t dlen,
                               uint8_t *out, size_t cap, size_t *used) {
    if (!used) return 0;
    *used = 0;
    if (!f || f->kind != PKR_NUMERIC || f->bare || !oldp || !delta || !out)
        return 0;
    if (f->precision < 1 || f->precision > FAST_MAX_PREC ||
        f->scale < 0 || f->scale > f->precision)
        return 0;
    if (dec_validate_fixed_payload(oldp, oldlen, f->precision, f->scale) != DEC_OK)
        return 0;
    uint32_t ond = (uint32_t)oldp[4] << 24 | (uint32_t)oldp[5] << 16 |
                   (uint32_t)oldp[6] << 8 | (uint32_t)oldp[7];
    int32_t om = (int32_t)((uint32_t)oldp[8] << 24 | (uint32_t)oldp[9] << 16 |
                           (uint32_t)oldp[10] << 8 | (uint32_t)oldp[11]);
    fastmag_t oldmag = 0;
    int oldneg = 0;
    if (ond != 0) {
        oldneg = oldp[1] == DEC_SIGN_NEG;
        for (uint32_t k = 0; k < ond; k++) {
            uint8_t byte = oldp[DEC_PAYLOAD_HEADER + k / 2];
            unsigned nib = (k & 1) ? (byte & 0x0F) : (byte >> 4);
            if (nib > 9) return 0;
            if (oldmag > (FASTMAG_MAX - nib) / 10) return 0;
            oldmag = oldmag * 10 + nib;
        }
        int shift = om + f->scale;
        if (shift < 0) return 0;
        for (int k = 0; k < shift; k++) {
            if (oldmag > FASTMAG_MAX / 10) return 0;
            oldmag *= 10;
        }
    }
    size_t di = 0;
    int dneg = 0;
    if (di < dlen && (delta[di] == '-' || delta[di] == '+')) {
        dneg = delta[di] == '-';
        di++;
    }
    fastmag_t dmag = 0;
    size_t dfac = 0;
    if (!fast_parse_simple(delta + di, dlen - di, &dmag, &dfac))
        return 0;
    size_t C = (size_t)f->scale > dfac ? (size_t)f->scale : dfac;
    /* The scaling/rounding divisor is 10^(C-scale), and scaling uses
       10^(C-S)/10^(C-D). Cap C at FAST_MAX_PREC so every power of ten used
       here fits fastmag_t; wider fractions fall back to decnum instead of
       overflowing the divisor. */
    if (C > (size_t)FAST_MAX_PREC) return 0;
    for (size_t k = (size_t)f->scale; k < C; k++) {
        if (oldmag > FASTMAG_MAX / 10) return 0;
        oldmag *= 10;
    }
    for (size_t k = dfac; k < C; k++) {
        if (dmag > FASTMAG_MAX / 10) return 0;
        dmag *= 10;
    }
    /* Signed add at common scale C. */
    int rneg = 0;
    fastmag_t rmag = 0;
    if (oldneg == dneg) {
        if (oldmag > FASTMAG_MAX - dmag) return 0;
        rmag = oldmag + dmag;
        rneg = oldneg;
    } else if (oldmag >= dmag) {
        rmag = oldmag - dmag;
        rneg = oldneg;
    } else {
        rmag = dmag - oldmag;
        rneg = dneg;
    }
    if (rmag == 0) rneg = 0;
    /* Round to field scale S, half away from zero. */
    if (C > (size_t)f->scale) {
        fastmag_t div = 1;
        for (size_t k = (size_t)f->scale; k < C; k++) div *= 10;
        fastmag_t q = rmag / div;
        fastmag_t rem = rmag % div;
        if (rem >= div / 2 + (div & 1)) q++;
        rmag = q;
        if (rmag == 0) rneg = 0;
    }
    fastmag_t limit = 1;
    for (int k = 0; k < f->precision; k++) {
        if (limit > FASTMAG_MAX / 10) { limit = FASTMAG_MAX; break; }
        limit *= 10;
    }
    if (rmag >= limit) return 0;
    return pack_scaled_mag(rneg, rmag, f->scale, out, cap, used);
}

static dec_status numeric_payload(const PkrField *f, const uint8_t *p, size_t n) {
    if (f && f->kind == PKR_NUMERIC) {
        if (f->bare) {
            return dec_validate_payload(p, n) == DEC_OK ? DEC_OK
                                                        : DEC_ERR_PAYLOAD;
        }
        if (f->scale >= 0 && f->scale <= f->precision) {
            return dec_validate_fixed_payload(p, n, f->precision, f->scale) == DEC_OK
                ? DEC_OK : DEC_ERR_PAYLOAD;
        }
    }
    dec_t d, r;
    uint16_t db[DEC_INLINE_LIMBS], rb[DEC_INLINE_LIMBS];
    dec_init_buf(&d, db, DEC_INLINE_LIMBS); dec_init_buf(&r, rb, DEC_INLINE_LIMBS);
    dec_status st = dec_unpack(p, n, &d);
    if (st == DEC_OK && !f->bare) {
        st = dec_apply_precision(&d, f->precision, f->scale, &r, NULL, 0);
        if (st == DEC_OK && (dec_cmp(&d, &r) || d.dscale != r.dscale))
            st = DEC_ERR_PAYLOAD;
    }
    dec_free(&r); dec_free(&d);
    if (st == DEC_OK || st == DEC_ERR_NOMEM) return st;
    return DEC_ERR_PAYLOAD;
}
static dec_status cell_ok(const PkrField *f, const PkrCell *c, int trusted) {
    if (c->is_null > 1) return DEC_ERR_INVALID;
    if (c->is_null) return (!c->data && !c->len) ? DEC_OK : DEC_ERR_INVALID;
    if (f->kind == PKR_FIXED)
        return (c->data && c->len == f->width) ? DEC_OK : DEC_ERR_PAYLOAD;
    if (c->len > f->payload_max) return DEC_ERR_RANGE;
    if (c->len && !c->data) return DEC_ERR_INVALID;
    if (f->kind == PKR_NUMERIC && !trusted) return numeric_payload(f, c->data, c->len);
    return DEC_OK;
}
static dec_status measure(const PkrSchema *s, const PkrCell *cells, size_t n,
                          size_t *used, int trusted) {
    size_t total = s->prefix + s->directory;
    for (size_t i = 0; i < n; i++) {
        dec_status st = cell_ok(&s->fields[i], &cells[i], trusted);
        if (st != DEC_OK) return st;
        if (!cells[i].is_null && s->fields[i].kind != PKR_FIXED)
            total += cells[i].len;
    }
    if (total > s->maximum) return DEC_ERR_RANGE;
    *used = total; return DEC_OK;
}
dec_status pkr_measure(const PkrSchema *s, const PkrCell *cells, size_t n,
                       size_t *used) {
    if (!used) return DEC_ERR_INVALID;
    *used = 0;
    if (!schema_ok(s) || !cells || n != s->nfields) return DEC_ERR_INVALID;
    return measure(s, cells, n, used, 0);
}
dec_status pkr_measure_trusted(const PkrSchema *s, const PkrCell *cells,
                               size_t n, size_t *used) {
    if (!used) return DEC_ERR_INVALID;
    *used = 0;
    if (!s || !cells || n != s->nfields) return DEC_ERR_INVALID;
    return measure(s, cells, n, used, 1);
}
static int overlap(const void *a, size_t an, const void *b, size_t bn) {
    if (!an || !bn) return 0;
    uintptr_t x = (uintptr_t)a, y = (uintptr_t)b;
    if (an > UINTPTR_MAX - x || bn > UINTPTR_MAX - y) return 1;
    return x < y + bn && y < x + an;
}
dec_status pkr_compose(const PkrSchema *s, const PkrCell *cells, size_t n,
                       uint8_t *out, size_t cap, size_t *used) {
    if (!used) return DEC_ERR_INVALID;
    *used = 0;
    if (!out) return DEC_ERR_INVALID;
    size_t need = 0; dec_status st = pkr_measure(s, cells, n, &need);
    if (st != DEC_OK) return st;
    if (cap < need) return DEC_ERR_TRUNCATED;
    st = pkr_compose_measured(s, cells, n, out, need);
    if (st == DEC_OK) *used = need;
    return st;
}
dec_status pkr_compose_measured(const PkrSchema *s, const PkrCell *cells,
                                size_t n, uint8_t *out, size_t need) {
    if (!s || !cells || !out || n != s->nfields) return DEC_ERR_INVALID;
    for (size_t i = 0; i < n; i++)
        if (overlap(out, need, cells[i].data, cells[i].len)) return DEC_ERR_INVALID;
    /* No operations after this point allocate or can fail. */
    memset(out, 0, s->prefix + s->directory);
    out[0] = (uint8_t)(s->prefix - 1);
    uint8_t *dir = out + s->prefix;
    size_t cursor = s->directory;
    for (size_t i = 0; i < n; i++) {
        const PkrField *f = &s->fields[i]; const PkrCell *c = &cells[i];
        if (c->is_null) { out[1 + i / 8] |= (uint8_t)(1u << (i % 8)); continue; }
        if (f->kind == PKR_FIXED) memcpy(dir + f->offset, c->data, f->width);
        else if (c->len) {
            put32(dir + f->offset, (uint32_t)cursor);
            put32(dir + f->offset + 4, (uint32_t)c->len);
            memcpy(dir + cursor, c->data, c->len); cursor += c->len;
        }
    }
    return DEC_OK;
}

static dec_status pkr_view_common(const PkrSchema *s, const uint8_t *v,
                                  size_t n, uint8_t flags, PkrView *out,
                                  int skip_schema) {
    if (!out) return DEC_ERR_INVALID;
    memset(out, 0, sizeof(*out));
    if ((!skip_schema && !schema_ok(s)) || !s || !v) { return DEC_ERR_INVALID; }
    if (flags != PKR_FLAGS || n < (size_t)s->prefix + s->directory ||
        n > s->maximum || v[0] != s->prefix - 1) return DEC_ERR_PAYLOAD;
    unsigned rem = s->nfields % 8;
    if (rem && (v[s->prefix - 1] & (uint8_t)(0xFFu << rem))) { return DEC_ERR_PAYLOAD; }
    const uint8_t *dir = v + s->prefix;
    size_t cursor = s->directory, region = n - s->prefix;
    for (size_t i = 0; i < s->nfields; i++) {
        const PkrField *f = &s->fields[i];
        int is_null = !!(v[1 + i / 8] & (1u << (i % 8)));
        const uint8_t *entry = dir + f->offset;
        if (f->kind == PKR_FIXED) {
            if (is_null) for (size_t j = 0; j < f->width; j++)
                if (entry[j]) { return DEC_ERR_PAYLOAD; }
            continue;
        }
        uint32_t off = get32(entry), len = get32(entry + 4);
        if (!len) {
            if (off || (!is_null && f->kind == PKR_NUMERIC)) { return DEC_ERR_PAYLOAD; }
            continue;
        }
        if (is_null || len > f->payload_max || off != cursor ||
            cursor > region || len > region - cursor) { return DEC_ERR_PAYLOAD; }
        if (f->kind == PKR_NUMERIC) {
            dec_status st = numeric_payload(f, dir + off, len);
            if (st != DEC_OK) { return st; }
        }
        cursor += len;
    }
    if (cursor != region) { return DEC_ERR_PAYLOAD; }
    out->schema = s; out->value = v; out->len = n; return DEC_OK;
}
dec_status pkr_view(const PkrSchema *s, const uint8_t *v, size_t n,
                    uint8_t flags, PkrView *out) {
    return pkr_view_common(s, v, n, flags, out, 0);
}
dec_status pkr_view_trusted(const PkrSchema *s, const uint8_t *v, size_t n,
                            uint8_t flags, PkrView *out) {
    return pkr_view_common(s, v, n, flags, out, 1);
}
static dec_status pkr_span_common(const PkrView *v, size_t index, PkrSpan *out,
                                  int skip_schema) {
    if (!out) return DEC_ERR_INVALID;
    memset(out, 0, sizeof(*out));
    if (!v || (!skip_schema && !schema_ok(v->schema)) || !v->schema ||
        !v->value || index >= v->schema->nfields)
        return DEC_ERR_INVALID;
    const PkrSchema *s = v->schema; const PkrField *f = &s->fields[index];
    if (v->value[1 + index / 8] & (1u << (index % 8))) {
        out->state = PKR_NULL; return DEC_OK;
    }
    const uint8_t *dir = v->value + s->prefix;
    const uint8_t *entry = dir + f->offset;
    out->state = PKR_PRESENT;
    if (f->kind == PKR_FIXED) { out->data = entry; out->len = f->width; }
    else {
        out->len = get32(entry + 4);
        out->data = dir + (out->len ? get32(entry) : s->directory);
    }
    return DEC_OK;
}
dec_status pkr_span(const PkrView *v, size_t index, PkrSpan *out) {
    return pkr_span_common(v, index, out, 0);
}
dec_status pkr_span_trusted(const PkrView *v, size_t index, PkrSpan *out) {
    return pkr_span_common(v, index, out, 1);
}
static dec_status record_bytes(size_t value, size_t key, size_t *out) {
    if (!out) return DEC_ERR_INVALID;
    *out = 0;
    if (!key || key > 1024 || value > SIZE_MAX - 24 - key - 7) return DEC_ERR_RANGE;
    size_t bytes = (24 + key + value + 7) & ~(size_t)7;
    *out = bytes < 32 ? 32 : bytes; return DEC_OK;
}
dec_status pkr_slot_bound(const PkrSchema *s, size_t key, size_t *out) {
    if (!out) return DEC_ERR_INVALID;
    *out = 0;
    if (!schema_ok(s)) return DEC_ERR_INVALID;
    return record_bytes(s->maximum, key, out);
}
dec_status pkr_record_fits(const PkrSchema *s, size_t actual, size_t key,
                           size_t segment_max, size_t *out) {
    if (!out) return DEC_ERR_INVALID;
    *out = 0;
    if (!schema_ok(s)) return DEC_ERR_INVALID;
    if (actual < (size_t)s->prefix + s->directory || actual > s->maximum)
        return DEC_ERR_RANGE;
    size_t bytes = 0; dec_status st = record_bytes(actual, key, &bytes);
    if (st != DEC_OK) return st;
    if (bytes > segment_max) return DEC_ERR_RANGE;
    *out = bytes; return DEC_OK;
}
