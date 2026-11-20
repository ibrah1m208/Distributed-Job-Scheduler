#include "common/sha1.h"

#include <errno.h>
#include <fcntl.h>
#include <string.h>
#include <unistd.h>

#define ROL(v, b) (((v) << (b)) | ((v) >> (32 - (b))))

static void transform(uint32_t st[5], const uint8_t blk[64])
{
    uint32_t w[80], a, b, c, d, e, f, k, t;
    for (int i = 0; i < 16; i++)
        w[i] = (uint32_t)blk[4*i] << 24 | (uint32_t)blk[4*i+1] << 16 |
               (uint32_t)blk[4*i+2] << 8 | (uint32_t)blk[4*i+3];
    for (int i = 16; i < 80; i++)
        w[i] = ROL(w[i-3] ^ w[i-8] ^ w[i-14] ^ w[i-16], 1);

    a = st[0]; b = st[1]; c = st[2]; d = st[3]; e = st[4];
    for (int i = 0; i < 80; i++) {
        if      (i < 20) { f = (b & c) | (~b & d);          k = 0x5A827999; }
        else if (i < 40) { f = b ^ c ^ d;                   k = 0x6ED9EBA1; }
        else if (i < 60) { f = (b & c) | (b & d) | (c & d); k = 0x8F1BBCDC; }
        else             { f = b ^ c ^ d;                   k = 0xCA62C1D6; }
        t = ROL(a, 5) + f + e + k + w[i];
        e = d; d = c; c = ROL(b, 30); b = a; a = t;
    }
    st[0] += a; st[1] += b; st[2] += c; st[3] += d; st[4] += e;
}

void sha1_init(sha1_ctx *c)
{
    c->state[0] = 0x67452301; c->state[1] = 0xEFCDAB89; c->state[2] = 0x98BADCFE;
    c->state[3] = 0x10325476; c->state[4] = 0xC3D2E1F0;
    c->count = 0;
}

void sha1_update(sha1_ctx *c, const void *data, size_t len)
{
    const uint8_t *p = data;
    size_t fill = (size_t)(c->count % 64);
    c->count += len;
    if (fill) {
        size_t n = 64 - fill;
        if (n > len) n = len;
        memcpy(c->buf + fill, p, n);
        p += n; len -= n; fill += n;
        if (fill < 64) return;
        transform(c->state, c->buf);
    }
    while (len >= 64) { transform(c->state, p); p += 64; len -= 64; }
    memcpy(c->buf, p, len);
}

void sha1_final(sha1_ctx *c, uint8_t out[20])
{
    uint64_t bits = c->count * 8;
    uint8_t pad = 0x80, zero = 0, len_be[8];
    sha1_update(c, &pad, 1);
    while (c->count % 64 != 56) sha1_update(c, &zero, 1);
    for (int i = 0; i < 8; i++) len_be[i] = (uint8_t)(bits >> (56 - 8 * i));
    sha1_update(c, len_be, 8);
    for (int i = 0; i < 5; i++) {
        out[4*i] = (uint8_t)(c->state[i] >> 24); out[4*i+1] = (uint8_t)(c->state[i] >> 16);
        out[4*i+2] = (uint8_t)(c->state[i] >> 8); out[4*i+3] = (uint8_t)c->state[i];
    }
}

void sha1_to_hex(const uint8_t d[20], char hex[SHA1_HEX_LEN])
{
    static const char *H = "0123456789abcdef";
    for (int i = 0; i < 20; i++) { hex[2*i] = H[d[i] >> 4]; hex[2*i+1] = H[d[i] & 15]; }
    hex[40] = '\0';
}

void sha1_buf_hex(const void *data, size_t len, char hex[SHA1_HEX_LEN])
{
    sha1_ctx c; uint8_t d[20];
    sha1_init(&c); sha1_update(&c, data, len); sha1_final(&c, d);
    sha1_to_hex(d, hex);
}

int sha1_file(const char *path, char hex[SHA1_HEX_LEN])
{
    int fd = open(path, O_RDONLY);
    if (fd < 0) return -1;
    sha1_ctx c; uint8_t d[20], buf[65536];
    sha1_init(&c);
    for (;;) {
        ssize_t n = read(fd, buf, sizeof buf);
        if (n < 0) { if (errno == EINTR) continue; close(fd); return -1; }
        if (n == 0) break;
        sha1_update(&c, buf, (size_t)n);
    }
    close(fd);
    sha1_final(&c, d);
    sha1_to_hex(d, hex);
    return 0;
}
