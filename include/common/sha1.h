#ifndef COMMON_SHA1_H
#define COMMON_SHA1_H
#include <stddef.h>
#include <stdint.h>

#define SHA1_HEX_LEN 41   /* 40 hex chars + NUL */

typedef struct {
    uint32_t state[5];
    uint64_t count;       /* total bytes processed */
    uint8_t  buf[64];
} sha1_ctx;

void sha1_init(sha1_ctx *c);
void sha1_update(sha1_ctx *c, const void *data, size_t len);
void sha1_final(sha1_ctx *c, uint8_t digest[20]);
void sha1_to_hex(const uint8_t digest[20], char hex[SHA1_HEX_LEN]);

/* Convenience wrappers. sha1_file returns 0 on success, -1 on I/O error. */
void sha1_buf_hex(const void *data, size_t len, char hex[SHA1_HEX_LEN]);
int  sha1_file(const char *path, char hex[SHA1_HEX_LEN]);

#endif
