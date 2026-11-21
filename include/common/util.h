#ifndef COMMON_UTIL_H
#define COMMON_UTIL_H
/* Small helpers shared by the worker (and usable by scheduler/client). */
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

uint64_t    util_hton64(uint64_t v);                /* host -> network byte order */
uint64_t    util_ntoh64(uint64_t v);
uint64_t    util_now_ms(void);                      /* CLOCK_MONOTONIC, ms */
void        util_sleep_ms(unsigned ms);             /* EINTR-safe sleep */
size_t      util_strlcpy(char *dst, const char *src, size_t cap);
const char *util_basename(const char *path);

int util_mkdir_p(const char *path, mode_t mode);
int util_rm_rf(const char *path);                   /* recursive delete, ENOENT is OK */
int util_chown_tree(const char *path, uid_t uid, gid_t gid);

int util_write_all(int fd, const void *buf, size_t len);
/* Reads a whole file into a malloc'd, NUL-terminated buffer. Caller frees.
 * Fails (-1, errno=EFBIG) if the file is larger than max_len. */
int util_read_file(const char *path, void **buf, size_t *len, size_t max_len);
/* Writes to "<path>.tmp.<pid>" then rename()s over path. */
int util_write_file_atomic(const char *path, const void *buf, size_t len, mode_t mode);
int util_copy_file(const char *src, const char *dst, mode_t mode);

#endif
