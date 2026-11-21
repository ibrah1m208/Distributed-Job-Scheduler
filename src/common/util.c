#define _GNU_SOURCE
#include "common/util.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

uint64_t util_hton64(uint64_t v)
{
    uint8_t b[8]; uint64_t r;
    for (int i = 0; i < 8; i++) b[i] = (uint8_t)(v >> (56 - 8 * i));
    memcpy(&r, b, 8);
    return r;
}

uint64_t util_ntoh64(uint64_t v)
{
    uint8_t b[8]; uint64_t r = 0;
    memcpy(b, &v, 8);
    for (int i = 0; i < 8; i++) r = (r << 8) | b[i];
    return r;
}

uint64_t util_now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}

void util_sleep_ms(unsigned ms)
{
    struct timespec ts = { ms / 1000, (long)(ms % 1000) * 1000000L };
    while (nanosleep(&ts, &ts) < 0 && errno == EINTR)
        ;
}

size_t util_strlcpy(char *dst, const char *src, size_t cap)
{
    size_t n = strlen(src);
    if (cap) {
        size_t c = n >= cap ? cap - 1 : n;
        memcpy(dst, src, c);
        dst[c] = '\0';
    }
    return n;
}

const char *util_basename(const char *path)
{
    const char *s = strrchr(path, '/');
    return s ? s + 1 : path;
}

int util_mkdir_p(const char *path, mode_t mode)
{
    char tmp[PATH_MAX];
    if (strlen(path) >= sizeof tmp) { errno = ENAMETOOLONG; return -1; }
    strcpy(tmp, path);
    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(tmp, mode) < 0 && errno != EEXIST) return -1;
            *p = '/';
        }
    }
    if (mkdir(tmp, mode) < 0 && errno != EEXIST) return -1;
    return 0;
}

typedef enum { WALK_RM, WALK_CHOWN } walk_op;

static int walk(const char *path, walk_op op, uid_t uid, gid_t gid)
{
    struct stat st;
    if (lstat(path, &st) < 0) return errno == ENOENT ? 0 : -1;
    int rc = 0;
    if (S_ISDIR(st.st_mode)) {
        DIR *d = opendir(path);
        if (!d) return -1;
        struct dirent *e;
        while ((e = readdir(d)) != NULL) {
            if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
            char child[PATH_MAX];
            if (snprintf(child, sizeof child, "%s/%s", path, e->d_name) >= (int)sizeof child) { rc = -1; continue; }
            if (walk(child, op, uid, gid) < 0) rc = -1;
        }
        closedir(d);
    }
    if (op == WALK_RM) {
        if ((S_ISDIR(st.st_mode) ? rmdir(path) : unlink(path)) < 0) rc = -1;
    } else if (lchown(path, uid, gid) < 0) {
        rc = -1;
    }
    return rc;
}

int util_rm_rf(const char *path)                          { return walk(path, WALK_RM, 0, 0); }
int util_chown_tree(const char *path, uid_t u, gid_t g)   { return walk(path, WALK_CHOWN, u, g); }

int util_write_all(int fd, const void *buf, size_t len)
{
    const char *p = buf;
    while (len) {
        ssize_t n = write(fd, p, len);
        if (n < 0) { if (errno == EINTR) continue; return -1; }
        p += n; len -= (size_t)n;
    }
    return 0;
}

int util_read_file(const char *path, void **buf, size_t *len, size_t max_len)
{
    int fd = open(path, O_RDONLY);
    if (fd < 0) return -1;
    struct stat st;
    if (fstat(fd, &st) < 0) { close(fd); return -1; }
    if ((size_t)st.st_size > max_len) { close(fd); errno = EFBIG; return -1; }
    char *b = malloc((size_t)st.st_size + 1);
    if (!b) { close(fd); return -1; }
    size_t got = 0;
    while (got < (size_t)st.st_size) {
        ssize_t n = read(fd, b + got, (size_t)st.st_size - got);
        if (n < 0) { if (errno == EINTR) continue; free(b); close(fd); return -1; }
        if (n == 0) break;
        got += (size_t)n;
    }
    close(fd);
    b[got] = '\0';
    *buf = b;
    if (len) *len = got;
    return 0;
}

int util_write_file_atomic(const char *path, const void *buf, size_t len, mode_t mode)
{
    char tmp[PATH_MAX];
    if (snprintf(tmp, sizeof tmp, "%s.tmp.%d", path, (int)getpid()) >= (int)sizeof tmp) { errno = ENAMETOOLONG; return -1; }
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, mode);
    if (fd < 0) return -1;
    if (util_write_all(fd, buf, len) < 0) { close(fd); unlink(tmp); return -1; }
    close(fd);
    if (rename(tmp, path) < 0) { unlink(tmp); return -1; }
    return 0;
}

int util_copy_file(const char *src, const char *dst, mode_t mode)
{
    int in = open(src, O_RDONLY);
    if (in < 0) return -1;
    int out = open(dst, O_WRONLY | O_CREAT | O_TRUNC, mode);
    if (out < 0) { close(in); return -1; }
    char buf[65536];
    int rc = 0;
    for (;;) {
        ssize_t n = read(in, buf, sizeof buf);
        if (n < 0) { if (errno == EINTR) continue; rc = -1; break; }
        if (n == 0) break;
        if (util_write_all(out, buf, (size_t)n) < 0) { rc = -1; break; }
    }
    if (fchmod(out, mode) < 0) rc = -1;
    close(in);
    close(out);
    if (rc < 0) unlink(dst);
    return rc;
}
