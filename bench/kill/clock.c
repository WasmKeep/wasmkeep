// Linux, 64-bit. The controller replaces the file atomically, in milliseconds.
// Use the kernel underneath so even libc's vDSO wrappers cannot recurse here.
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

static long offset(void) {
    int saved = errno;
    const char *path = getenv("KILL_CLOCK_FILE");
    int fd = path ? open(path, O_RDONLY | O_CLOEXEC) : -1;
    char buf[32], *end;
    ssize_t n;
    do {
        n = read(fd, buf, sizeof(buf) - 1);
    } while (n < 0 && errno == EINTR);
    if (n <= 0 || close(fd))
        _exit(125);
    buf[n] = 0;
    long ms = strtol(buf, &end, 10);
    if (*end || ms < -3600000 || ms > 3600000)
        _exit(125);
    errno = saved;
    return ms;
}

int clock_gettime(clockid_t clock, struct timespec *ts) {
    int result = syscall(SYS_clock_gettime, clock, ts);
    if (result == 0 && clock == CLOCK_REALTIME) {
        long ms = offset();
        ts->tv_sec += ms / 1000;
        ts->tv_nsec += (ms % 1000) * 1000000;
        if (ts->tv_nsec < 0) {
            ts->tv_nsec += 1000000000;
            ts->tv_sec--;
        } else if (ts->tv_nsec >= 1000000000) {
            ts->tv_nsec -= 1000000000;
            ts->tv_sec++;
        }
    }
    return result;
}

int gettimeofday(struct timeval *tv, void *tz) {
    struct timespec ts;
    if (tz && syscall(SYS_gettimeofday, NULL, tz))
        return -1;
    if (clock_gettime(CLOCK_REALTIME, &ts))
        return -1;
    tv->tv_sec = ts.tv_sec;
    tv->tv_usec = ts.tv_nsec / 1000;
    return 0;
}

time_t time(time_t *out) {
    struct timespec ts;
    if (clock_gettime(CLOCK_REALTIME, &ts))
        return -1;
    if (out)
        *out = ts.tv_sec;
    return ts.tv_sec;
}
