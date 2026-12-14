#pragma once
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
// Caller supplies fresh path on load, existing path on run.
void *e2_open(const char *path, int create);
void e2_close(void *db);
void *e2_thread(void *db);
void e2_unthread(void *worker);
// 32-byte keys, 80-byte values. put returns 1 on success.
int e2_put(void *worker, const unsigned char *key, const unsigned char *value);
// Hit=1, miss=0, error=-1. On hit copy exactly 80 bytes into caller buffer.
int e2_get(void *worker, const unsigned char *key, unsigned char *out);
int encoding_geometry(void *worker, const unsigned char *key, unsigned char *out,
                      uint64_t *route, uint64_t *candidates, uint64_t *attempts);
// Called once during load after final put and after releasing all worker refs.
// Return 1 when immutable contents published and all pending work drained.
int e2_drain(void *db);
#ifdef __cplusplus
}
#endif
