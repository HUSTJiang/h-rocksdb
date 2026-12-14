// Compile as the xdb translation unit to use the existing compaction operation
// for an explicit end-of-load flush, which the public API does not expose.
#include "author/xdb.c"
#include "adapter.h"
#include <stdio.h>
#include <stdlib.h>
void *e2_open(const char *path, int create) {
  (void)create;
  struct xdb_cfg cfg = xdb_cfg_default;
  msstz_cfg_default.dbits = true;
  msstz_cfg_default.bt_bloom = getenv("E2_DISCO_BLOOM") &&
      strtoul(getenv("E2_DISCO_BLOOM"), NULL, 10);
  msstz_cfg_default.cache_size_mb = getenv("E2_DISCO_CACHE") ?
      strtoul(getenv("E2_DISCO_CACHE"), NULL, 10) : 0;
  cfg.mt_size_mb = 4;
  cfg.wal_size_mb = 8;
  cfg.worker_cores = "auto";
  fprintf(stderr,"disco dbits=%d bt_bloom=%d cache_mib=%zu mt_mib=%zu wal_mib=%zu\n",
          msstz_cfg_default.dbits,msstz_cfg_default.bt_bloom,msstz_cfg_default.cache_size_mb,cfg.mt_size_mb,cfg.wal_size_mb);
  return xdb_open(path,&cfg);
}
void e2_close(void *db) { xdb_close(db); }
void *e2_thread(void *db) { return xdb_ref(db); }
void e2_unthread(void *worker) { xdb_unref(worker); }
int e2_put(void *worker,const unsigned char *key,const unsigned char *value) {
  return remixdb_put(worker,key,32,value,80);
}
int e2_get(void *worker,const unsigned char *key,unsigned char *out) {
  unsigned len=0;
  if (!remixdb_get(worker,key,32,out,&len)) return 0;
  return len==80 ? 1 : -1;
}
int e2_drain(void *ptr) {
  struct xdb *db=ptr;
  db->running=false;
  if (pthread_join(db->comp_pid,NULL)!=0) return 0;
  if (db->mtsz) xdb_do_comp(db,0);
  const int drained=db->mtsz==0;
  db->running=true;
  if (pthread_create(&db->comp_pid,NULL,xdb_compaction_worker,db)!=0) abort();
  fprintf(stderr,"disco drained=%d mt_bytes=%lu head=%lu\n",drained,db->mtsz,msstz_version(db->z));
  return drained;
}
