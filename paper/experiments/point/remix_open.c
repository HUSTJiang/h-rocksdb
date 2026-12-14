/* The remaining e2_* entry points come from the frozen author-artifact adapter.
 * Select the backend with the same registry branch as scripts/common. */
#include "adapter.h"
#include "xdb.h"
#include "fs.h"
#include "msstv.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void *e2_open(const char *path, int create) {
  (void)create;
  const char *cache = getenv("REMIX_CACHE_MIB");
  if (!cache) return NULL;
  msstz_cfg_default.cache_size_mb = strtoul(cache, NULL, 10);
  xdb_cfg_default.mt_size_mb = 4;
  xdb_cfg_default.wal_size_mb = 8;
  xdb_cfg_default.worker_cores = "auto";
  const struct kvmap_api *api = NULL;
  char *args[] = {"api", "remixdb", (char *)path};
  void *map = NULL;
  if (kvmap_api_helper(3, args, NULL, &api, &map) != 3 || !map ||
      api != &kvmap_api_xdb || vzfs != get_fs("bt") ||
      strcmp(vzfs->y_suffix, ".remix") || msstz_cfg_default.dbits) abort();
  fprintf(stderr, "registry=remixdb fs=bt suffix=%s tags=%d dbits=%d cache_mib=%s\n",
          vzfs->y_suffix, msstz_cfg_default.tags, msstz_cfg_default.dbits, cache);
  return map;
}
