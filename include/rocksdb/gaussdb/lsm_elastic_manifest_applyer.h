#pragma once

#include "rocksdb/file_system.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

class LSMElasticManifestApplyerBase {
public:
  static void Create(const DBOptions& db_options, const std::string& dbname, 
                      const FileOptions& file_options, const std::string manifest_file_name, 
                      LSMElasticManifestApplyerBase** ptr);
  LSMElasticManifestApplyerBase() {}
  LSMElasticManifestApplyerBase(const LSMElasticManifestApplyerBase&) = delete;

  void operator=(const LSMElasticManifestApplyerBase&) = delete;

  virtual ~LSMElasticManifestApplyerBase() {}
  virtual Status Open() = 0;
  virtual Status Close() = 0;
};
}