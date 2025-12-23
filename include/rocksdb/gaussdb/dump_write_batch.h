#pragma once

#include <string>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

std::string dump_write_batch(const char* record, unsigned int rec_size,
                             bool print_header, bool print_values,
                             bool is_write_committed, bool is_gaussdb);
}