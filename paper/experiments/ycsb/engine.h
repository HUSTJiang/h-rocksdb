#pragma once
#include <cstddef>
#include <cstdint>
#include <string>

struct Engine;
Engine* open_engine(const std::string& path, bool create, int cache_mib, int restart);
void close_engine(Engine*);
void put_row(Engine*, const std::string& key, const std::string& row);
bool get_row(Engine*, const std::string& key, std::string& row);
void drain_engine(Engine*);
uint64_t sst_bytes(Engine*);
using Visitor = void (*)(void*, const char*, size_t, const char*, size_t);
void visit_rows(Engine*, void*, Visitor);
