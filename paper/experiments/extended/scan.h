#pragma once
struct Row {
  unsigned char key[32];
  unsigned char value[80];
};
// Return the number of consecutive key/value pairs, or -1 on failure.
int ordered_range(void* worker, const unsigned char* key, int n, Row* rows);
