#include <cstdlib>
#include <iostream>
#include <random>

// Reproduce the two Random64 draws per db_bench ReadRandom operation.
int main(int argc, char** argv) {
  if (argc != 6) return 2;
  const auto present = std::stoull(argv[1]);
  const auto domain = std::stoull(argv[2]);
  const auto reads = std::stoull(argv[3]);
  const int threads = std::stoi(argv[4]);
  const int seed = std::stoi(argv[5]);
  for (int tid = 0; tid < threads; ++tid) {
    std::mt19937_64 gen(seed + tid);
    unsigned long long hits = 0;
    for (unsigned long long i = 0; i < reads; ++i) {
      gen();  // SelectDBWithCfh
      hits += gen() % domain < present;
    }
    std::cout << hits << '\n';
  }
}
