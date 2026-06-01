## 角度1_生产型随机混合读写
| Case | Topology | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| leveling | F4/L4 | 0 | 243610 | 31.622 | 49.963 | 69.062 | N/A | N/A | N/A | N/A | 299.94 | 103 | 2.91 | N/A |
| hash_no_filter | F4/L4 | 0 | 201262 | 38.826 | 72.230 | 93.475 | N/A | N/A | N/A | N/A | 562.60 | 392 | 1.44 | Hash-0:8,Hash-2:128,Bottom:256 |
| hash_32768(low)_filter | F4/L4 | 32768 | 232719 | 33.313 | 71.437 | 93.288 | 41.84 | 26.12 | 17.10 | 2.95 | 578.80 | 392 | 1.48 | Hash-0:8,Hash-2:128,Bottom:256 |
| hash_65536(medium)_filter | F4/L4 | 65536 | 266705 | 28.727 | 69.964 | 95.565 | 57.87 | 5.50 | 40.00 | 6.98 | 573.40 | 372 | 1.54 | Hash-0:4,Hash-1:48,Hash-2:64,Bottom:256 |
| hash_131072(high)_filter | F4/L4 | 131072 | 346708 | 21.933 | 52.929 | 78.322 | 62.64 | 0.19 | 76.00 | 13.05 | 582.40 | 388 | 1.50 | Hash-0:4,Hash-2:128,Bottom:256 |

### Hash 多层级状态
| Case | LogicalLevel | Partitions | Files | Avg/Part | Max/Part | Size(MB) | Compacting |
|---|---|---:|---:|---:|---:|---:|---:|
| hash_no_filter | Hash-0 | 4 | 8 | 2.0 | 2 | 13.6 | 0 |
| hash_no_filter | Hash-2 | 64 | 128 | 2.0 | 2 | 320.4 | 0 |
| hash_no_filter | Bottom | 256 | 256 | 1.0 | 1 | 228.6 | 0 |
| hash_32768(low)_filter | Hash-0 | 4 | 8 | 2.0 | 2 | 16.1 | 0 |
| hash_32768(low)_filter | Hash-2 | 64 | 128 | 2.0 | 2 | 334.1 | 0 |
| hash_32768(low)_filter | Bottom | 256 | 256 | 1.0 | 1 | 228.6 | 0 |
| hash_65536(medium)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 8.1 | 0 |
| hash_65536(medium)_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 161.2 | 0 |
| hash_65536(medium)_filter | Hash-2 | 64 | 64 | 1.0 | 1 | 174.2 | 0 |
| hash_65536(medium)_filter | Bottom | 256 | 256 | 1.0 | 1 | 229.9 | 0 |
| hash_131072(high)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 10.8 | 0 |
| hash_131072(high)_filter | Hash-2 | 64 | 128 | 2.0 | 2 | 342.9 | 0 |
| hash_131072(high)_filter | Bottom | 256 | 256 | 1.0 | 1 | 228.7 | 0 |

## 角度2_混合负载稳定性
| Case | Topology | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| leveling | F4/L4 | 0 | 166187 | 47.743 | 89.568 | 106.463 | N/A | N/A | N/A | N/A | 434.49 | 116 | 3.75 | N/A |
| hash_no_filter | F4/L4 | 0 | 197601 | 39.470 | 72.750 | 96.615 | N/A | N/A | N/A | N/A | 976.90 | 480 | 2.04 | Hash-1:32,Hash-2:192,Bottom:256 |
| hash_32768(low)_filter | F4/L4 | 32768 | 224957 | 35.263 | 75.503 | 103.602 | 38.26 | 29.33 | 17.00 | 2.11 | 805.80 | 412 | 1.96 | Hash-0:12,Hash-1:16,Hash-2:128,Bottom:256 |
| hash_65536(medium)_filter | F4/L4 | 65536 | 295873 | 25.412 | 73.581 | 102.361 | 53.09 | 7.57 | 42.00 | 11.00 | 381.70 | 260 | 1.47 | Hash-0:4,Bottom:256 |
| hash_131072(high)_filter | F4/L4 | 131072 | 649566 | 12.062 | 14.973 | 32.052 | 56.85 | 0.47 | 83.00 | 8.17 | 1016.40 | 484 | 2.10 | Hash-0:4,Hash-1:32,Hash-2:192,Bottom:256 |

### Hash 多层级状态
| Case | LogicalLevel | Partitions | Files | Avg/Part | Max/Part | Size(MB) | Compacting |
|---|---|---:|---:|---:|---:|---:|---:|
| hash_no_filter | Hash-1 | 16 | 32 | 2.0 | 2 | 99.4 | 0 |
| hash_no_filter | Hash-2 | 64 | 192 | 3.0 | 3 | 496.1 | 0 |
| hash_no_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_32768(low)_filter | Hash-0 | 4 | 12 | 3.0 | 3 | 31.8 | 0 |
| hash_32768(low)_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 51.6 | 0 |
| hash_32768(low)_filter | Hash-2 | 64 | 128 | 2.0 | 2 | 341.0 | 0 |
| hash_32768(low)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_65536(medium)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 0.3 | 0 |
| hash_65536(medium)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_131072(high)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 9.6 | 0 |
| hash_131072(high)_filter | Hash-1 | 16 | 32 | 2.0 | 2 | 107.0 | 0 |
| hash_131072(high)_filter | Hash-2 | 64 | 192 | 3.0 | 3 | 518.4 | 0 |
| hash_131072(high)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |

## 角度3_压实期性能保持
| Case | Topology | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| leveling | F4/L4 | 0 | 336180 | 21.600 | 33.162 | 44.205 | N/A | N/A | N/A | N/A | 425.71 | 113 | 3.77 | N/A |
| hash_no_filter | F4/L4 | 0 | 218842 | 30.024 | 47.099 | 50.877 | N/A | N/A | N/A | N/A | 497.30 | 296 | 1.68 | Hash-0:8,Hash-1:32,Bottom:256 |
| hash_32768(low)_filter | F4/L4 | 32768 | 955464 | 7.966 | 9.926 | 14.137 | 12.18 | 0.00 | 5.00 | 1.09 | 457.40 | 280 | 1.63 | Hash-0:8,Hash-1:16,Bottom:256 |
| hash_65536(medium)_filter | F4/L4 | 65536 | 958927 | 7.375 | 9.785 | 13.737 | 15.18 | 0.00 | 10.00 | 2.24 | 446.50 | 276 | 1.62 | Hash-0:4,Hash-1:16,Bottom:256 |
| hash_131072(high)_filter | F4/L4 | 131072 | 855196 | 7.612 | 9.842 | 14.417 | 6.49 | 0.00 | 64.00 | 16.78 | 381.40 | 256 | 1.49 | Bottom:256 |

### Hash 多层级状态
| Case | LogicalLevel | Partitions | Files | Avg/Part | Max/Part | Size(MB) | Compacting |
|---|---|---:|---:|---:|---:|---:|---:|
| hash_no_filter | Hash-0 | 4 | 8 | 2.0 | 2 | 16.9 | 0 |
| hash_no_filter | Hash-1 | 16 | 32 | 2.0 | 2 | 99.0 | 0 |
| hash_no_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_32768(low)_filter | Hash-0 | 4 | 8 | 2.0 | 2 | 25.3 | 0 |
| hash_32768(low)_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 50.7 | 0 |
| hash_32768(low)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_65536(medium)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 11.0 | 0 |
| hash_65536(medium)_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 54.1 | 0 |
| hash_65536(medium)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_131072(high)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |

## 角度4_重启恢复效率
| Case | Topology | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| leveling | F4/L4 | 0 | 499906 | 13.499 | 21.399 | 29.790 | N/A | N/A | N/A | N/A | 424.01 | 116 | 3.66 | N/A |
| hash_no_filter | F4/L4 | 0 | 360570 | 20.622 | 32.503 | 34.875 | N/A | N/A | N/A | N/A | 479.40 | 288 | 1.66 | Hash-1:32,Bottom:256 |
| hash_32768(low)_filter | F4/L4 | 32768 | 535901 | 13.834 | 21.257 | 28.085 | 6.42 | 28.55 | 4.00 | 0.94 | 426.90 | 272 | 1.57 | Hash-1:16,Bottom:256 |
| hash_65536(medium)_filter | F4/L4 | 65536 | 991920 | 7.207 | 9.728 | 13.252 | 8.16 | 0.00 | 2.00 | 0.48 | 415.40 | 268 | 1.55 | Hash-0:12,Bottom:256 |
| hash_131072(high)_filter | F4/L4 | 131072 | 1018633 | 7.234 | 9.726 | 12.580 | 15.77 | 0.00 | 20.00 | 4.48 | 446.90 | 276 | 1.62 | Hash-0:4,Hash-1:16,Bottom:256 |

### Hash 多层级状态
| Case | LogicalLevel | Partitions | Files | Avg/Part | Max/Part | Size(MB) | Compacting |
|---|---|---:|---:|---:|---:|---:|---:|
| hash_no_filter | Hash-1 | 16 | 32 | 2.0 | 2 | 98.0 | 0 |
| hash_no_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_32768(low)_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 45.5 | 0 |
| hash_32768(low)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_65536(medium)_filter | Hash-0 | 4 | 12 | 3.0 | 3 | 34.0 | 0 |
| hash_65536(medium)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_131072(high)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 12.5 | 0 |
| hash_131072(high)_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 53.0 | 0 |
| hash_131072(high)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
