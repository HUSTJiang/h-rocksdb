## 角度1_生产型随机混合读写
| Case | Topology | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| leveling | F4/L4 | 0 | 323908 | 23.476 | 33.313 | 47.052 | N/A | N/A | N/A | N/A | 47.49 | 23 | 2.06 | N/A |
| hash_no_filter | F4/L4 | 0 | 324227 | 23.110 | 37.184 | 49.277 | N/A | N/A | N/A | N/A | 171.20 | 408 | 0.42 | Hash-0:8,Hash-1:16,Hash-2:128,Bottom:256 |
| hash_32768(low)_filter | F4/L4 | 32768 | 461411 | 16.223 | 18.859 | 38.383 | 93.63 | 13.44 | 20.00 | 12.03 | 166.30 | 404 | 0.41 | Hash-0:4,Hash-1:16,Hash-2:128,Bottom:256 |
| hash_65536(medium)_filter | F4/L4 | 65536 | 479066 | 15.798 | 14.493 | 26.269 | 98.61 | 0.00 | 40.00 | 24.39 | 164.00 | 404 | 0.41 | Hash-0:4,Hash-1:16,Hash-2:128,Bottom:256 |
| hash_131072(high)_filter | F4/L4 | 131072 | 478540 | 15.650 | 14.492 | 27.002 | 98.40 | 0.00 | 80.00 | 47.28 | 169.20 | 404 | 0.42 | Hash-0:4,Hash-1:16,Hash-2:128,Bottom:256 |

### Hash 多层级状态
| Case | LogicalLevel | Partitions | Files | Avg/Part | Max/Part | Size(MB) | Compacting |
|---|---|---:|---:|---:|---:|---:|---:|
| hash_no_filter | Hash-0 | 4 | 8 | 2.0 | 2 | 19.7 | 0 |
| hash_no_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 31.3 | 0 |
| hash_no_filter | Hash-2 | 64 | 128 | 2.0 | 2 | 89.9 | 0 |
| hash_no_filter | Bottom | 256 | 256 | 1.0 | 1 | 30.3 | 0 |
| hash_32768(low)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 6.8 | 0 |
| hash_32768(low)_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 33.0 | 0 |
| hash_32768(low)_filter | Hash-2 | 64 | 128 | 2.0 | 2 | 95.3 | 0 |
| hash_32768(low)_filter | Bottom | 256 | 256 | 1.0 | 1 | 31.2 | 0 |
| hash_65536(medium)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 5.1 | 0 |
| hash_65536(medium)_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 33.1 | 0 |
| hash_65536(medium)_filter | Hash-2 | 64 | 128 | 2.0 | 2 | 95.6 | 0 |
| hash_65536(medium)_filter | Bottom | 256 | 256 | 1.0 | 1 | 30.2 | 0 |
| hash_131072(high)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 10.0 | 0 |
| hash_131072(high)_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 33.4 | 0 |
| hash_131072(high)_filter | Hash-2 | 64 | 128 | 2.0 | 2 | 95.5 | 0 |
| hash_131072(high)_filter | Bottom | 256 | 256 | 1.0 | 1 | 30.3 | 0 |

## 角度2_混合负载稳定性
| Case | Topology | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| leveling | F4/L4 | 0 | 401415 | 17.153 | 32.739 | 45.952 | N/A | N/A | N/A | N/A | 385.58 | 114 | 3.38 | N/A |
| hash_no_filter | F4/L4 | 0 | 474576 | 15.887 | 33.842 | 48.569 | N/A | N/A | N/A | N/A | 532.20 | 408 | 1.30 | Hash-0:8,Hash-1:16,Hash-2:128,Bottom:256 |
| hash_32768(low)_filter | F4/L4 | 32768 | 769150 | 9.550 | 21.009 | 42.424 | 84.31 | 10.83 | 21.00 | 4.20 | 499.50 | 304 | 1.64 | Hash-0:16,Hash-1:32,Bottom:256 |
| hash_65536(medium)_filter | F4/L4 | 65536 | 880254 | 8.324 | 13.367 | 16.260 | 94.92 | 0.00 | 42.00 | 9.80 | 428.40 | 276 | 1.55 | Hash-0:4,Hash-1:16,Bottom:256 |
| hash_131072(high)_filter | F4/L4 | 131072 | 875247 | 8.531 | 13.602 | 17.454 | 95.73 | 0.00 | 84.00 | 18.53 | 453.40 | 284 | 1.60 | Hash-0:12,Hash-1:16,Bottom:256 |

### Hash 多层级状态
| Case | LogicalLevel | Partitions | Files | Avg/Part | Max/Part | Size(MB) | Compacting |
|---|---|---:|---:|---:|---:|---:|---:|
| hash_no_filter | Hash-0 | 4 | 8 | 2.0 | 2 | 23.7 | 0 |
| hash_no_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 32.5 | 0 |
| hash_no_filter | Hash-2 | 64 | 128 | 2.0 | 2 | 94.6 | 0 |
| hash_no_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_32768(low)_filter | Hash-0 | 4 | 16 | 4.0 | 4 | 50.3 | 4 |
| hash_32768(low)_filter | Hash-1 | 16 | 32 | 2.0 | 2 | 67.8 | 0 |
| hash_32768(low)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_65536(medium)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 12.6 | 0 |
| hash_65536(medium)_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 34.4 | 0 |
| hash_65536(medium)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_131072(high)_filter | Hash-0 | 4 | 12 | 3.0 | 3 | 37.6 | 0 |
| hash_131072(high)_filter | Hash-1 | 16 | 16 | 1.0 | 1 | 34.4 | 0 |
| hash_131072(high)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |

## 角度3_压实期性能保持
| Case | Topology | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| leveling | F4/L4 | 0 | 537232 | 13.663 | 21.813 | 31.372 | N/A | N/A | N/A | N/A | 348.78 | 98 | 3.56 | N/A |
| hash_no_filter | F4/L4 | 0 | 256283 | 29.052 | 48.021 | 50.598 | N/A | N/A | N/A | N/A | 381.80 | 116 | 3.29 | Hash-0:4,Hash-1:48,Hash-2:64 |
| hash_32768(low)_filter | F4/L4 | 32768 | 419956 | 17.338 | 43.118 | 49.645 | 35.05 | 10.06 | 20.30 | 5.21 | 389.80 | 116 | 3.36 | Hash-0:4,Hash-1:48,Hash-2:64 |
| hash_65536(medium)_filter | F4/L4 | 65536 | 978116 | 7.598 | 16.085 | 31.547 | 69.66 | 1.74 | 40.00 | 10.06 | 397.70 | 112 | 3.55 | Hash-1:48,Hash-2:64 |
| hash_131072(high)_filter | F4/L4 | 131072 | 1005809 | 7.533 | 9.932 | 14.054 | 91.22 | 0.00 | 80.00 | 19.88 | 402.50 | 112 | 3.59 | Hash-1:48,Hash-2:64 |

### Hash 多层级状态
| Case | LogicalLevel | Partitions | Files | Avg/Part | Max/Part | Size(MB) | Compacting |
|---|---|---:|---:|---:|---:|---:|---:|
| hash_no_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 1.4 | 0 |
| hash_no_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 161.6 | 0 |
| hash_no_filter | Hash-2 | 64 | 64 | 1.0 | 1 | 218.8 | 0 |
| hash_32768(low)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 1.3 | 0 |
| hash_32768(low)_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 165.9 | 0 |
| hash_32768(low)_filter | Hash-2 | 64 | 64 | 1.0 | 1 | 222.6 | 0 |
| hash_65536(medium)_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 168.3 | 0 |
| hash_65536(medium)_filter | Hash-2 | 64 | 64 | 1.0 | 1 | 229.4 | 0 |
| hash_131072(high)_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 171.7 | 0 |
| hash_131072(high)_filter | Hash-2 | 64 | 64 | 1.0 | 1 | 230.8 | 0 |

## 角度4_重启恢复效率
| Case | Topology | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| leveling | F4/L4 | 0 | 405921 | 17.593 | 30.395 | 33.550 | N/A | N/A | N/A | N/A | 348.79 | 101 | 3.45 | N/A |
| hash_no_filter | F4/L4 | 0 | 312302 | 23.178 | 33.935 | 47.735 | N/A | N/A | N/A | N/A | 381.70 | 112 | 3.41 | Hash-1:48,Hash-2:64 |
| hash_32768(low)_filter | F4/L4 | 32768 | 428131 | 17.036 | 33.231 | 45.484 | 33.92 | 16.45 | 20.00 | 5.13 | 389.50 | 112 | 3.48 | Hash-1:48,Hash-2:64 |
| hash_65536(medium)_filter | F4/L4 | 65536 | 1299047 | 5.719 | 9.744 | 12.848 | 68.88 | 0.00 | 42.00 | 10.57 | 397.50 | 116 | 3.43 | Hash-0:4,Hash-1:48,Hash-2:64 |
| hash_131072(high)_filter | F4/L4 | 131072 | 977765 | 7.150 | 9.852 | 17.012 | 92.18 | 0.00 | 84.00 | 20.85 | 402.80 | 116 | 3.47 | Hash-0:4,Hash-1:48,Hash-2:64 |

### Hash 多层级状态
| Case | LogicalLevel | Partitions | Files | Avg/Part | Max/Part | Size(MB) | Compacting |
|---|---|---:|---:|---:|---:|---:|---:|
| hash_no_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 163.8 | 0 |
| hash_no_filter | Hash-2 | 64 | 64 | 1.0 | 1 | 217.9 | 0 |
| hash_32768(low)_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 165.8 | 0 |
| hash_32768(low)_filter | Hash-2 | 64 | 64 | 1.0 | 1 | 223.7 | 0 |
| hash_65536(medium)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 2.9 | 0 |
| hash_65536(medium)_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 165.9 | 0 |
| hash_65536(medium)_filter | Hash-2 | 64 | 64 | 1.0 | 1 | 228.7 | 0 |
| hash_131072(high)_filter | Hash-0 | 4 | 4 | 1.0 | 1 | 0.3 | 0 |
| hash_131072(high)_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 171.9 | 0 |
| hash_131072(high)_filter | Hash-2 | 64 | 64 | 1.0 | 1 | 230.6 | 0 |

## 角度5_更新压测吞吐
| Case | Topology | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| leveling | F4/L4 | 0 | 213545 | 36.468 | 40.347 | 49.512 | N/A | N/A | N/A | N/A | 388.24 | 121 | 3.21 | N/A |
| hash_no_filter | F4/L4 | 0 | 223191 | 33.859 | 42.827 | 50.990 | N/A | N/A | N/A | N/A | 655.20 | 508 | 1.29 | Hash-0:12,Hash-1:48,Hash-2:192,Bottom:256 |
| hash_32768(low)_filter | F4/L4 | 32768 | 276248 | 28.186 | 21.877 | 45.934 | 91.49 | 15.98 | 21.00 | 3.15 | 666.40 | 508 | 1.31 | Hash-0:12,Hash-1:48,Hash-2:192,Bottom:256 |
| hash_65536(medium)_filter | F4/L4 | 65536 | 293101 | 26.765 | 14.668 | 19.335 | 96.73 | 0.00 | 42.00 | 6.36 | 660.10 | 504 | 1.31 | Hash-0:8,Hash-1:48,Hash-2:192,Bottom:256 |
| hash_131072(high)_filter | F4/L4 | 131072 | 291606 | 26.713 | 14.579 | 18.962 | 96.59 | 0.00 | 84.00 | 12.73 | 659.90 | 504 | 1.31 | Hash-0:8,Hash-1:48,Hash-2:192,Bottom:256 |

### Hash 多层级状态
| Case | LogicalLevel | Partitions | Files | Avg/Part | Max/Part | Size(MB) | Compacting |
|---|---|---:|---:|---:|---:|---:|---:|
| hash_no_filter | Hash-0 | 4 | 12 | 3.0 | 3 | 36.0 | 0 |
| hash_no_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 96.1 | 0 |
| hash_no_filter | Hash-2 | 64 | 192 | 3.0 | 3 | 141.7 | 0 |
| hash_no_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_32768(low)_filter | Hash-0 | 4 | 12 | 3.0 | 3 | 36.3 | 0 |
| hash_32768(low)_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 99.8 | 0 |
| hash_32768(low)_filter | Hash-2 | 64 | 192 | 3.0 | 3 | 148.9 | 0 |
| hash_32768(low)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_65536(medium)_filter | Hash-0 | 4 | 8 | 2.0 | 2 | 25.4 | 0 |
| hash_65536(medium)_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 103.1 | 0 |
| hash_65536(medium)_filter | Hash-2 | 64 | 192 | 3.0 | 3 | 150.2 | 0 |
| hash_65536(medium)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
| hash_131072(high)_filter | Hash-0 | 4 | 8 | 2.0 | 2 | 25.4 | 0 |
| hash_131072(high)_filter | Hash-1 | 16 | 48 | 3.0 | 3 | 102.8 | 0 |
| hash_131072(high)_filter | Hash-2 | 64 | 192 | 3.0 | 3 | 150.3 | 0 |
| hash_131072(high)_filter | Bottom | 256 | 256 | 1.0 | 1 | 381.4 | 0 |
