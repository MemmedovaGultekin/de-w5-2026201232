# Week 5 PySpark Report (de-w5-2026201232)
- Rows: 5,346,264 (4 partitions)
- Bad fares: 10,615
- Payment variants: CARD (1,337,854), card (1,337,051), app (1,336,211), cash (1,335,148)
- Skew: HOT_ZONE=21 (1,993,636 rows, 37.36%)
- Benchmarks: broadcast join 76.12s, no-broadcast join 38.25s, skew groupBy 4.10s, salted 2-stage 10.10s
- Shuffle tuning: p=200 (23.46s uncached / 8.79s cached) vs p=8 (1.98s uncached / 1.62s cached)
