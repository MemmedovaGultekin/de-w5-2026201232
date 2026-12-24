# Technical Decisions
- Selected spark.sql.shuffle.partitions=8 based on local benchmark results.
- Retained salted 2-stage aggregation findings (10.10s due to extra shuffle overhead).
