---
displayed_sidebar: docs
hide_table_of_contents: true
description: "Alphabetical q - r"
products: [oss, enterprise, cloud, anywhere]
---

# 指标 q 到 r

## `query_cache_capacity`

- 描述：查询缓存的容量。

## `query_cache_hit_count`

- 单位：计数
- 描述：查询缓存命中次数。

## `query_cache_hit_ratio`

- 单位：-
- 描述：查询缓存命中率。

## `query_cache_lookup_count`

- 单位：计数
- 描述：查询缓存查找总次数。

## `query_cache_usage`

- 单位：字节
- 描述：当前查询缓存使用量。

## `query_cache_usage_ratio`

- 单位：-
- 描述：当前查询缓存使用率。

## `query_mem_bytes`

- 单位：字节
- 描述：查询使用的内存。

## `query_scan_bytes`

- 单位：字节
- 描述：扫描的总字节数。

## `query_scan_bytes_per_second`

- 单位：字节/秒
- 描述：每秒扫描字节数的估计速率。

## `query_scan_rows`

- 单位：计数
- 描述：扫描的总行数。

## `query_spill_trigger_total`

- 单位：计数
- 标签：`storage_type`
- 描述：按存储后端（`local`、`remote`）细分的、触发过至少一次落盘的 spillable 算子实例数量。每个算子实例首次执行 flush 回调时累加一次。

## `query_spill_bytes_write_total`

- 单位：字节
- 标签：`storage_type`
- 描述：按存储后端细分的、spillable 算子累计写入溢出存储的有效负载字节数。

## `query_spill_bytes_read_total`

- 单位：字节
- 标签：`storage_type`
- 描述：按存储后端细分的、恢复阶段从溢出存储累计读回的有效负载字节数。

## `query_spill_blocks_write_total`

- 单位：计数
- 标签：`storage_type`
- 描述：按存储后端细分的、为写入分配的溢出 block 数量。用于估算写路径的 IO 次数规模。

## `query_spill_blocks_read_total`

- 单位：计数
- 标签：`storage_type`
- 描述：按存储后端细分的、打开用于读取的溢出 block 数量。用于估算读路径的 IO 次数规模。

## `query_spill_write_io_duration_ns_total`

- 单位：纳秒
- 标签：`storage_type`
- 描述：按存储后端细分的、写侧溢出 IO（block append 与 flush）累计耗时。用于跟踪写盘性能。

## `query_spill_read_io_duration_ns_total`

- 单位：纳秒
- 标签：`storage_type`
- 描述：按存储后端细分的、恢复阶段读侧溢出 IO（block 读取）累计耗时。用于跟踪读盘性能。

## `ranger_audit_init_failed`

- 单位：-
- 类型：Gauge
- 描述：本 FE 初始化 Ranger 审计是否失败。`1` 表示鉴权仍正常工作，但在修正审计配置并重启之前，本 FE 不会写出任何 Ranger 审计事件，FE 日志中会写明失败的审计目的地；否则为 `0`。常见原因是配置了 FE 未打包的审计目的地：FE 只提供 `file` 和 `solr` 两种 Ranger 审计目的地。

## `readable_blocks_total (Deprecated)`

## `recycle_bin_database_num`

- 单位：个
- 描述：FE Catalog 回收站中当前保留的数据库数量。

## `recycle_bin_partition_num`

- 单位：个
- 描述：FE Catalog 回收站中当前保留的分区数量。

## `recycle_bin_table_num`

- 单位：个
- 描述：FE Catalog 回收站中当前保留的表数量。

## `replica_location_load_decisions`

- 单位：计数
- 描述：设置了 `prefer_replica_location` 的查询数，按 BE 负载对其 Location 的影响分类。标签 `decision`：`local`（最近的 Location 未过热）、`spill`（转移到更空闲的 Location）、`least_loaded`（所有 Location 均过热，转移到负载最低的 Location）、`hot_kept`（留在过热的 Location）、`no_signal`（没有最近的负载上报）。标签 `applied`：当 `replica_location_load_balance` 为 `false` 时为 `false`，此时查询保留原 Location，计数表示负载本会产生的影响。标签 `from` 和 `to`：查询原本的 Location 以及负载给出的 Location，以其 BE 的 Location 排序命名（没有匹配的 BE 时为 `none`）；超过 256 组标签后为 `other`。

## `replica_location_queries_first_tier`

- 单位：计数
- 描述：设置了 `prefer_replica_location` 且 BE 选在最近层级内的查询数。

## `replica_location_queries_later_tier`

- 单位：计数
- 描述：设置了 `prefer_replica_location` 且 BE 选在较远层级内的查询数，原因是最近的层级没有其任何 Tablet 的可用副本，或者需要在该层级之外读取的行数过多（`prefer_replica_location_split_max_rows`）。

## `replica_location_queries_split`

- 单位：计数
- 描述：设置了 `prefer_replica_location` 但有部分 Tablet 在所选层级之外读取的查询数，原因是所选层级没有这些 Tablet 的可用副本。

## `resource_group_bigquery_count`

- 单位：计数
- 描述：每个资源组中触发大查询限制的查询数量。这是一个瞬时值。

## `resource_group_concurrency_overflow_count`

- 单位：计数
- 描述：每个资源组中触发并发限制的查询数量。这是一个瞬时值。

## `resource_group_connector_scan_use_ratio (Deprecated)`

- 单位：-
- 描述：每个资源组使用的外部表扫描线程时间片占所有资源组使用总量的比例。这是两次指标检索之间时间间隔内的平均值。

## `resource_group_cpu_limit_ratio`

- 单位：-
- 描述：每个资源组的 CPU 核限制占所有资源组 CPU 核限制总量的比例。这是一个瞬时值。

## `resource_group_cpu_use_ratio (Deprecated)`

- 单位：-
- 描述：每个资源组使用的管道线程时间片占所有资源组使用总量的比例。这是两次指标检索之间时间间隔内的平均值。

## `resource_group_driver_queue_level_accu_time_ns`

- 单位：纳秒
- 描述：每个资源组的 Pipeline 执行队列中，各层级累计的执行时间除以该层级的系数。`level` 标签为层级（0–7），Driver 执行得越久，所在层级越高。执行线程从该值最小的非空层级取下一个 Driver。层级由空变为非空时，该值会被提高到不低于最近一次调度的层级的值。 为避免超出数值范围，所有层级和调度水位会在必要时减去同一个时间原点。此 Gauge 可在该调整时下降；累计就绪等待时间和调度次数计数器保持不变。

## `resource_group_driver_queue_level_schedule_count`

- 单位：计数
- 描述：每个资源组的 Pipeline 执行队列中，从各层级取出的 Driver 累计数量。该 Counter 包含仍在执行的旧版本资源组，并在其清理后保留最终累计值。在同一 BE/CN 进程内，更新、删除或以同名重建资源组时，累计值保持连续。

## `resource_group_driver_queue_level_wait_time_ns`

- 单位：纳秒
- 描述：每个资源组的 Pipeline 执行队列中，从各层级取出的 Driver 在就绪队列中累计等待的时间。与调度次数 Counter 一样，该指标包含仍在执行的旧版本资源组，并在同一 BE/CN 进程内更新、删除或以同名重建资源组时保留累计值。用它的增量除以 `resource_group_driver_queue_level_schedule_count` 的增量，即为该层级的平均等待时间。

## `resource_group_inuse_cpu_cores`

- 单位：计数
- 描述：每个资源组当前使用的 CPU 核的估计数量。这是两次指标检索之间时间间隔内的平均值。

## `resource_group_mem_inuse_bytes`

- 单位：字节
- 描述：每个资源组当前使用的内存，以字节为单位。这是一个瞬时值。

## `resource_group_mem_limit_bytes`

- 单位：字节
- 描述：每个资源组的内存限制，以字节为单位。这是一个瞬时值。

## `resource_group_running_queries`

- 单位：计数
- 描述：每个资源组中当前正在运行的查询数量。这是一个瞬时值。

## `resource_group_scan_use_ratio (Deprecated)`

- 单位：-
- 描述：每个资源组使用的内部表扫描线程时间片占所有资源组总使用量的比例。这是两次指标检索之间时间间隔内的平均值。

## `resource_group_total_queries`

- 单位：计数
- 描述：每个资源组中执行的查询总数，包括当前正在运行的查询。这是一个瞬时值。

## `result_block_queue_count`

- 单位：计数
- 描述：结果块队列中的结果数量。

## `result_buffer_block_count`

- 单位：计数
- 描述：结果缓冲区中的块数量。

## `routine_load_task_count`

- 单位：计数
- 描述：当前正在运行的Routine Load任务数量。

## `rowset_count_generated_and_in_use`

- 单位：计数
- 描述：当前正在使用的rowset ID数量。

## `rowset_metadata_mem_bytes`

- 单位：字节
- 描述：rowset元数据的总字节数。

## `running_base_compaction_task_num`

- 单位：计数
- 描述：正在运行的base compaction任务总数。

## `running_cumulative_compaction_task_num`

- 单位：计数
- 描述：正在运行的cumulative compaction任务总数。

## `running_update_compaction_task_num`

- 单位：计数
- 描述：当前正在运行的Primary Key表compaction任务总数。

