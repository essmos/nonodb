# T26 durability and limits drills

Generated: 2026-12-12T19:31:02Z  
Daemon: `/home/docker/nono-ts-general/target/debug/nonodb-daemon`  
Daemon SHA-256: `8539e53523c5c29fd0404324e4aa1fbb6cdbecea6d66f28b3706f8a9930ef5cf`

| Drill | Status | Measured |
|---|---|---|
| kill9 | PASS | `{"acked_before_kill":200,"catalog":{"catalog_version":1,"expected_shards":10,"health_state":"ok","repair_required":false,"shard_count":10,"sharded":true,"shards_missing":0,"shards_open":10},"count_after_reopen":200,"daemon_exit_code":-9,"map_info_shard_rows":10,"missing_after_reopen":0,"present_after_reopen":200,"shard_dirs_on_disk":10,"writer_error":"connection: Server disconnected without sending a response.","writer_exit_code":0,"writer_killed_by_parent":false}` |
| budget | PASS | `{"acked_writes_before_full":2400,"batch_error":{"code":"partial_commit","details":{"catalog_version":1,"committed_shards":[0,1,6,7],"failed_shards":[{"code":"storage_full","message":"storage full in `docs` shard 2 (map_full: this shard's LMDB map_size was reached; grow it with resize_map): map_size 4194304 bytes, used 4190208 bytes","shard":2},{"code":"storage_full","message":"storage full in `docs` shard 3 (map_full: this shard's LMDB map_size was reached; grow it with resize_map): map_size 4194304 bytes, used 4190208 bytes","shard":3},{"code":"storage_full","message":"storage full in `docs` shard 4 (map_full: this shard's LMDB map_size was reached; grow it with resize_map): map_size 4194304 bytes, used 4190208 bytes","shard":4},{"code":"storage_full","message":"storage full in `docs` shard 5 (map_full: this shard's LMDB map_size was reached; grow it with resize_map): map_size 419430...` |
| shutdown | PASS | `{"acked_before_shutdown":201,"catalog":{"catalog_version":1,"expected_shards":10,"health_state":"ok","repair_required":false,"shard_count":10,"sharded":true,"shards_missing":0,"shards_open":10},"count_after_reopen":201,"drain_timeout_seconds":30,"log_timed_out":false,"log_writer_drained":true,"map_info_shard_rows":10,"missing_after_reopen":0,"present_after_reopen":201,"shutdown_elapsed_seconds":0.114,"shutdown_exit_code":0,"writer_error":"connection: [Errno 2] No such file or directory","writer_exit_code":0,"writer_killed_by_parent":false}` |
| body_limit | PASS | `{"accepted_http_status":200,"accepted_inserted":8,"accepted_ok":true,"accepted_request_bytes":4194304,"count_after_accepted":8,"count_after_rejected":8,"rejected_body":"Failed to buffer the request body: length limit exceeded","rejected_http_status":413,"rejected_request_bytes":4194305}` |
| rss | PASS | `{"backfill_exit_code":0,"baseline_before_32_shards_kib":43528,"baseline_no_shards_kib":43312,"documents_10_shards":10000,"documents_32_shards":8000,"method":"VmRSS from /proc/<pid>/status, KiB","open_10_shards_after_full_scan_kib":115504,"open_10_shards_idle_kib":103092,"open_32_shards_backfill_peak_kib":88912,"open_32_shards_idle_kib":84716,"scan_rows":10000}` |

## Notes

- temporary fixture root: /tmp/nonodb-t26-exkpt6do
