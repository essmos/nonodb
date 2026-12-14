import type { ShardedInfo, ShardInfo } from './api.ts';

export type ShardTotals = {
  rows: number;
  buckets: number;
  data_bytes: number;
  id_bytes: number;
  open_bytes: number;
  sealed_bytes: number;
};

export type ShardSummary = {
  /** True when the daemon returned per-shard rows, not only collection totals. */
  has_shard_stats: boolean;
  shard_count: number;
  totals: ShardTotals;
  max_rows: number;
  avg_rows: number;
  failed_shards: number;
  /** Any failed shard, or shard metadata that is not uniform across shards. */
  inconsistent: boolean;
};

const EMPTY_TOTALS: ShardTotals = {
  rows: 0,
  buckets: 0,
  data_bytes: 0,
  id_bytes: 0,
  open_bytes: 0,
  sealed_bytes: 0,
};

function sum(shards: ShardInfo[], field: keyof ShardTotals): number {
  return shards.reduce((total, shard) => total + shard[field], 0);
}

/**
 * Collapse a parsed sharding block into the numbers the Shards panel renders.
 *
 * The daemon's documented `shard_stats` op returns real `shard_list` rows (one
 * per shard); when the caller merges those rows into `info`, they are the
 * authority for totals, skew and failed shards. Without them the
 * collection-level stats are used and `has_shard_stats` is false, so the panel
 * keeps the explicit "did not return per-shard statistics" notice instead of
 * rendering fake zeros.
 */
export function summarizeShards(info: ShardedInfo): ShardSummary {
  const shards = info.shard_list;
  const hasShardStats = shards.length > 0;
  const totals: ShardTotals = hasShardStats
    ? {
        rows: sum(shards, 'rows'),
        buckets: sum(shards, 'buckets'),
        data_bytes: sum(shards, 'data_bytes'),
        id_bytes: sum(shards, 'id_bytes'),
        open_bytes: sum(shards, 'open_bytes'),
        sealed_bytes: sum(shards, 'sealed_bytes'),
      }
    : { ...EMPTY_TOTALS, ...info.stats };
  const maxRows = hasShardStats ? Math.max(...shards.map((shard) => shard.rows)) : totals.rows;
  const avgRows = hasShardStats ? totals.rows / shards.length : 0;
  const failed =
    info.health?.shards_failed ?? shards.filter((shard) => shard.state === 'failed').length;
  return {
    has_shard_stats: hasShardStats,
    shard_count: info.shards,
    totals,
    max_rows: maxRows,
    avg_rows: avgRows,
    failed_shards: failed,
    inconsistent:
      !info.consistency.uniform_settings || !info.consistency.uniform_events || failed > 0,
  };
}
