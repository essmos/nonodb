import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { exec, errorText, metrics, type Connection } from './api';

type Retention = {
  max_events?: number | null;
  max_age_ms?: number | null;
  min_seq_keep?: number | null;
  max_bytes?: number | null;
};

type Lease = {
  lease_id?: string | null;
  member?: string | null;
  from_seq: number;
  to_seq: number;
  events: number;
  status: 'leased' | 'available' | 'done';
  attempts: number;
  max_attempts: number;
  expires_at: number;
  expired: boolean;
  retried: boolean;
  error?: string | null;
};

type GroupInfo = {
  group: string;
  committed_seq: number;
  next_seq: number;
  head_seq: number;
  lag: number;
  inflight: number;
  dead: number;
  dead_ranges?: number;
  redeliveries?: number;
  truncations?: number;
  max_attempts: number;
  paused?: boolean;
  truncated_below?: number | null;
  updated_at?: number;
  expired_leases?: number;
  leases?: Lease[];
  leases_total?: number;
  leases_truncated?: boolean;
};

type StreamStats = {
  stream: string;
  coll: string;
  head_seq: number;
  retention: Retention;
  groups: GroupInfo[];
};

type Finding = {
  code: string;
  severity: 'info' | 'warn' | 'critical';
  message: string;
  value?: unknown;
};

type HealthGroup = {
  stream: string;
  coll: string;
  group: string;
  committed_seq: number;
  head_seq: number;
  lag: number;
  inflight: number;
  dead: number;
  dead_ranges: number;
  max_attempts: number;
  paused: boolean;
  redeliveries: number;
  truncations: number;
  truncated_below?: number | null;
  seconds_since_commit: number;
  expired_leases: number;
  state: 'ok' | 'warn' | 'critical';
  findings: Finding[];
  rates?: {
    window_ms: number;
    lag_per_s: number;
    dead_per_s: number;
    redeliveries_per_s: number;
  };
};

type HealthStream = {
  stream: string;
  coll: string;
  head_seq: number;
  retention: Retention;
  summary: { ok: number; warn: number; critical: number };
  groups: HealthGroup[];
};

type HealthResponse = {
  streams: HealthStream[];
  thresholds: Record<string, number>;
  sampled_at: number;
};

type DeadLetter = {
  _id: string;
  stream: string;
  group: string;
  from_seq: number;
  to_seq: number;
  attempts: number;
  max_attempts: number;
  error?: string | null;
  updated_at?: number;
};

type DeadPage = {
  dead: DeadLetter[];
  total: number;
  limit?: number | null;
  offset?: number | null;
};

const REFRESH_CHOICES = [
  { value: 0, label: 'off' },
  { value: 2000, label: '2 s' },
  { value: 5000, label: '5 s' },
  { value: 15000, label: '15 s' },
];

const DEAD_PAGE = 50;
/// How many polls are kept per group for the trend lines (10 minutes at 5 s).
const HISTORY_LEN = 120;

type Sample = {
  t: number;
  lag: number;
  inflight: number;
  dead: number;
  redeliveries: number;
};

function Sparkline({
  values,
  color,
  width = 140,
  height = 30,
}: {
  values: number[];
  color: string;
  width?: number;
  height?: number;
}) {
  if (values.length < 2) {
    return (
      <span className="muted small" title="Two polls are needed before a trend exists">
        —
      </span>
    );
  }
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = max - min || 1;
  const step = width / (values.length - 1);
  const points = values.map((value, index) => {
    const x = index * step;
    const y = height - ((value - min) / span) * (height - 4) - 2;
    return `${x.toFixed(2)},${y.toFixed(2)}`;
  });
  const area = `0,${height} ${points.join(' ')} ${width},${height}`;
  return (
    <svg
      className="sparkline"
      width={width}
      height={height}
      viewBox={`0 0 ${width} ${height}`}
      role="img"
      aria-label={`trend from ${values[0]} to ${values[values.length - 1]}`}
    >
      <polygon points={area} fill={color} opacity={0.14} />
      <polyline points={points.join(' ')} fill="none" stroke={color} strokeWidth={1.6} />
    </svg>
  );
}

function sparkSummary(values: number[]) {
  if (values.length < 2) return 'no trend yet';
  const first = values[0];
  const last = values[values.length - 1];
  const delta = last - first;
  const sign = delta > 0 ? '+' : '';
  return `${first} → ${last} (${sign}${delta})`;
}

function retentionText(retention: Retention) {
  const parts = [
    retention.max_events ? `max_events=${retention.max_events}` : '',
    retention.max_age_ms ? `max_age_ms=${retention.max_age_ms}` : '',
    retention.min_seq_keep ? `min_seq_keep=${retention.min_seq_keep}` : '',
    retention.max_bytes ? `max_bytes=${retention.max_bytes} (not enforced)` : '',
  ].filter(Boolean);
  return parts.length ? parts.join(' ') : 'no retention';
}

function inputValue(value: number | null | undefined) {
  return value === null || value === undefined ? '' : String(value);
}

function retentionFromForm(values: {
  max_events: string;
  max_age_ms: string;
  min_seq_keep: string;
}): Retention {
  const retention: Retention = {};
  if (values.max_events.trim()) retention.max_events = Number(values.max_events);
  if (values.max_age_ms.trim()) retention.max_age_ms = Number(values.max_age_ms);
  if (values.min_seq_keep.trim()) retention.min_seq_keep = Number(values.min_seq_keep);
  return retention;
}

function ageText(expiresAt: number, now: number) {
  const delta = expiresAt - now;
  const seconds = Math.round(Math.abs(delta) / 1000);
  return delta >= 0 ? `${seconds}s left` : `expired ${seconds}s ago`;
}

function download(name: string, mime: string, text: string) {
  const blob = new Blob([text], { type: mime });
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement('a');
  anchor.href = url;
  anchor.download = name;
  anchor.click();
  URL.revokeObjectURL(url);
}

function deadCsv(letters: DeadLetter[]) {
  const header = ['stream', 'group', 'from_seq', 'to_seq', 'attempts', 'max_attempts', 'error'];
  const rows = letters.map((letter) =>
    [
      letter.stream,
      letter.group,
      letter.from_seq,
      letter.to_seq,
      letter.attempts,
      letter.max_attempts,
      (letter.error ?? '').replace(/"/g, '""'),
    ]
      .map((cell) => `"${String(cell)}"`)
      .join(','),
  );
  return [header.join(','), ...rows].join('\n');
}

export default function StreamsPage({
  connection,
  onOpenRange,
}: {
  connection: Connection;
  onOpenRange?: (coll: string, from: number, to: number) => void;
}) {
  const [stats, setStats] = useState<StreamStats[]>([]);
  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [dead, setDead] = useState<DeadPage>({ dead: [], total: 0 });
  const [error, setError] = useState('');
  const [notice, setNotice] = useState('');
  const [busy, setBusy] = useState(false);
  const [refreshMs, setRefreshMs] = useState(5000);
  const [lastUpdated, setLastUpdated] = useState<number | null>(null);
  const [pollingPaused, setPollingPaused] = useState(false);
  const [search, setSearch] = useState('');
  const [selectedStream, setSelectedStream] = useState('');
  const [selectedGroup, setSelectedGroup] = useState('');
  const [deadGroup, setDeadGroup] = useState('');
  const [deadOffset, setDeadOffset] = useState(0);
  const [deadSort, setDeadSort] = useState<'range' | 'attempts'>('range');
  const [changed, setChanged] = useState<Set<string>>(new Set());
  const [streamForm, setStreamForm] = useState({
    coll: '',
    max_events: '',
    max_age_ms: '',
    min_seq_keep: '',
  });
  const [editingRetention, setEditingRetention] = useState(false);
  const [groupForm, setGroupForm] = useState({
    coll: '',
    group: '',
    start: 'latest',
    max_attempts: '5',
  });
  const [attemptsDraft, setAttemptsDraft] = useState('');
  const [seekTarget, setSeekTarget] = useState('earliest');
  const [history, setHistory] = useState<Map<string, Sample[]>>(new Map());
  const [metricsSnapshot, setMetricsSnapshot] = useState<Record<string, unknown> | null>(null);
  const [metricsError, setMetricsError] = useState('');
  const [preview, setPreview] = useState<{ seq: string; text: string; error: string }>({
    seq: '',
    text: '',
    error: '',
  });
  const previous = useRef<Map<string, string>>(new Map());
  const historyRef = useRef<Map<string, Sample[]>>(new Map());
  const flashTimer = useRef<number | null>(null);

  const load = useCallback(
    async (options?: { silent?: boolean }) => {
      if (!options?.silent) setError('');
      try {
        const [statsOut, healthOut] = await Promise.all([
          exec<{ streams: StreamStats[] }>(connection, { op: 'stream_stats' }),
          exec<HealthResponse>(connection, { op: 'stream_health' }),
        ]);
        const streams = statsOut.streams ?? [];
        setStats(streams);
        setHealth(healthOut);
        setLastUpdated(Date.now());

        // Trends live only in this tab: the server reports state, not history, so
        // the console keeps the last few minutes of polls to make growth visible.
        const at = Date.now();
        for (const stream of streams) {
          for (const group of stream.groups ?? []) {
            const key = `${stream.stream}:${group.group}`;
            const series = historyRef.current.get(key) ?? [];
            series.push({
              t: at,
              lag: group.lag,
              inflight: group.inflight,
              dead: group.dead,
              redeliveries: group.redeliveries ?? 0,
            });
            if (series.length > HISTORY_LEN) series.splice(0, series.length - HISTORY_LEN);
            historyRef.current.set(key, series);
          }
        }
        setHistory(new Map(historyRef.current));

        // Stream counters for the metrics panel. A principal without the
        // Prometheus scope gets a hint instead of a red error box.
        try {
          const snapshot = await metrics(connection);
          setMetricsSnapshot(snapshot);
          setMetricsError('');
        } catch (err) {
          setMetricsError(errorText(err));
          setMetricsSnapshot(null);
        }

        // Rows whose numbers moved since the last poll are highlighted for a
        // moment, so a 5 s refresh does not look like a static page.
        const next = new Map<string, string>();
        const moved = new Set<string>();
        for (const stream of streams) {
          for (const group of stream.groups ?? []) {
            const key = `${stream.stream}:${group.group}`;
            const fingerprint = [
              group.committed_seq,
              group.lag,
              group.inflight,
              group.dead,
              group.redeliveries,
              group.paused ? 1 : 0,
            ].join('/');
            next.set(key, fingerprint);
            const before = previous.current.get(key);
            if (before !== undefined && before !== fingerprint) moved.add(key);
          }
        }
        previous.current = next;
        if (moved.size) {
          setChanged(moved);
          if (flashTimer.current) window.clearTimeout(flashTimer.current);
          flashTimer.current = window.setTimeout(() => setChanged(new Set()), 1600);
        }

        setSelectedStream((current) => {
          if (current && streams.some((stream) => stream.stream === current)) return current;
          return streams[0]?.stream ?? '';
        });
      } catch (err) {
        setError(errorText(err));
      }
    },
    [connection],
  );

  const loadDead = useCallback(
    async (offset = 0) => {
      if (!selectedStream) {
        setDead({ dead: [], total: 0 });
        return;
      }
      try {
        const page = await exec<DeadPage>(connection, {
          op: 'stream_dead',
          coll: selectedStream,
          group: deadGroup || undefined,
          limit: DEAD_PAGE,
          offset,
        });
        setDead(page);
        setDeadOffset(offset);
      } catch (err) {
        setError(errorText(err));
      }
    },
    [connection, deadGroup, selectedStream],
  );

  useEffect(() => {
    void load();
  }, [load]);

  useEffect(() => {
    void loadDead(0);
  }, [loadDead]);

  useEffect(() => {
    if (refreshMs === 0 || pollingPaused) return;
    const timer = window.setInterval(() => {
      void load({ silent: true });
      void loadDead(deadOffset);
    }, refreshMs);
    return () => window.clearInterval(timer);
  }, [refreshMs, pollingPaused, load, loadDead, deadOffset]);

  useEffect(() => {
    return () => {
      if (flashTimer.current) window.clearTimeout(flashTimer.current);
    };
  }, []);

  const selectedStats = useMemo(
    () => stats.find((stream) => stream.stream === selectedStream) ?? null,
    [stats, selectedStream],
  );

  const healthFor = useCallback(
    (stream: string, group: string): HealthGroup | undefined =>
      health?.streams
        .find((entry) => entry.stream === stream)
        ?.groups.find((entry) => entry.group === group),
    [health],
  );

  const groups = useMemo(
    () =>
      stats.flatMap((stream) =>
        (stream.groups ?? []).map((group) => ({
          stream,
          group,
          health: healthFor(stream.stream, group.group),
        })),
      ),
    [stats, healthFor],
  );

  const filtered = useMemo(() => {
    const needle = search.trim().toLowerCase();
    if (!needle) return groups;
    return groups.filter(({ stream, group }) =>
      `${stream.stream} ${stream.coll} ${group.group}`.toLowerCase().includes(needle),
    );
  }, [groups, search]);

  const totals = useMemo(
    () =>
      groups.reduce(
        (acc, { group, health: verdict }) => ({
          lag: acc.lag + group.lag,
          inflight: acc.inflight + group.inflight,
          dead: acc.dead + group.dead,
          paused: acc.paused + (group.paused ? 1 : 0),
          critical: acc.critical + (verdict?.state === 'critical' ? 1 : 0),
          warn: acc.warn + (verdict?.state === 'warn' ? 1 : 0),
        }),
        { lag: 0, inflight: 0, dead: 0, paused: 0, critical: 0, warn: 0 },
      ),
    [groups],
  );

  const selectedLeases = useMemo(() => {
    const group = selectedStats?.groups.find((entry) => entry.group === selectedGroup);
    return group?.leases ?? [];
  }, [selectedStats, selectedGroup]);

  const run = async (label: string, action: () => Promise<string | void>) => {
    setBusy(true);
    setError('');
    setNotice('');
    try {
      const message = await action();
      setNotice(message ?? label);
      await load({ silent: true });
      await loadDead(deadOffset);
    } catch (err) {
      setError(errorText(err));
    } finally {
      setBusy(false);
    }
  };

  const createStream = () =>
    run('Stream created.', async () => {
      const coll = streamForm.coll.trim();
      if (!coll) throw new Error('Collection is required.');
      await exec(connection, {
        op: 'create_stream',
        coll,
        retention: retentionFromForm(streamForm),
      });
      setStreamForm({ coll: '', max_events: '', max_age_ms: '', min_seq_keep: '' });
      return `Stream created on ${coll}.`;
    });

  const saveRetention = (stream: StreamStats) =>
    run('Retention saved.', async () => {
      const retention = retentionFromForm({
        max_events: streamForm.max_events,
        max_age_ms: streamForm.max_age_ms,
        min_seq_keep: streamForm.min_seq_keep,
      });
      await exec(connection, { op: 'create_stream', coll: stream.stream, retention });
      setEditingRetention(false);
      return `Retention on ${stream.stream}: ${retentionText(retention)}.`;
    });

  const startEditing = (stream: StreamStats) => {
    setEditingRetention(true);
    setStreamForm({
      coll: stream.stream,
      max_events: inputValue(stream.retention.max_events),
      max_age_ms: inputValue(stream.retention.max_age_ms),
      min_seq_keep: inputValue(stream.retention.min_seq_keep),
    });
  };

  const deleteStream = (stream: StreamStats) => {
    if (
      !window.confirm(
        `Delete the stream definition for ${stream.stream}? The documents stay in ` +
          `${stream.coll}, but its groups (${stream.groups.length}) and offsets are removed.`,
      )
    ) {
      return;
    }
    void run('Stream deleted.', async () => {
      await exec(connection, { op: 'drop_stream', coll: stream.stream });
      return `Stream definition ${stream.stream} deleted.`;
    });
  };

  const prune = (stream: StreamStats) => {
    if (
      !window.confirm(
        `Prune ${stream.stream} now? Events below every group's committed offset are deleted.`,
      )
    ) {
      return;
    }
    void run('Pruned.', async () => {
      const out = await exec<{ deleted: number }>(connection, {
        op: 'prune_stream',
        coll: stream.stream,
      });
      return `Pruned ${out.deleted} events from ${stream.stream}.`;
    });
  };

  const createGroup = () =>
    run('Group created.', async () => {
      const coll = groupForm.coll.trim();
      const group = groupForm.group.trim();
      if (!coll || !group) throw new Error('Collection and group are required.');
      const start =
        groupForm.start === 'earliest' || groupForm.start === 'latest'
          ? groupForm.start
          : { seq: Number(groupForm.start) };
      await exec(connection, {
        op: 'create_stream_group',
        coll,
        group,
        start,
        max_attempts: Number(groupForm.max_attempts),
      });
      setGroupForm({ coll: '', group: '', start: 'latest', max_attempts: '5' });
      return `Group ${group} created on ${coll}.`;
    });

  const reset = (stream: string, group: string, direction: 'earliest' | 'latest') => {
    if (
      !window.confirm(
        `Reset ${stream}:${group} to ${direction}? Its in-flight leases and redelivery ` +
          'state are discarded.',
      )
    ) {
      return;
    }
    void run('Group reset.', async () => {
      await exec(connection, {
        op: 'reset_stream_group',
        coll: stream,
        group,
        to: direction,
      });
      return `${stream}:${group} reset to ${direction}.`;
    });
  };

  const seek = (stream: string, group: string) =>
    run('Group seeked.', async () => {
      const to =
        seekTarget === 'earliest' || seekTarget === 'latest'
          ? seekTarget
          : { seq: Number(seekTarget) };
      await exec(connection, { op: 'seek_stream_group', coll: stream, group, to });
      setSeekTarget('earliest');
      return `${stream}:${group} seeked.`;
    });

  const pauseGroup = (stream: string, group: string, value: boolean) =>
    run(value ? 'Group paused.' : 'Group resumed.', async () => {
      await exec(connection, {
        op: 'pause_stream_group',
        coll: stream,
        group,
        paused: value,
      });
      return `${stream}:${group} ${value ? 'paused' : 'resumed'}.`;
    });

  const saveAttempts = (stream: string, group: GroupInfo) =>
    run('Attempt budget saved.', async () => {
      const max_attempts = Number(attemptsDraft || group.max_attempts);
      if (!Number.isFinite(max_attempts) || max_attempts < 1) {
        throw new Error('max_attempts must be a positive integer.');
      }
      await exec(connection, {
        op: 'update_stream_group',
        coll: stream,
        group: group.group,
        max_attempts,
      });
      setAttemptsDraft('');
      return `${stream}:${group.group} attempts → ${max_attempts}.`;
    });

  const deleteGroup = (stream: string, group: string) => {
    if (!window.confirm(`Delete group ${group} on ${stream}? Its offset is lost.`)) return;
    void run('Group deleted.', async () => {
      await exec(connection, { op: 'delete_stream_group', coll: stream, group });
      return `Group ${group} deleted.`;
    });
  };

  const resolveDead = (letters: DeadLetter[], retry: boolean, label: string) =>
    run(label, async () => {
      for (const letter of letters) {
        await exec(connection, {
          op: retry ? 'retry_stream_dead' : 'drop_stream_dead',
          coll: letter.stream,
          group: letter.group,
          from_seq: letter.from_seq,
        });
      }
      return `${retry ? 'Retried' : 'Dropped'} ${letters.length} dead letter(s).`;
    });

  const bulkDead = (retry: boolean) => {
    if (!dead.dead.length) return;
    const scope = deadGroup ? `group ${deadGroup}` : 'every group';
    const verb = retry ? 'Requeue' : 'Drop';
    if (
      !window.confirm(
        `${verb} all ${dead.dead.length} dead letter(s) shown for ${selectedStream} (${scope})?`,
      )
    ) {
      return;
    }
    void resolveDead(dead.dead, retry, retry ? 'Dead letters requeued.' : 'Dead letters dropped.');
  };

  const sortedDead = useMemo(() => {
    const rows = [...dead.dead];
    if (deadSort === 'attempts') {
      rows.sort((a, b) => b.attempts - a.attempts || a.from_seq - b.from_seq);
    }
    return rows;
  }, [dead.dead, deadSort]);

  const fetchEvent = async (seqRaw: string) => {
    const seq = Number(seqRaw);
    if (!Number.isFinite(seq) || seq < 1) {
      setPreview({ seq: seqRaw, text: '', error: 'Enter a positive offset.' });
      return;
    }
    if (!selectedStats) {
      setPreview({ seq: seqRaw, text: '', error: 'Select a stream first.' });
      return;
    }
    try {
      // `find` answers with a bare array of documents.
      const documents = await exec<unknown[]>(connection, {
        op: 'find',
        coll: selectedStats.coll,
        filter: { _seq: seq },
        limit: 1,
      });
      setPreview({
        seq: String(seq),
        text: documents.length ? JSON.stringify(documents[0], null, 2) : '',
        error: documents.length ? '' : `No document with _seq ${seq}.`,
      });
    } catch (err) {
      setPreview({ seq: String(seq), text: '', error: errorText(err) });
    }
  };

  const stepEvent = (delta: number) => {
    const current = Number(preview.seq || selectedStats?.groups[0]?.committed_seq || 1);
    const head = selectedStats?.head_seq ?? 1;
    const next = Math.min(Math.max(1, (Number.isFinite(current) ? current : 1) + delta), head || 1);
    void fetchEvent(String(next));
  };

  const curlForEvent = () => {
    if (!selectedStats) return '';
    return [
      'curl -s --unix-socket $NONODB_SOCK -X POST http://localhost/v1/exec \\',
      "  -H 'content-type: application/json' \\",
      `  -d '${JSON.stringify({
        op: 'find',
        coll: selectedStats.coll,
        filter: { _seq: Number(preview.seq) },
        limit: 1,
      })}'`,
    ].join('\n');
  };

  const pythonForGroup = (stream: string, group: GroupInfo) =>
    [
      'import httpx',
      'api = httpx.Client(base_url="http://localhost:8080", timeout=30)',
      'batch = api.post("/v1/exec", json={',
      `    "op": "claim_stream_group", "coll": ${JSON.stringify(stream)},`,
      `    "group": ${JSON.stringify(group.group)}, "member": "worker-1", "limit": 100,`,
      '}).json()["result"]',
      'if batch:',
      '    process(batch["from_seq"], batch["to_seq"])',
      '    api.post("/v1/exec", json={',
      '        "op": "commit_stream_group",',
      `        "coll": ${JSON.stringify(stream)}, "group": ${JSON.stringify(group.group)},`,
      '        "seq": batch["to_seq"], "lease_id": batch["lease_id"],',
      '    })',
    ].join('\n');

  const copy = async (text: string, what: string) => {
    try {
      await navigator.clipboard.writeText(text);
      setNotice(`${what} copied.`);
    } catch (err) {
      setError(errorText(err));
    }
  };

  const now = Date.now();
  const streamOptions = stats.map((stream) => stream.stream);
  const groupOptions = selectedStats?.groups ?? [];

  return (
    <div className="page">
      <header className="page-header">
        <div>
          <h2>Streams</h2>
          <p>
            Append-only collections with server-side offsets and consumer groups. A
            group stops retention only as far as its committed offset; a paused group
            keeps its leases and shows up as lag and in-flight events.
          </p>
        </div>
        <div className="actions">
          <label className="inline-field">
            Refresh
            <select
              value={refreshMs}
              onChange={(e) => setRefreshMs(Number(e.target.value))}
              aria-label="Auto-refresh interval"
            >
              {REFRESH_CHOICES.map((choice) => (
                <option key={choice.value} value={choice.value}>
                  {choice.label}
                </option>
              ))}
            </select>
          </label>
          <button
            className="small"
            onClick={() => setPollingPaused((value) => !value)}
            aria-pressed={pollingPaused}
            title="Stop polling without losing the current view"
          >
            {pollingPaused ? 'Resume polling' : 'Pause polling'}
          </button>
          <button onClick={() => void load()} disabled={busy}>
            Refresh now
          </button>
        </div>
      </header>

      {error && <div className="error-box">{error}</div>}
      {notice && <div className="notice-box">{notice}</div>}

      <section className="panel">
        <div className="panel-title">
          <h3>Overview</h3>
          <span>
            lag {totals.lag} · in-flight {totals.inflight} · dead {totals.dead} events
            {totals.paused ? ` · ${totals.paused} paused` : ''}
            {totals.critical ? ` · ${totals.critical} critical` : ''}
            {totals.warn ? ` · ${totals.warn} warn` : ''}
            {lastUpdated
              ? ` · updated ${new Date(lastUpdated).toLocaleTimeString()}${pollingPaused ? ' (polling paused)' : ''}`
              : ''}
          </span>
        </div>
        <div className="form-grid">
          <label>
            Stream
            <select
              value={selectedStream}
              onChange={(e) => {
                setSelectedStream(e.target.value);
                setSelectedGroup('');
                setDeadGroup('');
              }}
              aria-label="Selected stream"
            >
              <option value="">all streams</option>
              {streamOptions.map((name) => (
                <option key={name} value={name}>
                  {name}
                </option>
              ))}
            </select>
          </label>
          <label>
            Search
            <input
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="stream, collection or group"
              aria-label="Filter consumer groups"
            />
          </label>
        </div>
      </section>

      <section className="panel">
        <div className="panel-title">
          <h3>Trends</h3>
          <span className="muted small">
            last {HISTORY_LEN} polls · kept in this tab, the server stores no history
          </span>
        </div>
        {history.size === 0 ? (
          <p className="muted">Collecting samples…</p>
        ) : (
          <div className="metric-table-wrap">
            <table className="metric-table">
              <thead>
                <tr>
                  <th>Group</th>
                  <th>Lag</th>
                  <th>In-flight</th>
                  <th>Dead</th>
                  <th>Redeliveries</th>
                </tr>
              </thead>
              <tbody>
                {[...history.entries()]
                  .filter(([key]) => !selectedStream || key.startsWith(`${selectedStream}:`))
                  .map(([key, samples]) => (
                    <tr key={key}>
                      <td>
                        <code>{key}</code>
                        <div className="muted small">{samples.length} samples</div>
                      </td>
                      {(
                        [
                          ['lag', '#58a6ff'],
                          ['inflight', '#d29922'],
                          ['dead', '#f85149'],
                          ['redeliveries', '#4ac26b'],
                        ] as const
                      ).map(([field, color]) => {
                        const values = samples.map((sample) => sample[field]);
                        return (
                          <td key={field}>
                            <Sparkline values={values} color={color} />
                            <div className="muted small">{sparkSummary(values)}</div>
                          </td>
                        );
                      })}
                    </tr>
                  ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="panel">
        <div className="panel-title">
          <h3>Group health</h3>
          <span>
            {totals.critical} critical · {totals.warn} warn ·{' '}
            {health?.thresholds.stall_warn_ms
              ? `stall after ${Math.round(health.thresholds.stall_warn_ms / 1000)} s`
              : 'no thresholds'}
          </span>
        </div>
        {groups.length === 0 ? (
          <p className="muted">No groups to check.</p>
        ) : (
          <div className="health-cards">
            {filtered.map(({ stream, group, health: verdict }) => {
              const paused = group.paused ?? false;
              const state = verdict?.state ?? 'unknown';
              return (
                <article key={`card-${stream.stream}:${group.group}`} className={`health-card ${state}`}>
                  <header>
                    <strong>
                      {stream.stream}:{group.group}
                    </strong>
                    <span
                      className={`badge ${state === 'critical' ? 'danger-badge' : state === 'warn' ? 'warn-badge' : 'ok-badge'}`}
                    >
                      {state}
                    </span>
                  </header>
                  <div className="health-numbers">
                    <span>
                      lag <strong>{group.lag}</strong>
                    </span>
                    <span>
                      in-flight <strong>{group.inflight}</strong>
                    </span>
                    <span>
                      dead <strong>{group.dead}</strong>
                    </span>
                    <span>
                      expired <strong>{group.expired_leases ?? 0}</strong>
                    </span>
                  </div>
                  <p className="muted small">
                    {verdict
                      ? `last commit ${verdict.seconds_since_commit}s ago`
                      : 'no verdict yet'}
                    {verdict?.rates
                      ? ` · lag ${verdict.rates.lag_per_s >= 0 ? '+' : ''}${verdict.rates.lag_per_s.toFixed(1)}/s · redeliv ${verdict.rates.redeliveries_per_s.toFixed(1)}/s`
                      : ' · rate appears after the next poll'}
                  </p>
                  {verdict?.findings.length ? (
                    <ul className="finding-list">
                      {verdict.findings.map((finding) => (
                        <li key={finding.code} className={`finding ${finding.severity}`}>
                          <strong>{finding.code}</strong> {finding.message}
                        </li>
                      ))}
                    </ul>
                  ) : (
                    <p className="muted small">No findings.</p>
                  )}
                  <div className="actions">
                    <button
                      className="small"
                      disabled={busy}
                      onClick={() => void pauseGroup(stream.stream, group.group, !paused)}
                    >
                      {paused ? 'Resume' : 'Pause'}
                    </button>
                    <button
                      className="small"
                      disabled={busy || !paused}
                      title={paused ? 'Move the offset back to the oldest event' : 'Pause first'}
                      onClick={() => {
                        if (
                          !window.confirm(
                            `Seek ${stream.stream}:${group.group} back to earliest? ` +
                              'Its leases and dead letters are discarded.',
                          )
                        ) {
                          return;
                        }
                        setSelectedStream(stream.stream);
                        setSelectedGroup(group.group);
                        setSeekTarget('earliest');
                        void run('Group seeked.', async () => {
                          await exec(connection, {
                            op: 'seek_stream_group',
                            coll: stream.stream,
                            group: group.group,
                            to: 'earliest',
                          });
                          return `${stream.stream}:${group.group} seeked to earliest.`;
                        });
                      }}
                    >
                      Seek earliest
                    </button>
                    <button
                      className="small"
                      disabled={busy || group.dead === 0}
                      onClick={() => {
                        setSelectedStream(stream.stream);
                        setDeadGroup(group.group);
                        void run('Dead letters requeued.', async () => {
                          const page = await exec<DeadPage>(connection, {
                            op: 'stream_dead',
                            coll: stream.stream,
                            group: group.group,
                          });
                          for (const letter of page.dead) {
                            await exec(connection, {
                              op: 'retry_stream_dead',
                              coll: letter.stream,
                              group: letter.group,
                              from_seq: letter.from_seq,
                            });
                          }
                          return `Requeued ${page.dead.length} dead letter(s) for ${group.group}.`;
                        });
                      }}
                    >
                      Retry dead
                    </button>
                    {onOpenRange ? (
                      <button
                        className="small"
                        disabled={group.lag === 0}
                        onClick={() =>
                          onOpenRange(
                            stream.coll,
                            group.committed_seq + 1,
                            Math.max(group.committed_seq + 1, group.head_seq),
                          )
                        }
                      >
                        Open range
                      </button>
                    ) : null}
                  </div>
                </article>
              );
            })}
          </div>
        )}
      </section>

      <section className="panel">
        <div className="panel-title">
          <h3>Consumer groups</h3>
          <span>{filtered.length} shown</span>
        </div>
        {filtered.length === 0 ? (
          <p className="muted">
            {groups.length === 0
              ? 'No streams or groups yet. Create one below, or insert into a collection that has a stream definition.'
              : 'No group matches the filter.'}
          </p>
        ) : (
          <div className="metric-table-wrap">
            <table className="metric-table">
              <thead>
                <tr>
                  <th>Stream</th>
                  <th>Group</th>
                  <th>Committed</th>
                  <th>Head</th>
                  <th>Lag</th>
                  <th>In-flight</th>
                  <th>Dead</th>
                  <th>Redeliv</th>
                  <th>Attempts</th>
                  <th>State</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {filtered.map(({ stream, group, health: verdict }) => {
                  const key = `${stream.stream}:${group.group}`;
                  const isSelected =
                    stream.stream === selectedStream && group.group === selectedGroup;
                  return (
                    <tr
                      key={key}
                      className={`${changed.has(key) ? 'changed-row' : ''} ${isSelected ? 'selected-row' : ''}`}
                      onClick={() => {
                        setSelectedStream(stream.stream);
                        setSelectedGroup(group.group);
                      }}
                    >
                      <td>
                        <code>{stream.stream}</code>
                      </td>
                      <td>
                        <strong>{group.group}</strong>
                        {group.paused ? <span className="badge warn-badge">paused</span> : null}
                        {group.truncated_below ? (
                          <span className="badge danger-badge">
                            truncated below {group.truncated_below}
                          </span>
                        ) : null}
                      </td>
                      <td>{group.committed_seq}</td>
                      <td>{group.head_seq}</td>
                      <td>{group.lag}</td>
                      <td>{group.inflight}</td>
                      <td title="dead events / dead ranges">
                        {group.dead} ev / {group.dead_ranges ?? 0} rng
                      </td>
                      <td>{group.redeliveries ?? 0}</td>
                      <td>{group.max_attempts}</td>
                      <td>
                        <span
                          className={`badge ${verdict?.state === 'critical' ? 'danger-badge' : verdict?.state === 'warn' ? 'warn-badge' : 'ok-badge'}`}
                          title={verdict?.findings.map((f) => f.message).join('\n') ?? ''}
                        >
                          {verdict?.state ?? 'unknown'}
                        </span>
                      </td>
                      <td>
                        <div className="actions">
                          {group.paused ? (
                            <button
                              className="small"
                              onClick={(e) => {
                                e.stopPropagation();
                                void pauseGroup(stream.stream, group.group, false);
                              }}
                              disabled={busy}
                            >
                              Resume
                            </button>
                          ) : (
                            <button
                              className="small"
                              onClick={(e) => {
                                e.stopPropagation();
                                void pauseGroup(stream.stream, group.group, true);
                              }}
                              disabled={busy}
                            >
                              Pause
                            </button>
                          )}
                          <button
                            className="small"
                            onClick={(e) => {
                              e.stopPropagation();
                              void copy(pythonForGroup(stream.stream, group), 'Consumer snippet');
                            }}
                            title="Copy a claim/commit loop for this group"
                          >
                            Snippet
                          </button>
                          {onOpenRange ? (
                            <button
                              className="small"
                              disabled={group.lag === 0}
                              title="Open the unread range in the query view"
                              onClick={(e) => {
                                e.stopPropagation();
                                onOpenRange(
                                  stream.coll,
                                  group.committed_seq + 1,
                                  Math.max(group.committed_seq + 1, group.head_seq),
                                );
                              }}
                            >
                              Open range
                            </button>
                          ) : null}
                        </div>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {selectedStats && selectedGroup ? (
        <section className="panel">
          <div className="panel-title">
            <h3>
              {selectedStats.stream}:{selectedGroup}
            </h3>
            <span>
              {(() => {
                const verdict = healthFor(selectedStats.stream, selectedGroup);
                if (!verdict) return '';
                const rate = verdict.rates
                  ? ` · lag ${verdict.rates.lag_per_s >= 0 ? '+' : ''}${verdict.rates.lag_per_s.toFixed(1)}/s`
                  : '';
                return `${verdict.state} · last commit ${verdict.seconds_since_commit}s ago${rate}`;
              })()}
            </span>
          </div>

          {(() => {
            const verdict = healthFor(selectedStats.stream, selectedGroup);
            if (!verdict || verdict.findings.length === 0) {
              return <p className="muted">No findings for this group.</p>;
            }
            return (
              <ul className="finding-list">
                {verdict.findings.map((finding) => (
                  <li key={finding.code} className={`finding ${finding.severity}`}>
                    <strong>{finding.code}</strong> {finding.message}
                  </li>
                ))}
              </ul>
            );
          })()}

          <div className="form-grid">
            <label>
              Max attempts
              <input
                type="number"
                min={1}
                value={attemptsDraft}
                placeholder={String(
                  selectedStats.groups.find((group) => group.group === selectedGroup)
                    ?.max_attempts ?? 5,
                )}
                onChange={(e) => setAttemptsDraft(e.target.value)}
              />
            </label>
            <label>
              Seek to
              <input
                value={seekTarget}
                onChange={(e) => setSeekTarget(e.target.value)}
                placeholder="earliest | latest | offset"
              />
            </label>
          </div>
          <div className="actions">
            <button
              className="small"
              disabled={busy}
              onClick={() => {
                const group = selectedStats.groups.find((g) => g.group === selectedGroup);
                if (group) void saveAttempts(selectedStats.stream, group);
              }}
            >
              Save attempts
            </button>
            <button
              className="small"
              disabled={busy}
              title="Move the offset; the group must be paused first"
              onClick={() => {
                if (
                  !window.confirm(
                    `Seek ${selectedStats.stream}:${selectedGroup} to ${seekTarget}? ` +
                      'Its leases and dead letters are discarded.',
                  )
                ) {
                  return;
                }
                void seek(selectedStats.stream, selectedGroup);
              }}
            >
              Seek
            </button>
            <button
              className="small"
              disabled={busy}
              onClick={() => reset(selectedStats.stream, selectedGroup, 'earliest')}
            >
              Reset earliest
            </button>
            <button
              className="small"
              disabled={busy}
              onClick={() => reset(selectedStats.stream, selectedGroup, 'latest')}
            >
              Reset latest
            </button>
            <button
              className="small"
              disabled={busy}
              onClick={() => deleteGroup(selectedStats.stream, selectedGroup)}
            >
              Delete group
            </button>
          </div>

          <h4>Leases</h4>
          {selectedLeases.length === 0 ? (
            <p className="muted">Nothing is leased right now.</p>
          ) : (
            <div className="metric-table-wrap">
              <table className="metric-table">
                <thead>
                  <tr>
                    <th>Member</th>
                    <th>Range</th>
                    <th>Events</th>
                    <th>Status</th>
                    <th>Attempts</th>
                    <th>Expiry</th>
                    <th>Error</th>
                  </tr>
                </thead>
                <tbody>
                  {selectedLeases.map((lease) => (
                    <tr key={lease.lease_id ?? `${lease.from_seq}-${lease.to_seq}`}>
                      <td>{lease.member ?? '—'}</td>
                      <td>
                        {lease.from_seq}–{lease.to_seq}
                      </td>
                      <td>{lease.events}</td>
                      <td>
                        {lease.status}
                        {lease.expired ? <span className="badge warn-badge">expired</span> : null}
                        {lease.retried ? <span className="badge">retried</span> : null}
                      </td>
                      <td>
                        {lease.attempts}/{lease.max_attempts}
                      </td>
                      <td className={lease.expired ? 'danger-text' : 'muted small'}>
                        {lease.status === 'leased' ? ageText(lease.expires_at, now) : '—'}
                      </td>
                      <td className="muted small">{lease.error ?? ''}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
          {selectedStats.groups.find((group) => group.group === selectedGroup)
            ?.leases_truncated ? (
            <p className="muted small">
              Showing a sample of the leases; use the CLI for the full list.
            </p>
          ) : null}
        </section>
      ) : null}

      <section className="panel">
        <div className="panel-title">
          <h3>Streams</h3>
          <span>{stats.length}</span>
        </div>
        {stats.length === 0 ? (
          <p className="muted">No streams defined.</p>
        ) : (
          <div className="index-list">
            {stats.map((stream) => (
              <div key={stream.stream} className="index-row">
                <div>
                  <strong>{stream.stream}</strong>
                  <div className="muted small">
                    <code>{stream.coll}</code> · head {stream.head_seq} ·{' '}
                    {stream.groups.length} group(s) · {retentionText(stream.retention)}
                  </div>
                </div>
                <div className="actions">
                  <button
                    className="small"
                    onClick={() => startEditing(stream)}
                    disabled={busy}
                  >
                    Edit retention
                  </button>
                  <button className="small" onClick={() => void prune(stream)} disabled={busy}>
                    Prune now
                  </button>
                  <button
                    className="small danger"
                    onClick={() => deleteStream(stream)}
                    disabled={busy}
                  >
                    Delete stream
                  </button>
                </div>
              </div>
            ))}
          </div>
        )}
      </section>

      <section className="panel">
        <div className="panel-title">
          <h3>Server counters</h3>
          <span className="muted small">from /metrics, refreshed with the console</span>
        </div>
        {metricsError ? (
          <p className="muted small">
            Counters need the metrics scope: {metricsError}
          </p>
        ) : !metricsSnapshot ? (
          <p className="muted">Loading counters…</p>
        ) : (
          (() => {
            const rows = Object.entries(metricsSnapshot).filter(
              ([key, value]) =>
                typeof value === 'number' && (key.startsWith('stream_') || key.startsWith('sync_')),
            );
            if (rows.length === 0) {
              return <p className="muted">This build exposes no stream or sync counters.</p>;
            }
            return (
              <div className="metrics-grid">
                {rows.map(([key, value]) => (
                  <div key={key} className="metric-cell">
                    <span className="muted small">{key}</span>
                    <strong>{value as number}</strong>
                  </div>
                ))}
              </div>
            );
          })()
        )}
      </section>

      {editingRetention && (
        <section className="panel">
          <div className="panel-title">
            <h3>Retention · {streamForm.coll}</h3>
            <span className="muted small">
              Replaces the stored limits; empty means no limit. Pruning only moves past the
              slowest committed offset.
            </span>
          </div>
          <div className="form-grid">
            <label>
              Max events
              <input
                type="number"
                min={1}
                value={streamForm.max_events}
                onChange={(e) => setStreamForm({ ...streamForm, max_events: e.target.value })}
                placeholder="unset"
              />
            </label>
            <label>
              Max age (ms)
              <input
                type="number"
                min={1}
                value={streamForm.max_age_ms}
                onChange={(e) => setStreamForm({ ...streamForm, max_age_ms: e.target.value })}
                placeholder="unset"
              />
            </label>
            <label>
              Min seq keep
              <input
                type="number"
                min={0}
                value={streamForm.min_seq_keep}
                onChange={(e) => setStreamForm({ ...streamForm, min_seq_keep: e.target.value })}
                placeholder="0"
              />
            </label>
          </div>
          <div className="actions">
            <button
              className="primary"
              disabled={busy}
              onClick={() => {
                const stream = stats.find((entry) => entry.stream === streamForm.coll);
                if (stream) void saveRetention(stream);
              }}
            >
              Save retention
            </button>
            <button className="small" onClick={() => setEditingRetention(false)}>
              Cancel
            </button>
          </div>
        </section>
      )}

      <section className="panel">
        <div className="panel-title">
          <h3>Dead letters</h3>
          <span>
            {dead.total === 0
              ? 'none'
              : `${deadOffset + 1}–${Math.min(deadOffset + dead.dead.length, dead.total)} of ${dead.total}`}
          </span>
        </div>
        <div className="form-grid">
          <label>
            Stream
            <select
              value={selectedStream}
              onChange={(e) => {
                setSelectedStream(e.target.value);
                setDeadGroup('');
              }}
              aria-label="Dead-letter stream"
            >
              <option value="">select a stream</option>
              {streamOptions.map((name) => (
                <option key={name} value={name}>
                  {name}
                </option>
              ))}
            </select>
          </label>
          <label>
            Group
            <select
              value={deadGroup}
              onChange={(e) => setDeadGroup(e.target.value)}
              aria-label="Dead-letter group"
            >
              <option value="">all groups</option>
              {groupOptions.map((group) => (
                <option key={group.group} value={group.group}>
                  {group.group}
                </option>
              ))}
            </select>
          </label>
          <label>
            Sort
            <select
              value={deadSort}
              onChange={(e) => setDeadSort(e.target.value === 'attempts' ? 'attempts' : 'range')}
              aria-label="Dead-letter sort"
            >
              <option value="range">by range</option>
              <option value="attempts">by attempts</option>
            </select>
          </label>
        </div>
        {!selectedStream ? (
          <p className="muted">Select a stream to list its dead-lettered batches.</p>
        ) : dead.dead.length === 0 ? (
          <p className="muted">No dead letters for this selection.</p>
        ) : (
          <div className="metric-table-wrap">
            <table className="metric-table">
              <thead>
                <tr>
                  <th>Group</th>
                  <th>Range</th>
                  <th>Attempts</th>
                  <th>Error</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {sortedDead.map((letter) => (
                  <tr key={`${letter.group}:${letter.from_seq}`}>
                    <td>{letter.group}</td>
                    <td>
                      {letter.from_seq}–{letter.to_seq}
                    </td>
                    <td>
                      {letter.attempts}/{letter.max_attempts}
                    </td>
                    <td className="muted small">{letter.error ?? ''}</td>
                    <td>
                      <div className="actions">
                        <button
                          className="small"
                          onClick={() => void resolveDead([letter], true, 'Dead letter requeued.')}
                          disabled={busy}
                        >
                          Retry
                        </button>
                        <button
                          className="small"
                          onClick={() => void resolveDead([letter], false, 'Dead letter dropped.')}
                          disabled={busy}
                        >
                          Drop
                        </button>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        <div className="actions">
          <button
            className="small"
            disabled={busy || !dead.dead.length}
            onClick={() => bulkDead(true)}
          >
            Retry all shown
          </button>
          <button
            className="small"
            disabled={busy || !dead.dead.length}
            onClick={() => bulkDead(false)}
          >
            Drop all shown
          </button>
          <button
            className="small"
            disabled={!dead.dead.length}
            onClick={() =>
              download(
                `dead-${selectedStream}-${Date.now()}.json`,
                'application/json',
                JSON.stringify(dead.dead, null, 2),
              )
            }
          >
            Export JSON
          </button>
          <button
            className="small"
            disabled={!dead.dead.length}
            onClick={() =>
              download(`dead-${selectedStream}-${Date.now()}.csv`, 'text/csv', deadCsv(dead.dead))
            }
          >
            Export CSV
          </button>
          <button
            className="small"
            disabled={busy || deadOffset === 0}
            onClick={() => void loadDead(Math.max(0, deadOffset - DEAD_PAGE))}
          >
            Previous page
          </button>
          <button
            className="small"
            disabled={busy || deadOffset + dead.dead.length >= dead.total}
            onClick={() => void loadDead(deadOffset + DEAD_PAGE)}
          >
            Next page
          </button>
        </div>
      </section>

      <section className="panel">
        <div className="panel-title">
          <h3>Event preview</h3>
          <span className="muted small">
            Reads the collection by <code>_seq</code>, so a paused group can inspect what it
            would deliver next.
          </span>
        </div>
        <div className="form-grid">
          <label>
            Offset
            <input
              type="number"
              min={1}
              value={preview.seq}
              onChange={(e) => setPreview({ ...preview, seq: e.target.value })}
              placeholder={String(selectedStats?.groups[0]?.committed_seq ?? 1)}
            />
          </label>
        </div>
        <div className="actions">
          <button className="small" disabled={busy} onClick={() => void fetchEvent(preview.seq)}>
            Load
          </button>
          <button className="small" disabled={!selectedStats} onClick={() => stepEvent(-1)}>
            ← Previous
          </button>
          <button className="small" disabled={!selectedStats} onClick={() => stepEvent(1)}>
            Next →
          </button>
          <button
            className="small"
            disabled={!selectedStats || !preview.seq}
            onClick={() => void copy(curlForEvent(), 'curl command')}
          >
            Copy curl
          </button>
        </div>
        {preview.error ? <p className="danger-text">{preview.error}</p> : null}
        {preview.text ? <pre className="code-block">{preview.text}</pre> : null}
      </section>

      <section className="panel">
        <div className="panel-title">
          <h3>Define a stream</h3>
        </div>
        <div className="form-grid">
          <label>
            Collection
            <input
              value={streamForm.coll}
              onChange={(e) => setStreamForm({ ...streamForm, coll: e.target.value })}
              placeholder="orders"
            />
          </label>
          <label>
            Max events
            <input
              type="number"
              min={1}
              value={streamForm.max_events}
              onChange={(e) => setStreamForm({ ...streamForm, max_events: e.target.value })}
              placeholder="unset"
            />
          </label>
          <label>
            Max age (ms)
            <input
              type="number"
              min={1}
              value={streamForm.max_age_ms}
              onChange={(e) => setStreamForm({ ...streamForm, max_age_ms: e.target.value })}
              placeholder="unset"
            />
          </label>
          <label>
            Min seq keep
            <input
              type="number"
              min={0}
              value={streamForm.min_seq_keep}
              onChange={(e) => setStreamForm({ ...streamForm, min_seq_keep: e.target.value })}
              placeholder="0"
            />
          </label>
        </div>
        <div className="actions">
          <button className="primary" onClick={() => void createStream()} disabled={busy}>
            Create stream
          </button>
        </div>
      </section>

      <section className="panel">
        <div className="panel-title">
          <h3>Create a group</h3>
        </div>
        <div className="form-grid">
          <label>
            Stream
            <select
              value={groupForm.coll}
              onChange={(e) => setGroupForm({ ...groupForm, coll: e.target.value })}
            >
              <option value="">select a stream</option>
              {streamOptions.map((name) => (
                <option key={name} value={name}>
                  {name}
                </option>
              ))}
            </select>
          </label>
          <label>
            Group
            <input
              value={groupForm.group}
              onChange={(e) => setGroupForm({ ...groupForm, group: e.target.value })}
              placeholder="order-sync"
            />
          </label>
          <label>
            Start
            <select
              value={groupForm.start}
              onChange={(e) => setGroupForm({ ...groupForm, start: e.target.value })}
            >
              <option value="latest">latest</option>
              <option value="earliest">earliest</option>
            </select>
          </label>
          <label>
            Max attempts
            <input
              type="number"
              min={1}
              value={groupForm.max_attempts}
              onChange={(e) => setGroupForm({ ...groupForm, max_attempts: e.target.value })}
            />
          </label>
        </div>
        <div className="actions">
          <button className="primary" onClick={() => void createGroup()} disabled={busy}>
            Create group
          </button>
        </div>
      </section>
    </div>
  );
}
