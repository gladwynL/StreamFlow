import { useQuery } from '@tanstack/react-query';
import { api } from '../../api/endpoints';
import type { GroupState, LiveSnapshot } from '../../api/types';
import {
  ErrorState,
  LoadingState,
  Metric,
  Notice,
  PageHeader,
  TableFrame,
} from '../../components/ui';
import { KeyValue, Panel } from '../../components/Panel';
import { StatusPill } from '../../components/StatusPill';
import { LiveGate } from '../../live/LiveGate';
import { laneScale } from '../overview/laneScale';
import { formatAge, formatCount, formatRate, humanize, shortId } from '../../lib/format';

export function KafkaPage() {
  return (
    <div className="space-y-5">
      <PageHeader
        title="Kafka & processing"
        description="Partition ownership and lag as the Kafka group coordinator reports them, worker health from heartbeats, and retry and dead-letter activity."
      />
      <LiveGate>{(snapshot) => <KafkaBody snapshot={snapshot} />}</LiveGate>
      <IngestorGroup />
    </div>
  );
}

function KafkaBody({ snapshot }: { snapshot: LiveSnapshot }) {
  const k = snapshot.kafka;
  const failed = snapshot.throughput?.failedAttemptsPerSecond;
  const scale = laneScale((k.partitions ?? []).map((p) => p.lag));
  return (
    <>
      {k.error && <Notice tone="bad">Kafka could not be queried: {k.error}</Notice>}
      <section aria-label="Consumer group" className="cells grid-cols-2 xl:grid-cols-4">
        <Metric
          label="Group state"
          value={k.groupState ? humanize(k.groupState) : null}
          hint="Processing consumer group"
        />
        <Metric
          label="Members"
          value={formatCount(k.members)}
          unit="consumers"
          hint="Assigned by the group coordinator"
        />
        <Metric
          label="Total lag"
          value={formatCount(k.totalLag)}
          unit="records"
          hint="Log-end minus committed offset"
        />
        <Metric
          label="Records in topic"
          value={formatCount(k.logEndOffset)}
          hint="Sum of log-end offsets"
        />
      </section>

      <section aria-labelledby="partitions-title" className="panel overflow-hidden">
        <h2 id="partitions-title" className="panel-title border-b border-line px-4 py-3">
          Partitions of the event topic
        </h2>
        {!k.partitions ? (
          <p className="px-4 py-4 text-sm text-ink-muted">
            Unavailable while Kafka cannot be queried.
          </p>
        ) : (
          <TableFrame label="Partition table">
            <table className="data-table min-w-[860px]">
              <thead>
                <tr>
                  <th scope="col">Partition</th>
                  <th scope="col">Owner (client id)</th>
                  <th scope="col" className="text-right">
                    Committed
                  </th>
                  <th scope="col" className="text-right">
                    Log end
                  </th>
                  <th scope="col">
                    Lag <span className="font-normal">(bar scale 0–{formatCount(scale)})</span>
                  </th>
                  <th scope="col">Stored / retention limit</th>
                </tr>
              </thead>
              <tbody>
                {k.partitions.map((p) => (
                  <tr key={p.partition}>
                    <td className="reading text-[15px] font-semibold text-ink">{p.partition}</td>
                    <td className="font-mono text-xs text-ink-muted">
                      {p.owner ?? <span className="text-warn">unassigned</span>}
                    </td>
                    <td className="reading text-right text-[15px] text-ink">
                      {formatCount(p.committedOffset) ?? '—'}
                    </td>
                    <td className="reading text-right text-[15px] text-ink">
                      {formatCount(p.logEndOffset)}
                    </td>
                    <td>
                      <div className="flex items-center gap-3">
                        <span aria-hidden="true" className="h-2 w-36 bg-well">
                          <span
                            className="block h-full bg-accent transition-[width] duration-700 ease-linear"
                            style={{ width: `${(p.lag / scale) * 100}%` }}
                          />
                        </span>
                        <span className="reading text-[15px] text-ink">{formatCount(p.lag)}</span>
                      </div>
                    </td>
                    <td>
                      <RetentionFill size={p.sizeBytes} limit={k.retentionBytes} lag={p.lag} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </TableFrame>
        )}
      </section>

      <div className="grid items-start gap-4 xl:grid-cols-2">
        <Panel
          title="Retries and dead letters"
          description="Failed attempts per second across live workers (10 s). Bad records go straight to the dead-letter topic; transient failures get 3 attempts; infrastructure failures retry until recovery."
        >
          <div className="grid gap-x-8 sm:grid-cols-2">
            <dl>
              {['BAD_RECORD', 'TRANSIENT', 'INFRASTRUCTURE'].map((c) => (
                <KeyValue
                  key={c}
                  label={humanize(c)}
                  value={`${formatRate(failed?.[c]) ?? '—'} /s`}
                />
              ))}
              <KeyValue
                label="Dead-lettered, last minute"
                value={formatCount(snapshot.throughput?.deadLetteredLastMinute) ?? '—'}
              />
            </dl>
            <dl>
              {snapshot.deadLetters &&
                Object.entries(snapshot.deadLetters).map(([status, count]) => (
                  <KeyValue
                    key={status}
                    label={`Dead letters ${humanize(status).toLowerCase()}`}
                    value={formatCount(count)}
                  />
                ))}
            </dl>
          </div>
        </Panel>

        <Panel
          title="Workers"
          description="Counters since each worker process started, from its latest heartbeat."
          flush
        >
          {!snapshot.workers || snapshot.workers.list.length === 0 ? (
            <p className="p-4 text-sm text-ink-muted">No worker has sent a heartbeat recently.</p>
          ) : (
            <ul className="divide-y divide-line">
              {snapshot.workers.list.map((w) => (
                <li key={w.workerId} className="px-4 py-3">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="font-mono text-sm text-ink">
                      {shortId(w.workerId)} <span className="text-ink-muted">on {w.host}</span>
                    </span>
                    <StatusPill
                      tone={!w.live ? 'bad' : w.inOutage ? 'warn' : 'ok'}
                      label={!w.live ? 'Not live' : w.inOutage ? 'In outage' : 'Live'}
                    />
                  </div>
                  <dl className="mt-2 grid grid-cols-2 gap-x-4 gap-y-2 sm:grid-cols-4">
                    <WorkerStat label="processed" value={w.processed} />
                    <WorkerStat label="duplicates" value={w.duplicates} />
                    <WorkerStat label="failed attempts" value={w.failedAttempts} />
                    <WorkerStat label="dead-lettered" value={w.deadLettered} />
                  </dl>
                  <p className="mt-2 text-xs text-ink-muted">
                    Partitions {w.partitions.length ? w.partitions.join(', ') : 'none'} · seen{' '}
                    {formatAge(w.lastSeenAt)}
                  </p>
                </li>
              ))}
            </ul>
          )}
        </Panel>
      </div>
    </>
  );
}

/**
 * How full a partition is relative to retention.bytes. Beyond the limit Kafka deletes the oldest records, read or
 * not; with unread records (lag) that would be an offset gap, so a lagging partition above 80 % is flagged.
 */
function RetentionFill({
  size,
  limit,
  lag,
}: {
  size: number | null;
  limit: number | null;
  lag: number;
}) {
  if (size === null || !limit) {
    return <span className="text-xs text-ink-muted">—</span>;
  }
  const fill = size / limit;
  const atRisk = lag > 0 && fill >= 0.8;
  return (
    <span className="flex items-center gap-3">
      <span aria-hidden="true" className="relative h-2 w-24 shrink-0 bg-well">
        <span
          className={`block h-full ${atRisk ? 'bg-bad' : 'bg-line-strong'}`}
          style={{ width: `${Math.min(100, fill * 100)}%` }}
        />
        {/* The 80 % mark above which unread records are at risk. */}
        <span className="absolute -inset-y-0.5 left-[80%] w-px bg-ink" />
      </span>
      <span className={`reading text-[15px] ${atRisk ? 'font-semibold text-bad' : 'text-ink'}`}>
        {formatBytes(size)} · {(Math.floor(fill * 1000) / 10).toFixed(1)} %
        {atRisk ? ' · at risk' : ''}
      </span>
    </span>
  );
}

function formatBytes(bytes: number): string {
  if (bytes >= 1024 ** 3) {
    return `${(bytes / 1024 ** 3).toFixed(2)} GiB`;
  }
  if (bytes >= 1024 ** 2) {
    return `${(bytes / 1024 ** 2).toFixed(1)} MiB`;
  }
  return `${Math.round(bytes / 1024)} KiB`;
}

function WorkerStat({ label, value }: { label: string; value: number }) {
  return (
    <div>
      <dt className="text-xs text-ink-muted">{label}</dt>
      <dd className="reading text-lg leading-tight text-ink">{formatCount(value)}</dd>
    </div>
  );
}

function IngestorGroup() {
  const query = useQuery({
    queryKey: ['consumer-groups'],
    queryFn: ({ signal }) => api.consumerGroups(signal),
    refetchInterval: 5_000,
  });
  if (query.isPending) {
    return <LoadingState label="Loading the dead-letter ingestion group…" />;
  }
  if (query.isError && !query.data) {
    return <ErrorState message={query.error.message} onRetry={() => void query.refetch()} />;
  }
  return <GroupCard group={query.data.deadLetterIngestion} title="Dead-letter ingestion group" />;
}

function GroupCard({ group, title }: { group: GroupState; title: string }) {
  const lag = group.partitions.reduce((sum, p) => sum + p.lag, 0);
  return (
    <section aria-label={title} className="panel p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="panel-title">{title}</h2>
        <StatusPill
          tone={lag === 0 ? 'ok' : 'warn'}
          label={`${humanize(group.state)} · lag ${formatCount(lag)}`}
        />
      </div>
      <p className="mt-1 text-xs text-ink-muted">
        <span className="font-mono">{group.groupId}</span> on{' '}
        <span className="font-mono">{group.topic}</span> · {group.members.length} member(s) ·
        refreshed every 5 s
      </p>
    </section>
  );
}
