import { useQuery } from '@tanstack/react-query';
import { KeyValue, Panel } from '../../components/Panel';
import { TableFrame } from '../../components/ui';
import { StatusPill } from '../../components/StatusPill';
import {
  fetchSystemStatus,
  systemStatusQueryKey,
  type SystemStatus,
  type TopicStatus,
  type WorkerStatus,
} from '../../api/systemStatus';
import { formatAge, formatTime, shortId } from '../../lib/format';

export const REFRESH_INTERVAL_MS = 5000;

export function SystemStatusPage() {
  const query = useQuery({
    queryKey: systemStatusQueryKey,
    queryFn: ({ signal }) => fetchSystemStatus(signal),
    refetchInterval: REFRESH_INTERVAL_MS,
  });

  return (
    <div className="space-y-5">
      <header className="flex flex-col gap-2 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <h1 className="font-din text-[26px] leading-tight font-semibold text-ink">
            System status
          </h1>
          <p className="mt-1 text-sm text-ink-muted">
            Live checks of Kafka, PostgreSQL and the workers, made by the API on every refresh.
          </p>
        </div>
        {query.data && (
          <p className="text-xs text-ink-muted" aria-live="polite">
            Checked {formatTime(query.data.checkedAt)} · refreshes every{' '}
            {REFRESH_INTERVAL_MS / 1000}s
          </p>
        )}
      </header>

      {query.isPending && <LoadingState />}
      {query.isError && !query.data && (
        <ErrorState message={query.error.message} onRetry={() => void query.refetch()} />
      )}
      {query.data && (
        <>
          {query.isError && (
            <p
              role="alert"
              className="rounded-panel border border-warn-fill bg-[#f7ead3] px-4 py-3 text-sm text-warn"
            >
              The latest refresh failed ({query.error.message}). Showing the result from{' '}
              {formatTime(query.data.checkedAt)}.
            </p>
          )}
          <StatusDetails status={query.data} />
        </>
      )}
    </div>
  );
}

function StatusDetails({ status }: { status: SystemStatus }) {
  const liveWorkers = status.workers.filter((worker) => worker.live).length;
  return (
    <>
      <OverallBanner status={status} />

      <div className="grid gap-4 md:grid-cols-3">
        <Panel
          title="Kafka"
          aside={
            <StatusPill
              tone={status.kafka.reachable ? 'ok' : 'bad'}
              label={status.kafka.reachable ? 'Reachable' : 'Unreachable'}
            />
          }
        >
          <dl>
            <KeyValue
              label="Cluster ID"
              value={<span className="font-mono text-[13px]">{status.kafka.clusterId ?? '—'}</span>}
            />
            <KeyValue label="Brokers" value={status.kafka.brokerCount ?? '—'} />
            <KeyValue label="Topics present" value={countPresent(status.kafka.topics)} />
          </dl>
          {status.kafka.error && (
            <p className="mt-3 text-xs break-words text-bad">{status.kafka.error}</p>
          )}
        </Panel>

        <Panel
          title="PostgreSQL"
          aside={
            <StatusPill
              tone={status.database.reachable ? 'ok' : 'bad'}
              label={status.database.reachable ? 'Reachable' : 'Unreachable'}
            />
          }
        >
          <dl>
            <KeyValue label="Server version" value={status.database.serverVersion ?? '—'} />
            <KeyValue
              label="Schema version"
              value={status.database.schemaVersion ? `V${status.database.schemaVersion}` : '—'}
            />
          </dl>
          {status.database.error && (
            <p className="mt-3 text-xs break-words text-bad">{status.database.error}</p>
          )}
        </Panel>

        <Panel
          title="Workers"
          aside={
            <StatusPill
              tone={liveWorkers > 0 ? 'ok' : 'warn'}
              label={liveWorkers > 0 ? `${liveWorkers} live` : 'None live'}
            />
          }
        >
          <dl>
            <KeyValue label="Live" value={liveWorkers} />
            <KeyValue label="Seen in the last 10 min" value={status.workers.length} />
          </dl>
        </Panel>
      </div>

      <TopicsTable topics={status.kafka.topics} />
      <WorkersTable workers={status.workers} checkedAt={status.checkedAt} />
    </>
  );
}

function OverallBanner({ status }: { status: SystemStatus }) {
  const ok = status.status === 'OK';
  return (
    <section
      aria-labelledby="overall-heading"
      className={`rounded-panel border px-4 py-3.5 ${ok ? 'border-line-strong bg-panel' : 'border-warn-fill bg-[#f7ead3]'}`}
    >
      <div className="flex flex-wrap items-baseline justify-between gap-x-6 gap-y-1">
        <StatusPill tone={ok ? 'ok' : 'warn'} label={ok ? 'Operational' : 'Degraded'} />
        <h2 id="overall-heading" className="order-first font-din text-xl font-semibold text-ink">
          {ok ? 'All checks passed' : `${status.issues.length} issue(s) need attention`}
        </h2>
      </div>
      {!ok && (
        <ul className="mt-3 list-disc space-y-1 pl-6 text-sm text-ink">
          {status.issues.map((issue) => (
            <li key={issue}>{issue}</li>
          ))}
        </ul>
      )}
    </section>
  );
}

function TopicsTable({ topics }: { topics: TopicStatus[] }) {
  return (
    <Panel title="Topics" flush>
      {topics.length === 0 ? (
        <p className="p-4 text-sm text-ink-muted">
          Topic state is unavailable while Kafka is unreachable.
        </p>
      ) : (
        <TableFrame label="Topic table">
          <table className="data-table min-w-[40rem]">
            <thead>
              <tr>
                <th scope="col">Topic</th>
                <th scope="col">State</th>
                <th scope="col" className="text-right">
                  Partitions
                </th>
                <th scope="col" className="text-right">
                  Replication
                </th>
                <th scope="col">Config drift</th>
              </tr>
            </thead>
            <tbody>
              {topics.map((topic) => (
                <tr key={topic.name}>
                  <td className="font-mono text-ink">{topic.name}</td>
                  <td>
                    <StatusPill tone={topicTone(topic)} label={topicLabel(topic)} />
                  </td>
                  <td className="reading text-right text-[15px]">
                    {topic.partitions ?? '—'}
                    <span className="text-ink-muted"> / {topic.expectedPartitions}</span>
                  </td>
                  <td className="reading text-right text-[15px]">
                    {topic.replicationFactor ?? '—'}
                  </td>
                  <td className="text-ink-muted">
                    {topic.configDrift.length === 0
                      ? 'None'
                      : topic.configDrift
                          .map((d) => `${d.key}: ${d.actual ?? 'unset'} → ${d.expected}`)
                          .join(', ')}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </TableFrame>
      )}
    </Panel>
  );
}

function WorkersTable({ workers, checkedAt }: { workers: WorkerStatus[]; checkedAt: string }) {
  return (
    <Panel title="Worker heartbeats" flush>
      {workers.length === 0 ? (
        <p className="p-4 text-sm text-ink-muted">No worker has reported in the last 10 minutes.</p>
      ) : (
        <TableFrame label="Worker table">
          <table className="data-table min-w-[40rem]">
            <thead>
              <tr>
                <th scope="col">Worker</th>
                <th scope="col">Host</th>
                <th scope="col">State</th>
                <th scope="col" className="text-right">
                  Last heartbeat
                </th>
              </tr>
            </thead>
            <tbody>
              {workers.map((worker) => (
                <tr key={worker.workerId}>
                  <td className="font-mono text-ink" title={worker.workerId}>
                    {shortId(worker.workerId)}
                  </td>
                  <td className="font-mono text-ink-muted">{worker.host}</td>
                  <td>
                    <StatusPill
                      tone={worker.live ? 'ok' : 'neutral'}
                      label={worker.live ? 'Live' : 'Stale'}
                    />
                  </td>
                  <td className="text-right text-ink-muted">
                    {formatAge(worker.lastSeenAt, new Date(checkedAt))}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </TableFrame>
      )}
    </Panel>
  );
}

function LoadingState() {
  return (
    <div aria-busy="true" aria-label="Loading system status" className="space-y-4">
      <div className="h-16 animate-pulse rounded-panel bg-panel" />
      <div className="grid gap-4 md:grid-cols-3">
        {[0, 1, 2].map((i) => (
          <div key={i} className="h-36 animate-pulse rounded-panel bg-panel" />
        ))}
      </div>
    </div>
  );
}

function ErrorState({ message, onRetry }: { message: string; onRetry: () => void }) {
  return (
    <div role="alert" className="rounded-panel border border-bad bg-panel p-5">
      <h2 className="font-din text-xl font-semibold text-ink">
        Could not reach the StreamFlow API
      </h2>
      <p className="mt-1 text-sm text-ink-muted">{message}</p>
      <button type="button" onClick={onRetry} className="btn-secondary mt-4">
        Try again
      </button>
    </div>
  );
}

function countPresent(topics: TopicStatus[]): string {
  if (topics.length === 0) {
    return '—';
  }
  return `${topics.filter((t) => t.present).length} of ${topics.length}`;
}

function topicTone(topic: TopicStatus) {
  if (!topic.present) {
    return 'bad' as const;
  }
  const healthy = topic.partitions === topic.expectedPartitions && topic.configDrift.length === 0;
  return healthy ? ('ok' as const) : ('warn' as const);
}

function topicLabel(topic: TopicStatus): string {
  if (!topic.present) {
    return 'Missing';
  }
  if (topic.partitions !== topic.expectedPartitions) {
    return 'Wrong partitions';
  }
  return topic.configDrift.length === 0 ? 'Healthy' : 'Config drift';
}
