import { useQuery } from '@tanstack/react-query';
import { api } from '../../api/endpoints';
import type { LiveSnapshot } from '../../api/types';
import { ChartFrame, DataTable, MinuteColumns, TimeLines } from '../../components/charts';
import { DASHES, SERIES } from '../../components/chartColors';
import { ErrorState, Notice, PageHeader } from '../../components/ui';
import { useLive } from '../../live/liveContext';
import { LiveGate } from '../../live/LiveGate';
import { formatCount, formatRate, formatTime } from '../../lib/format';
import { fillMinutes } from '../../lib/series';
import { Pipeline } from './Pipeline';

export function OverviewPage() {
  return (
    <div className="space-y-5">
      <PageHeader
        title="Overview"
        description="Processing health at a glance, updated every second from the live feed."
      />
      <LiveGate>{(snapshot) => <OverviewBody snapshot={snapshot} />}</LiveGate>
    </div>
  );
}

function OverviewBody({ snapshot }: { snapshot: LiveSnapshot }) {
  const { trend } = useLive();
  return (
    <>
      {snapshot.databaseError && (
        <Notice tone="bad">PostgreSQL could not be queried: {snapshot.databaseError}</Notice>
      )}
      {snapshot.kafka.error && (
        <Notice tone="bad">Kafka could not be queried: {snapshot.kafka.error}</Notice>
      )}
      {snapshot.workers?.anyInOutage && (
        <Notice tone="warn">
          A worker reports an infrastructure outage: processing is paused and will resume on
          recovery.
        </Notice>
      )}

      <Pipeline snapshot={snapshot} />

      <div className="grid gap-4 xl:grid-cols-2">
        <div>
          <ChartFrame
            title="Throughput since this page opened"
            description="Published and processed per second, one point per live snapshot (last 5 minutes kept in this tab)."
            legend={[
              { label: 'Processed (events/s)', color: SERIES[0] ?? '' },
              { label: 'Published (records/s)', color: SERIES[1] ?? '', dash: DASHES[1] },
            ]}
            table={
              <DataTable
                head={['Time', 'Processed/s', 'Published/s', 'Lag']}
                rows={trend
                  .slice(-60)
                  .map((p) => [
                    formatTime(p.at),
                    formatRate(p.processed),
                    formatRate(p.published),
                    formatCount(p.lag),
                  ])}
              />
            }
          >
            {trend.length < 2 ? (
              <p className="flex h-[220px] items-center justify-center text-sm text-ink-muted">
                Collecting live snapshots…
              </p>
            ) : (
              <TimeLines
                data={trend}
                xKey="at"
                series={[
                  { key: 'processed', label: 'Processed' },
                  { key: 'published', label: 'Published' },
                ]}
                xFormat={(v) => formatTime(v)}
                yFormat={(v) => formatRate(v) ?? ''}
              />
            )}
          </ChartFrame>
        </div>
        <HistoricalStrip />
      </div>
    </>
  );
}

function HistoricalStrip() {
  const query = useQuery({
    queryKey: ['series', '1h'],
    queryFn: ({ signal }) => api.series('1h', signal),
    refetchInterval: 30_000,
  });
  if (query.isError && !query.data) {
    return <ErrorState message={query.error.message} onRetry={() => void query.refetch()} />;
  }
  const points = query.data ? fillMinutes(query.data.points, query.data.from, query.data.to) : [];
  return (
    <ChartFrame
      title="Processed per minute, last hour"
      description="From the minute aggregates in PostgreSQL. Minutes without activity are not plotted."
      table={
        <DataTable
          head={['Minute', 'Processed', 'Dead-lettered']}
          rows={points.map((p) => [
            formatTime(p.minute),
            formatCount(p.processed),
            formatCount(p.deadLettered),
          ])}
        />
      }
    >
      {(query.data?.points.length ?? 0) === 0 ? (
        <p className="flex h-[220px] items-center justify-center text-sm text-ink-muted">
          {query.isPending
            ? 'Loading…'
            : 'No events processed in the last hour. Start a simulation to see activity.'}
        </p>
      ) : (
        <MinuteColumns
          data={points}
          xKey="minute"
          valueKey="processed"
          valueLabel="Processed"
          xFormat={(v) =>
            new Date(v).toLocaleTimeString(undefined, { hour: 'numeric', minute: '2-digit' })
          }
          yFormat={(v) => formatCount(v) ?? ''}
        />
      )}
    </ChartFrame>
  );
}
