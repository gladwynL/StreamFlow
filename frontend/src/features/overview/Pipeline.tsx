import type { ReactNode } from 'react';
import { Link } from 'react-router';
import type { LiveSnapshot } from '../../api/types';
import { Metric, SyntheticBadge } from '../../components/ui';
import { formatCount, formatLatency, formatPercent, formatRate, humanize } from '../../lib/format';
import { appliedShare } from './appliedShare';
import { laneScale } from './laneScale';

type Flow = 'on' | 'off' | 'unknown';

function flowOf(value: number | null | undefined): Flow {
  return value === null || value === undefined ? 'unknown' : value > 0 ? 'on' : 'off';
}

/**
 * The pipeline as pipework, in the order a record travels it: producer, topic partitions, workers, event store, and
 * the branch that carries rejected records away. A pipe moves only while the backend measures records in it, and is
 * dashed when its rate could not be measured.
 */
export function Pipeline({ snapshot }: { snapshot: LiveSnapshot }) {
  const t = snapshot.throughput;
  const failed = t?.failedAttemptsPerSecond;
  const failedTotal = failed ? Object.values(failed).reduce((a, b) => a + b, 0) : null;
  const share = appliedShare(snapshot);
  const lag = snapshot.kafka.totalLag;
  const processing = flowOf(t?.processedPerSecond);

  return (
    <section aria-label="Pipeline">
      <LatencySpan snapshot={snapshot} />
      <div className="flex flex-col xl:grid xl:grid-cols-[minmax(0,1fr)_2.25rem_minmax(0,1.25fr)_2.25rem_minmax(0,1.1fr)_2.25rem_minmax(0,1fr)] xl:items-stretch">
        <Stage name="Producer">
          <Metric
            size="lg"
            label="Published"
            value={formatRate(t?.publishedPerSecond)}
            unit="records/s"
            hint="Kafka log-end offset growth, event topic"
          />
          <p className="border-t border-line sm:max-xl:border-t-0 sm:max-xl:border-l px-4 py-3 text-sm text-ink-muted">
            Traffic is produced by the{' '}
            <Link className="text-link" to="/simulations">
              simulator
            </Link>{' '}
            <SyntheticBadge className="ml-1" />
          </p>
        </Stage>
        <Pipe flow={flowOf(t?.publishedPerSecond)} />
        <Stage name="Event topic">
          <Metric
            size="lg"
            label="Consumer lag"
            value={formatCount(lag)}
            unit="records"
            hint={`Group ${snapshot.kafka.groupState ?? 'state unknown'}, all partitions`}
            tone={lag !== null && lag > 10_000 ? 'warn' : undefined}
          />
          <PartitionLanes snapshot={snapshot} />
        </Stage>
        <Pipe flow={processing} />
        <Stage name="Workers">
          <Metric
            size="lg"
            label="Processed"
            value={formatRate(t?.processedPerSecond)}
            unit="events/s"
            hint="First deliveries applied, 10 s average"
          />
          <Metric
            className="border-t border-line sm:max-xl:border-t-0 sm:max-xl:border-l px-4 py-3"
            label="Workers live"
            value={snapshot.workers ? `${snapshot.workers.live}` : null}
            unit={snapshot.workers ? `of ${snapshot.workers.seen} seen` : undefined}
            hint="Heartbeat within the last 6 s"
            tone={snapshot.workers && snapshot.workers.live === 0 ? 'bad' : undefined}
          />
        </Stage>
        <Pipe flow={processing} />
        <Stage name="Event store">
          <Metric
            size="lg"
            label="Processed last minute"
            value={formatCount(t?.processedLastMinute)}
            unit="events"
            hint="Rows in the event store, 60 s"
          />
          <Metric
            className="border-t border-line sm:max-xl:border-t-0 sm:max-xl:border-l px-4 py-3"
            label="Applied share"
            value={formatPercent(share)}
            unit="%"
            hint="Applied ÷ (applied + dead-lettered), 60 s"
            tone={share !== null && share < 0.99 ? 'warn' : undefined}
          />
        </Stage>
      </div>
      <RejectBranch snapshot={snapshot} failedTotal={failedTotal} />
    </section>
  );
}

function Stage({ name, children }: { name: string; children: ReactNode }) {
  return (
    <div className="relative rounded-panel border border-line-strong bg-panel">
      <h2 className="border-b border-line-strong/60 bg-panel-raised px-4 py-1.5 font-din text-[15px] font-semibold text-ink">
        {name}
      </h2>
      {/* Side by side where the stage has the page width to itself, stacked in the wide schematic. */}
      <div className="sm:max-xl:grid sm:max-xl:grid-cols-2">{children}</div>
    </div>
  );
}

/** Joins two stages: down the page on narrow screens, across it on wide ones. */
function Pipe({ flow }: { flow: Flow }) {
  return (
    <div aria-hidden="true" className="flex justify-center xl:block xl:pt-[4.6rem]">
      <div className="pipe pipe-v h-6 xl:hidden" data-flow={flow} />
      <div className="pipe pipe-h hidden xl:block" data-flow={flow} />
    </div>
  );
}

/** Kafka append to database commit, drawn as a dimension line over the stages it spans. */
function LatencySpan({ snapshot }: { snapshot: LiveSnapshot }) {
  const l = snapshot.latency;
  return (
    <div className="mb-4 grid xl:grid-cols-[minmax(0,1fr)_2.25rem_minmax(0,1.25fr)_2.25rem_minmax(0,1.1fr)_2.25rem_minmax(0,1fr)]">
      <div className="xl:col-start-3 xl:col-end-8">
        <div className="flex flex-wrap items-end gap-x-10 gap-y-2 pb-2">
          <Metric
            className=""
            label="Latency p95"
            value={formatLatency(l?.p95Millis)}
            hint={`Kafka append → DB, 5 min, ${formatCount(l?.samples) ?? '—'} samples`}
          />
          <dl className="flex gap-6 pb-0.5">
            {(
              [
                ['p50', l?.p50Millis],
                ['p99', l?.p99Millis],
              ] as const
            ).map(([label, value]) => (
              <div key={label}>
                <dt className="text-[13px] font-semibold text-ink-muted">{label}</dt>
                <dd className="reading text-lg leading-tight text-ink">
                  {formatLatency(value) ?? '—'}
                </dd>
              </div>
            ))}
          </dl>
          <p className="self-end text-xs text-ink-faint xl:max-w-none">
            Bucket upper bounds from the latency histogram
          </p>
        </div>
        <div aria-hidden="true" className="relative hidden h-3 xl:block">
          <span className="absolute inset-x-0 top-1/2 h-px bg-ink" />
          <span className="absolute inset-y-0 left-0 w-px bg-ink" />
          <span className="absolute inset-y-0 right-0 w-px bg-ink" />
        </div>
      </div>
    </div>
  );
}

/** Unread records per partition on one shared scale. */
function PartitionLanes({ snapshot }: { snapshot: LiveSnapshot }) {
  const partitions = snapshot.kafka.partitions;
  if (!partitions) {
    return null;
  }
  const scale = laneScale(partitions.map((p) => p.lag));
  return (
    <div className="border-t border-line sm:max-xl:border-t-0 sm:max-xl:border-l px-4 pt-2.5 pb-3">
      <ul aria-label="Unread records by partition" className="space-y-1">
        {partitions.map((p) => (
          <li key={p.partition} className="flex items-center gap-2 text-xs">
            <span className="reading w-5 text-ink-muted">
              <span className="sr-only">Partition </span>
              {p.partition}
            </span>
            <span aria-hidden="true" className="h-2 flex-1 bg-well">
              <span
                className="block h-full bg-accent transition-[width] duration-700 ease-linear"
                style={{ width: `${Math.min(100, (p.lag / scale) * 100)}%` }}
              />
            </span>
            <span className="reading w-14 text-right text-[13px] text-ink">
              {formatCount(p.lag)}
              <span className="sr-only"> unread</span>
            </span>
          </li>
        ))}
      </ul>
      <p className="mt-1.5 text-xs text-ink-faint">
        Unread per partition, full scale {formatCount(scale)}
      </p>
    </div>
  );
}

/** Attempts that failed and records taken out of the main flow. */
function RejectBranch({
  snapshot,
  failedTotal,
}: {
  snapshot: LiveSnapshot;
  failedTotal: number | null;
}) {
  const t = snapshot.throughput;
  const failed = t?.failedAttemptsPerSecond;
  const pending = snapshot.deadLetters?.PENDING ?? null;
  const readings: [string, ReactNode][] = [
    ...['BAD_RECORD', 'TRANSIENT', 'INFRASTRUCTURE'].map((category): [string, ReactNode] => [
      `${humanize(category)} attempts/s`,
      formatRate(failed?.[category]) ?? '—',
    ]),
    ['Duplicates suppressed/s', formatRate(t?.duplicatesPerSecond) ?? '—'],
    ['Dead-lettered, last minute', formatCount(t?.deadLetteredLastMinute) ?? '—'],
    [
      'Dead letters pending',
      pending === null ? (
        '—'
      ) : (
        <Link className="text-link" to="/dead-letters">
          {formatCount(pending)}
        </Link>
      ),
    ],
  ];
  return (
    <div>
      <div
        aria-hidden="true"
        className="h-4 xl:grid xl:h-auto xl:grid-cols-[minmax(0,1fr)_2.25rem_minmax(0,1.25fr)_2.25rem_minmax(0,1.1fr)_2.25rem_minmax(0,1fr)]"
      >
        <div
          className="pipe pipe-v hidden h-6 xl:col-start-5 xl:block xl:justify-self-center"
          data-flow={flowOf(t?.deadLetteredLastMinute)}
          data-fluid="reject"
        />
      </div>
      <div className="rounded-panel border border-line-strong bg-panel xl:flex">
        <div className="border-line-strong/60 xl:w-64 xl:border-r">
          <h2 className="border-b border-line-strong/60 bg-panel-raised px-4 py-1.5 font-din text-[15px] font-semibold text-ink">
            Failures and dead letters
          </h2>
          <Metric
            label="Failed attempts"
            value={formatRate(failedTotal)}
            unit="/s"
            hint="Across live workers, 10 s; includes retried attempts"
            tone={failedTotal ? 'warn' : undefined}
          />
        </div>
        <dl className="grid flex-1 grid-cols-2 gap-px border-t border-line bg-line sm:grid-cols-3 xl:border-t-0">
          {readings.map(([label, value]) => (
            <div key={label} className="flex flex-col justify-center bg-panel px-4 py-2.5">
              <dt className="text-[13px] text-ink-muted">{label}</dt>
              <dd className="reading text-xl leading-tight text-ink">{value}</dd>
            </div>
          ))}
        </dl>
      </div>
    </div>
  );
}
