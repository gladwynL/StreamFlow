import type { ReactNode } from 'react';

interface PanelProps {
  title: string;
  /** Short explanation under the title. */
  description?: ReactNode;
  /** Short status element shown next to the title, such as a StatusPill. */
  aside?: ReactNode;
  children: ReactNode;
  className?: string;
  /** The content runs to the panel edges (tables and lists with their own row padding). */
  flush?: boolean;
}

export function Panel({
  title,
  description,
  aside,
  children,
  className = '',
  flush = false,
}: PanelProps) {
  const headingId = `panel-${title.toLowerCase().replace(/[^a-z0-9]+/g, '-')}`;
  return (
    <section aria-labelledby={headingId} className={`panel overflow-hidden ${className}`}>
      <div className="flex items-start justify-between gap-3 px-4 pt-3.5 pb-3">
        <div className="min-w-0">
          <h2 id={headingId} className="panel-title">
            {title}
          </h2>
          {description && <p className="mt-1 max-w-prose text-xs text-ink-muted">{description}</p>}
        </div>
        {aside}
      </div>
      <div className={flush ? 'border-t border-line' : 'px-4 pb-4'}>{children}</div>
    </section>
  );
}

/** One line of a ledger: a label and its reading. */
export function KeyValue({ label, value }: { label: string; value: ReactNode }) {
  return (
    <div className="flex items-baseline justify-between gap-4 border-t border-line py-1.5">
      <dt className="text-sm text-ink-muted">{label}</dt>
      <dd className="reading min-w-0 truncate text-right text-[15px] text-ink">{value}</dd>
    </div>
  );
}
