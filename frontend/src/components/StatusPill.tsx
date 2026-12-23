export type Tone = 'ok' | 'warn' | 'bad' | 'neutral';

const textClasses: Record<Tone, string> = {
  ok: 'text-ink',
  warn: 'text-warn',
  bad: 'text-bad',
  neutral: 'text-ink-muted',
};

/** One shape per state, so the state also reads without colour. */
function Mark({ tone }: { tone: Tone }) {
  return (
    <svg aria-hidden="true" viewBox="0 0 12 12" className="size-3 shrink-0">
      {tone === 'ok' && <circle cx="6" cy="6" r="4.5" fill="var(--color-accent)" />}
      {tone === 'warn' && <path d="M6 1 11.5 11H.5Z" fill="var(--color-warn-fill)" />}
      {tone === 'bad' && <path d="M6 .5 11.5 6 6 11.5.5 6Z" fill="var(--color-bad)" />}
      {tone === 'neutral' && (
        <circle cx="6" cy="6" r="4" fill="none" stroke="var(--color-line-strong)" strokeWidth="2" />
      )}
    </svg>
  );
}

/** A status label. The text carries the meaning; shape and colour reinforce it. */
export function StatusPill({ tone, label }: { tone: Tone; label: string }) {
  return (
    <span
      className={`inline-flex items-center gap-1.5 text-sm font-semibold whitespace-nowrap ${textClasses[tone]}`}
    >
      <Mark tone={tone} />
      {label}
    </span>
  );
}
