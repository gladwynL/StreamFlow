/** Partition lanes joining one processed line: the product in four strokes. */
export function Logo({ className = 'size-7 shrink-0' }: { className?: string }) {
  return (
    <svg aria-hidden="true" viewBox="0 0 32 32" className={className}>
      <path d="M3 8h10M3 16h10M3 24h10" stroke="#10201a" strokeWidth="3" fill="none" />
      <path d="M14.5 5v22" stroke="#10201a" strokeWidth="3" fill="none" />
      <path d="M16 16h13" stroke="#1f55c4" strokeWidth="6" fill="none" />
    </svg>
  );
}
