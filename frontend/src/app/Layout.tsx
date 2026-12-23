import { useEffect, useRef, useState, type ReactNode } from 'react';
import { NavLink, useLocation } from 'react-router';
import { NAV } from './nav';
import { Logo } from '../components/Logo';
import { useLive } from '../live/liveContext';
import type { FeedStatus } from '../live/useLiveFeed';
import { useOperator } from '../security/operatorContext';

export function Layout({ children }: { children: ReactNode }) {
  return (
    <div className="min-h-screen lg:grid lg:grid-cols-[13.5rem_minmax(0,1fr)]">
      <a
        href="#main"
        className="sr-only focus:not-sr-only focus:fixed focus:top-2 focus:left-2 focus:z-20 focus:rounded-panel focus:border focus:border-ink focus:bg-white focus:px-3 focus:py-2 focus:text-sm focus:font-semibold"
      >
        Skip to content
      </a>
      <header className="sticky top-0 z-10 flex flex-wrap items-center gap-x-4 border-b border-line-strong bg-rail px-4 sm:px-6 lg:h-screen lg:flex-col lg:flex-nowrap lg:items-stretch lg:border-r lg:border-b-0 lg:px-0">
        <div className="flex h-13 items-center gap-2 lg:h-auto lg:flex-wrap lg:gap-y-0 lg:pr-2 lg:pl-5 lg:pt-6 lg:pb-7">
          <Logo />
          <span className="font-din text-xl font-semibold">StreamFlow</span>
          <span className="mt-1 text-xs text-ink-muted max-sm:sr-only">local</span>
        </div>
        <div className="ml-auto flex h-13 items-center gap-3 lg:order-3 lg:mt-auto lg:ml-0 lg:h-auto lg:flex-col lg:items-stretch lg:border-t lg:border-line-strong/50 lg:px-5 lg:py-5">
          <ConnectionBadge />
          <OperatorBadge />
        </div>
        <PrimaryNav />
      </header>
      <div className="flex min-w-0 flex-col max-lg:min-h-[calc(100vh-6rem)]">
        <main
          id="main"
          tabIndex={-1}
          className="mx-auto w-full max-w-[1400px] flex-1 px-4 pt-6 pb-10 outline-none sm:px-6 lg:px-8 lg:pt-7"
        >
          {children}
        </main>
        <footer className="border-t border-line-strong/40">
          <p className="mx-auto max-w-[1400px] px-4 py-4 text-xs text-ink-muted sm:px-6 lg:px-8">
            Every value shown is measured by the StreamFlow backend from Kafka and PostgreSQL.
            Events come from the built-in simulator and are synthetic. A dash (—) means a value
            could not be measured.
          </p>
        </footer>
      </div>
    </div>
  );
}

function PrimaryNav() {
  const nav = useRef<HTMLElement>(null);
  const { pathname } = useLocation();
  // On narrow screens the sections scroll sideways; keep the current one in view.
  useEffect(() => {
    const current = nav.current?.querySelector<HTMLElement>('[aria-current="page"]');
    if (nav.current && current) {
      nav.current.scrollLeft = current.offsetLeft - nav.current.clientWidth / 3;
    }
  }, [pathname]);
  return (
    <nav
      ref={nav}
      aria-label="Primary"
      className="nav-scroll relative -mx-4 w-[calc(100%+2rem)] overflow-x-auto px-4 sm:-mx-6 sm:w-[calc(100%+3rem)] sm:px-6 lg:order-2 lg:mx-0 lg:w-auto lg:overflow-visible lg:px-0"
    >
      <ul className="flex min-w-max lg:min-w-0 lg:flex-col">
        {NAV.map((item) => (
          <li key={item.to}>
            <NavLink
              to={item.to}
              end={item.end}
              className={({ isActive }) =>
                `flex h-10 items-center border-b-4 px-3 text-sm whitespace-nowrap transition-colors duration-100 focus-visible:-outline-offset-3 lg:border-b-0 lg:border-l-6 lg:px-3.5 ${
                  isActive
                    ? 'border-accent font-semibold text-ink lg:-mr-px lg:bg-canvas'
                    : 'border-transparent text-ink-muted hover:border-line-strong hover:text-ink'
                }`
              }
            >
              {item.label}
            </NavLink>
          </li>
        ))}
      </ul>
    </nav>
  );
}

const statusText: Record<FeedStatus, string> = {
  connecting: 'Connecting',
  live: 'Live',
  stale: 'Delayed',
  reconnecting: 'Reconnecting',
};

const statusDot: Record<FeedStatus, string> = {
  connecting: 'bg-line-strong',
  live: 'live-dot bg-accent',
  stale: 'bg-warn-fill',
  reconnecting: 'bg-bad',
};

export function ConnectionBadge() {
  const { status, receivedAt } = useLive();
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 1_000);
    return () => clearInterval(timer);
  }, []);
  const age = receivedAt === null ? null : Math.max(0, Math.round((now - receivedAt) / 1000));
  return (
    <span
      role="status"
      aria-live="polite"
      className="inline-flex flex-wrap items-center gap-x-2 text-sm font-semibold"
      title="Live feed: one snapshot per second over WebSocket"
    >
      <span aria-hidden="true" className={`size-2.5 rounded-full ${statusDot[status]}`} />
      {statusText[status]}
      {status !== 'live' && age !== null && (
        <span className="font-normal text-ink-muted max-sm:sr-only">· last data {age}s ago</span>
      )}
    </span>
  );
}

function OperatorBadge() {
  const { unlocked, lock, requireKey } = useOperator();
  const base =
    'inline-flex min-h-8 cursor-pointer items-center justify-center rounded-panel border px-2.5 text-xs font-semibold whitespace-nowrap transition-colors duration-100 lg:py-1 lg:whitespace-normal';
  return unlocked ? (
    <button
      type="button"
      onClick={lock}
      className={`${base} border-ink bg-ink text-white hover:bg-accent-strong`}
    >
      Operator unlocked · Lock
    </button>
  ) : (
    <button
      type="button"
      onClick={() => void requireKey()}
      className={`${base} border-line-strong bg-panel text-ink hover:border-ink hover:bg-white`}
    >
      Read-only · Unlock
    </button>
  );
}
