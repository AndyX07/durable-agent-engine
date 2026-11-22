import { useEffect, useState } from 'react';
import { classify } from './runModel.js';

// The coordinator pings a quiet stream every 5 s. Three missed pings mean the
// stream is dead even if the connection looks open, as it does when a proxy
// keeps the browser's side up after the coordinator has gone.
const SILENCE_MS = 15_000;

// useRunEvents keeps one SSE connection to a run's event stream and feeds it
// to dispatch. EventSource would reconnect by itself, but always to the URL
// it was opened with; this reopens instead with ?from=<last seq applied>, so a
// reconnect resumes exactly where the page left off rather than starting over.
//
// It returns the connection's state: connecting, live, polling (the
// coordinator lost its Postgres listener and is re-reading every second), or
// reconnecting.
export function useRunEvents(runId, dispatch) {
  const [connection, setConnection] = useState('connecting');

  useEffect(() => {
    let source = null;
    let retry = null;
    let stopped = false;
    let lastSeq = 0;
    let failures = 0;
    let degraded = false;
    let heard = Date.now();

    const listen = (name, handle) => {
      source.addEventListener(name, (message) => {
        heard = Date.now();
        handle(message);
      });
    };

    const open = () => {
      degraded = false;
      heard = Date.now();
      source = new EventSource(`/runs/${encodeURIComponent(runId)}/events?from=${lastSeq}`);
      listen('ping', () => {});
      listen('degraded', () => {
        degraded = true;
      });
      listen('state', (message) => {
        const event = JSON.parse(message.data);
        const verdict = classify(lastSeq, event.seq);
        if (verdict === 'repeat') return;
        if (verdict === 'gap') {
          // Never expected: each run's events are numbered without gaps. If
          // one appears anyway, read again from the last event applied.
          reconnect();
          return;
        }
        lastSeq = event.seq;
        dispatch({ type: 'event', event });
      });
      listen('caught_up', () => {
        failures = 0;
        setConnection(degraded ? 'polling' : 'live');
        dispatch({ type: 'caught_up' });
      });
      listen('token', (message) => {
        dispatch({ type: 'token', token: JSON.parse(message.data) });
      });
      source.onerror = reconnect;
    };

    const reconnect = () => {
      source?.close();
      if (stopped) return;
      setConnection('reconnecting');
      clearTimeout(retry);
      retry = setTimeout(open, Math.min(250 * 2 ** failures, 4000));
      failures += 1;
    };

    const watchdog = setInterval(() => {
      if (source?.readyState === EventSource.OPEN && Date.now() - heard > SILENCE_MS) reconnect();
    }, 1000);

    open();
    return () => {
      stopped = true;
      clearInterval(watchdog);
      clearTimeout(retry);
      source?.close();
    };
  }, [runId, dispatch]);

  return connection;
}
