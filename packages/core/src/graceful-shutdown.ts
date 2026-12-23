// GracefulShutdown — one signal + a teardown registry for clean shutdown.
// Ported from promin.
//
// One AbortController drives everything: stream resources interrupt on
// `signal` (e.g. `stream.interruptOn(shutdown.signal)`), and non-stream
// resources (Kafka producers, DB/HTTP clients) register a teardown via
// `onShutdown`. `run()` aborts the signal and awaits every registered
// teardown, so in-flight work flushes before the process exits.
//
// Resources register their own teardown at construction, so the SIGTERM
// handler stays a one-liner and never has to enumerate every resource:
//
//   const shutdown = createGracefulShutdown();
//   const producer = makeProducer({ shutdown });        // self-registers stop()
//   topic.subscribeAck().interruptOn(shutdown.signal)   // interrupts on shutdown
//     .through(commitBatchWithin(...)).drain();
//   process.on("SIGTERM", async () => { await shutdown.run(); process.exit(0); });

export interface GracefulShutdown {
  /** Aborts when shutdown begins — wire into streams via `interruptOn`. */
  readonly signal: AbortSignal;
  /** Register a teardown to run (and be awaited) on shutdown. */
  onShutdown(close: () => Promise<void>): void;
  /** True once `run()` has started — guards double-shutdown. */
  readonly isShuttingDown: boolean;
  /** Abort the signal and await all registered teardowns. Idempotent. */
  run(): Promise<void>;
}

export function createGracefulShutdown(): GracefulShutdown {
  const controller = new AbortController();
  const closers: Array<() => Promise<void>> = [];
  const closing: Array<Promise<void>> = [];
  let shuttingDown = false;
  let ran: Promise<void> | undefined;

  // Wrap each closer so a *synchronous* throw becomes a rejected promise
  // rather than escaping and skipping the remaining closers. A failed teardown
  // does not stop the others.
  const start = (close: () => Promise<void>): void => {
    closing.push(
      Promise.resolve()
        .then(close)
        .catch(() => {}),
    );
  };

  // A closer can register another one, so the list may grow while we wait.
  const drain = async (): Promise<void> => {
    for (let i = 0; i < closing.length; i++) await closing[i];
  };

  return {
    signal: controller.signal,
    onShutdown(close) {
      // Too late to wait for `run`: close what was just opened right away.
      if (shuttingDown) start(close);
      else closers.push(close);
    },
    get isShuttingDown() {
      return shuttingDown;
    },
    run() {
      // Idempotent — repeated SIGTERM/SIGINT collapse onto the first run.
      if (ran) return ran;
      shuttingDown = true;
      closers.forEach(start);
      ran = drain();
      // Abort listeners can re-enter run synchronously.
      controller.abort();
      return ran;
    },
  };
}
