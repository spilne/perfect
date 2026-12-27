import { currentClock } from "../clock.js";
import { onExit, sync } from "../constructors.js";
import { Exit } from "../exit.js";
import { Stream, type Step } from "./stream.js";

export interface StreamDebugEvent {
  readonly label: string;
  readonly phase: "pull" | "chunk" | "end" | "failure" | "interrupt";
  readonly totalItems: number;
  readonly chunks: number;
  readonly chunkSize: number;
  readonly elapsedMs: number;
  readonly upstreamMs: number;
  readonly downstreamMs: number;
  readonly itemsPerSecond: number | null;
}

export interface StreamDebugOptions {
  readonly label: string;
  readonly onEvent: (event: StreamDebugEvent) => void;
}

interface Progress {
  start: number;
  last: number;
  totalItems: number;
  chunks: number;
}

export function debugStream<A, S>(
  source: Stream<A, S>,
  options: StreamDebugOptions,
  previous?: Progress,
): Stream<A, S> {
  const step = currentClock.flatMap((clock) => {
    const start = clock.now();
    const progress = previous ?? { start, last: start, totalItems: 0, chunks: 0 };
    const downstreamMs = Math.max(0, start - progress.last);
    const report = (phase: StreamDebugEvent["phase"], current: Progress, chunkSize = 0) => {
      const elapsedMs = Math.max(0, current.last - current.start);
      try {
        const pending: unknown = options.onEvent({
          label: options.label,
          phase,
          totalItems: current.totalItems,
          chunks: current.chunks,
          chunkSize,
          elapsedMs,
          upstreamMs: Math.max(0, current.last - start),
          downstreamMs,
          itemsPerSecond: elapsedMs > 0 ? (current.totalItems * 1000) / elapsedMs : null,
        });
        if (pending instanceof Promise) void pending.catch(() => {});
      } catch {
        // An observer must never change the stream's outcome.
      }
    };
    report("pull", { ...progress, last: start });
    return onExit(source.step, (exit) =>
      sync(() => {
        if (exit._tag === "Failure") {
          report(Exit.isInterrupted(exit) ? "interrupt" : "failure", {
            ...progress,
            last: clock.now(),
          });
        }
      }),
    ).map((result): Step<A> => {
      const current = { ...progress, last: clock.now() };
      if (result._tag === "Done") {
        report("end", current);
        return result;
      }
      current.chunks++;
      current.totalItems += result.chunk.length;
      report("chunk", current, result.chunk.length);
      return { ...result, next: debugStream(result.next, options, current) };
    });
  });
  return new Stream(step, source._finalizer);
}
