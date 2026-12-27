export class WorkerConfigError extends RangeError {
  readonly _tag = "WorkerConfigError";
  constructor(
    readonly field: string,
    readonly value: number,
    readonly min: number,
    readonly max: number,
  ) {
    super(`${field} must be an integer in [${min}, ${max}], received ${value}`);
  }
}

export function workerInteger(
  field: string,
  value: number,
  { min = 1, max = Number.MAX_SAFE_INTEGER }: { min?: number; max?: number } = {},
): number {
  if (!Number.isSafeInteger(value) || value < min || value > max)
    throw new WorkerConfigError(field, value, min, max);
  return value;
}

export function workerInterval(field: string, value: number, min = 1): number {
  return workerInteger(field, value, { min, max: 2147483647 });
}
