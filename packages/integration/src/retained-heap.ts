export function retainedHeap(label: string, budgetMiB: number) {
  let baseline: number | undefined;
  return () => {
    if (typeof Bun !== "undefined") Bun.gc(true);
    else if (globalThis.gc) globalThis.gc();
    else throw new Error("Run Node with --expose-gc");
    const heap = process.memoryUsage().heapUsed;
    baseline ??= heap;
    const retained = heap - baseline;
    console.log(label, { heap, retained, budgetMiB });
    if (retained > budgetMiB * 1024 * 1024)
      throw new Error(label + " retained heap exceeded " + budgetMiB + " MiB");
  };
}
