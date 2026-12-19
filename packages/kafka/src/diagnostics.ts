import type { KafkaHealth, KafkaPartitionHealth } from "./subscription-monitor.js";

const guidance = {
  "rebalance-storm": "Check group membership churn, deployment overlap and missed heartbeats.",
  "sample-failed": "Check admin connectivity and offset permissions before interpreting lag.",
  "heartbeat-error": "Inspect broker connectivity and the latest heartbeat error code.",
  "heartbeat-stalled": "Compare heartbeat gaps with event-loop delay and coordinator availability.",
  "awaiting-ack":
    "Inspect handler latency, retries and outstanding acknowledgements on this partition.",
  "commit-lag":
    "Check ownership, failed commits and the commit interval before restarting the worker.",
} as const;

export interface KafkaFinding {
  readonly reason: keyof typeof guidance;
  readonly action: string;
  readonly partition?: KafkaPartitionHealth;
}

/** Interpret one live sample. Historical counters alone cannot establish a current incident. */
export function diagnoseKafka(sample: KafkaHealth): KafkaFinding[] {
  const findings: KafkaFinding[] = [];
  if (sample.closed) return findings;
  const add = (reason: KafkaFinding["reason"], partition?: KafkaPartitionHealth) => {
    findings.push({ reason, action: guidance[reason], ...(partition && { partition }) });
  };
  if (sample.rebalanceStorm) add("rebalance-storm");
  if (sample.sampleError !== undefined) add("sample-failed");
  if (sample.heartbeat === "error") add("heartbeat-error");
  if (sample.heartbeat === "stalled") add("heartbeat-stalled");
  for (const p of sample.partitions) {
    if (p.stalled && p.stallReason) add(p.stallReason, p);
  }
  return findings;
}
