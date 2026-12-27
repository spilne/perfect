import { expect, test } from "bun:test";
import { KafkaOffset, PartitionId, TopicName } from "@spilne/perfect-kafka";
import { ClusterProgress } from "../src/cluster-progress";

function metadata(partition: number, offset: string) {
  return {
    topic: TopicName("orders"),
    partition: PartitionId(partition),
    offset: KafkaOffset(offset),
    previousOffset: null,
    timestamp: "0",
  };
}

test("a faster partition and replays cannot mask a gap", () => {
  const progress = new ClusterProgress(2);
  progress.record(1, metadata(1, "0"));
  progress.record(3, metadata(1, "1"));
  progress.record(1, metadata(1, "0"));
  expect(progress.processed).toBe(2);
  expect(() => progress.record(2, metadata(0, "1"))).toThrow("Out-of-order");
});

test("checkpoints must match each partition even when the sum is correct", () => {
  const progress = new ClusterProgress(2);
  progress.record(1, metadata(1, "0"));
  progress.record(0, metadata(0, "0"));
  const verify = (a: string, b: string) =>
    progress.verify(2, [
      { partition: 1, offset: b },
      { partition: 0, offset: a },
    ]);
  verify("1", "1");
  expect(() => verify("0", "2")).toThrow("Commit on partition 0");
});
