// ---------------------------------------------------------------------------
// Stage Planner — splits a topology at shuffle boundaries into stages
//
// A linear topology with N shuffle nodes becomes N+1 stages:
//   source → map → keyBy → shuffle → window → agg → sink
//                           ↓
//   [Stage 0: source→map→keyBy→publish]  [Stage 1: consume→window→agg→sink]
//
// Each stage is a sub-topology that TopologyRunner can execute independently.
// ---------------------------------------------------------------------------

import { ChannelName, type ConsumerGroup } from "@spilne/perfect-core/connect";
import { StageId } from "./brands.js";
import type { TopologyNode, CompiledTopology, ShuffleNode, SinkNode } from "./types.js";

// ---------------------------------------------------------------------------
// Stage plan types
// ---------------------------------------------------------------------------

export interface StagePlan {
  /** Ordered list of stages (stage 0 reads from original source). */
  stages: TopologyStage[];
  /** Names of repartition channels created between stages. */
  repartitionTopics: ChannelName[];
}

export interface TopologyStage {
  /** Unique stage identifier. */
  id: StageId;
  /** Where this stage reads from. */
  source: "original" | { repartitionTopic: ChannelName };
  /** Both publishers feed one channel so partition ownership cannot diverge. */
  joinSide?: "left" | "right";
  /** Where this stage writes to. */
  sink: "terminal" | { repartitionTopic: ChannelName };
  /** The topology nodes in this stage. */
  nodes: TopologyNode[];
  /** Sink nodes (only present in the final stage). */
  sinkNodes: SinkNode<unknown>[];
  /** The keyFn from the keyBy node preceding the shuffle (for publishing with key). */
  keyFn?: (value: unknown) => string;
}

// ---------------------------------------------------------------------------
// Planning algorithm
// ---------------------------------------------------------------------------

/**
 * Split a compiled topology into stages at shuffle boundaries.
 *
 * Walks each sink's parent chain to find shuffle nodes, then constructs
 * stages with spliced source/sink connections through repartition topics.
 *
 * @returns StagePlan with stages and repartition topic names.
 *          If no shuffles, returns a single stage with the original topology.
 */
export function planStages(params: {
  compiled: CompiledTopology;
  group: ConsumerGroup;
}): StagePlan {
  const { compiled, group } = params;

  // Collect all nodes in the DAG by walking from sinks
  const allNodes = collectAllNodes(compiled);

  // Find shuffle nodes in the DAG
  const shuffleNodes = allNodes.filter((n): n is ShuffleNode<unknown> => n.type === "shuffle");

  // No shuffles → single stage, no splitting needed
  if (shuffleNodes.length === 0) {
    return {
      stages: [
        {
          id: StageId(`${group}-stage-0`),
          source: "original",
          sink: "terminal",
          nodes: allNodes,
          sinkNodes: compiled.sinks,
        },
      ],
      repartitionTopics: [],
    };
  }

  // Build repartition topic names for each shuffle
  const shuffleTopics = new Map<ShuffleNode<unknown>, ChannelName>();
  shuffleNodes.forEach((node, i) => {
    const name = node.topicName ?? ChannelName(`${group}-repartition-${i}`);
    shuffleTopics.set(node, name);
  });

  const stages: TopologyStage[] = [];
  const reserved = new Set<ChannelName>();
  const reserve = (topic: ChannelName) => {
    if (reserved.has(topic)) throw new TypeError("Duplicate repartition topic " + topic);
    reserved.add(topic);
    return { repartitionTopic: topic };
  };
  const add = (stage: Omit<TopologyStage, "id">) =>
    stages.push({ ...stage, id: StageId(`${group}-stage-${stages.length}`) });

  let joins = 0;
  function plan(
    end: TopologyNode,
    output: Pick<TopologyStage, "sink" | "keyFn" | "joinSide" | "sinkNodes">,
  ) {
    const chain = buildParentChain(end);
    let source: TopologyStage["source"] = "original";
    let nodes: TopologyNode[] = [];
    for (const node of chain) {
      if (node.type === "join") {
        const direct = [node.left, node.right].filter(
          (n): n is ShuffleNode<unknown> => n.type === "shuffle",
        );
        const names = new Set(direct.flatMap((n) => (n.topicName ? [n.topicName] : [])));
        // Preserve explicitly distinct topic contracts by adding a fan-in hop.
        const fuse = names.size <= 1;
        const topic =
          fuse && direct.length
            ? ([...names][0] ?? shuffleTopics.get(direct[0]!)!)
            : ChannelName(`${group}-join-${joins++}`);
        const channel = reserve(topic);
        for (const side of ["left", "right"] as const) {
          const input = node[side];
          const parent = fuse && input.type === "shuffle" ? input.parent : input;
          const keyFn = keyOf(parent);
          if (!keyFn) throw new TypeError("Distributed join requires keyBy on each input");
          plan(parent, { sink: channel, joinSide: side, keyFn, sinkNodes: [] });
        }
        source = channel;
      }
      if (node.type === "shuffle") {
        const channel = reserve(shuffleTopics.get(node)!);
        add({ source, nodes, sink: channel, keyFn: keyOf(node.parent), sinkNodes: [] });
        source = channel;
        nodes = [];
      } else nodes.push(node);
    }
    add({ source, nodes, ...output });
  }
  plan(compiled.sinks[0]!, { sink: "terminal", sinkNodes: compiled.sinks });
  const repartitionTopics = [...shuffleTopics.values()].filter((topic) => reserved.delete(topic));
  repartitionTopics.push(...reserved);
  return { stages, repartitionTopics };
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Collect all unique nodes by walking from sinks/nodes. */
function collectAllNodes(compiled: CompiledTopology): TopologyNode[] {
  const visited = new Set<TopologyNode>();
  function walk(node: TopologyNode) {
    if (visited.has(node)) return;
    visited.add(node);
    if ("parent" in node && node.parent) walk(node.parent as TopologyNode);
    if (node.type === "join") {
      walk(node.left);
      walk(node.right);
    }
  }
  for (const sink of compiled.sinks) walk(sink);
  for (const node of compiled.nodes) walk(node);
  return [...visited];
}

/** Build ordered parent chain from a node back to the source. */
function buildParentChain(node: TopologyNode): TopologyNode[] {
  const chain: TopologyNode[] = [];
  let current: TopologyNode | undefined = node;
  while (current) {
    chain.unshift(current); // prepend — source first
    current = "parent" in current ? current.parent : undefined;
  }
  return chain;
}

function keyOf(node: TopologyNode): ((value: unknown) => string) | undefined {
  if (node.type === "keyBy") return node.keyFn;
  if (node.type === "join") {
    const key = keyOf(node.left);
    return key && ((pair) => key((pair as { left: unknown }).left));
  }
  return "parent" in node ? keyOf(node.parent) : undefined;
}
