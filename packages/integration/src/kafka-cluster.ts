import { execFile } from "node:child_process";
import { writeFile } from "node:fs/promises";
import { connect, createServer, type Socket } from "node:net";
import { join } from "node:path";
import { promisify } from "node:util";
import { randomBytes } from "node:crypto";

const ids = [1, 2, 3];
const host = "127.0.0.1";

async function listen(server: ReturnType<typeof createServer>, port = 0) {
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject).listen(port, host, () => {
      server.off("error", reject);
      resolve();
    });
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected TCP address");
  return address.port;
}

// Keep a direct listener for independent publication and checkpoint inspection
// while the proxies cut every advertised worker connection.
export async function withCluster(
  run: (cluster: {
    direct: string[];
    workers: string[];
    isolate: (enabled: boolean) => void;
    offline: (id: number, check: () => Promise<void>) => Promise<void>;
  }) => Promise<void>,
) {
  const [, , dir, project] = process.argv;
  if (!dir || !project || !/^perfect-kafka-[a-z0-9]+$/.test(project))
    throw new Error("Use bun run test:cluster to provision an isolated project");
  const compose = (...args: string[]) =>
    promisify(execFile)("docker", ["compose", "-p", project, ...args], {
      cwd: dir,
      timeout: 180000,
    });
  const servers: ReturnType<typeof createServer>[] = [];
  const sockets = new Set<Socket>();
  let isolated = false;
  const isolate = (enabled: boolean) => {
    isolated = enabled;
    if (enabled) for (const socket of sockets) socket.destroy();
  };
  const reservations: ReturnType<typeof createServer>[] = [];
  const reservePort = () => {
    const server = createServer();
    reservations.push(server);
    return listen(server);
  };
  const direct: string[] = [];
  const workers: string[] = [];
  const services: Record<string, unknown> = {};
  const cluster = randomBytes(16).toString("base64url");
  let configured = false;
  try {
    for (const id of ids) {
      const port = await reservePort();
      const proxy = createServer((client) => {
        if (isolated) return client.destroy();
        const upstream = connect(port, host);
        for (const socket of [client, upstream]) {
          sockets.add(socket);
          socket.on("error", () => socket.destroy());
          socket.once("close", () => {
            sockets.delete(socket);
            client.destroy();
            upstream.destroy();
          });
        }
        client.pipe(upstream).pipe(client);
      });
      servers.push(proxy);
      const advertised = await listen(proxy);

      workers.push(host + ":" + advertised);
      const admin = await reservePort();
      direct.push(host + ":" + admin);
      services["broker" + id] = {
        image: "confluentinc/cp-kafka:8.2.2",
        cpus: 1,
        mem_limit: "1g",
        ports: [host + ":" + port + ":9093", host + ":" + admin + ":9094"],
        environment: {
          CLUSTER_ID: cluster,
          KAFKA_NODE_ID: id,
          KAFKA_PROCESS_ROLES: "broker,controller",
          KAFKA_CONTROLLER_QUORUM_VOTERS: ids.map((i) => i + "@broker" + i + ":9095").join(","),
          KAFKA_CONTROLLER_LISTENER_NAMES: "CTRL",
          KAFKA_INTER_BROKER_LISTENER_NAME: "INTERNAL",
          KAFKA_LISTENER_SECURITY_PROTOCOL_MAP:
            "CTRL:PLAINTEXT,INTERNAL:PLAINTEXT,CLIENT:PLAINTEXT,DIRECT:PLAINTEXT",
          KAFKA_LISTENERS: "INTERNAL://:9092,CLIENT://:9093,DIRECT://:9094,CTRL://:9095",
          KAFKA_ADVERTISED_LISTENERS: [
            `INTERNAL://broker${id}:9092`,
            `CLIENT://${host}:${advertised}`,
            `DIRECT://${host}:${admin}`,
          ].join(","),
          KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3,
          KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS: 1,
          KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0,
          KAFKA_HEAP_OPTS: "-Xms256m -Xmx512m -XX:ActiveProcessorCount=2",
        },
      };
    }
    await writeFile(join(dir, "compose.yaml"), JSON.stringify({ services }));
    for (const server of reservations.splice(0)) server.close();
    configured = true;
    await compose("up", "-d");
    await run({
      direct,
      workers,
      isolate,
      offline: async (id, check) => {
        if (!ids.includes(id)) throw new Error("Unknown leader " + id);
        const service = "broker" + id;
        // A stopped broker refuses connections. Leave accepted socket resets
        // to the separate network isolation phase.
        const proxy = servers[id - 1]!;
        const address = proxy.address();
        if (!address || typeof address === "string") throw new Error("Missing broker proxy");
        const reset = process.env.KAFKA_RESET_PROXY === "1";
        if (!reset) proxy.close();
        await compose("stop", "-t", "10", service);
        try {
          await check();
        } finally {
          await compose("start", service);
          if (!reset) await listen(proxy, address.port);
        }
      },
    });
  } catch (error) {
    if (configured)
      console.error((await compose("logs", "--tail", "12").catch(() => null))?.stdout);
    throw error;
  } finally {
    isolate(true);
    for (const server of [...servers, ...reservations]) server.close();
  }
}
