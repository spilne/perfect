<script setup lang="ts">
import { onMounted, ref } from "vue";
import { withBase } from "vitepress";
import { orders, paidOrders } from "./paid-orders";

const limit = ref(2);
const result = ref<number[]>([]);
const failed = ref(false);
const max = orders.filter((order) => order.paid).length;

async function collect(count: number) {
  limit.value = count;
  failed.value = false;
  try {
    const ids = await paidOrders(count);
    if (count === limit.value) result.value = ids;
  } catch {
    if (count === limit.value) failed.value = true;
  }
}

onMounted(() => collect(limit.value));

function state(id: number) {
  const last = result.value.at(-1);
  if (failed.value || last === undefined) return "Waiting";
  if (id > last) return "Beyond limit";
  return result.value.includes(id) ? "Collected" : "Filtered";
}
</script>

<template>
  <div class="showcase">
    <section class="intro">
      <div>
        <div class="eyebrow">TypeScript effect runtime</div>
        <h1>Perfect<span>.</span></h1>
        <p>
          Cancel requests when a page fails, retry temporary errors and process streams one item at
          a time.
        </p>
        <div class="links">
          <a :href="withBase('/01-getting-started')"
            >Get started <span aria-hidden="true">→</span></a
          >
          <a :href="withBase('/06-concurrency#when-is-promise-all-enough')"
            >Compare with Promise.all</a
          >
        </div>
      </div>
      <img :src="withBase('/pearl.svg')" width="560" height="440" alt="" />
    </section>

    <section class="experiment" aria-labelledby="stream-title">
      <div class="eyebrow">Live example · Streams</div>
      <h2 id="stream-title">Take only what you need.</h2>
      <p>
        Filter out unpaid orders and collect the first few IDs. Change the limit to run the stream
        again.
      </p>
      <div class="split">
        <div class="source"><slot /></div>
        <div class="trace">
          <div class="options" role="group" aria-label="Number of paid orders">
            <code>.take({{ limit }})</code>
            <button v-for="n in max" :key="n" :aria-pressed="n === limit" @click="collect(n)">
              {{ n }}
            </button>
          </div>
          <div class="orders">
            <span v-for="order in orders" :key="order.id" :data-state="state(order.id)">
              <strong>{{ order.id }}</strong>
              <small>{{ order.paid ? "Paid" : "Unpaid" }}</small>
              <span class="sr-only">{{ state(order.id) }}</span>
            </span>
          </div>
          <div class="output" aria-live="polite">
            <span>Result</span>
            <code>{{
              failed
                ? "Run failed. Try again."
                : result.length
                  ? "[" + result.join(", ") + "]"
                  : "…"
            }}</code>
          </div>
        </div>
      </div>
      <div class="stream-links">
        <a class="more" :href="withBase('/09-streams')"
          >Run the full example <span aria-hidden="true">→</span></a
        >
        <a class="more" :href="withBase('/playground')"
          >Edit in the playground <span aria-hidden="true">→</span></a
        >
      </div>
    </section>
  </div>
</template>

<style scoped>
.sr-only {
  position: absolute;
  width: 1px;
  height: 1px;
  overflow: hidden;
  clip-path: inset(50%);
}
.showcase {
  --line: var(--vp-c-divider);
  --accent: var(--vp-c-brand-1);
}
.intro,
.split {
  display: grid;
  grid-template-columns: 1fr 1fr;
  align-items: center;
}
.intro {
  padding: 42px 0 46px;
}
.eyebrow,
.output span {
  color: var(--accent);
  font: 600 12px/1.5 var(--vp-font-family-mono);
  letter-spacing: 0.12em;
  text-transform: uppercase;
}
.intro h1,
.experiment h2 {
  font-family: var(--perfect-display);
  font-weight: 400;
  line-height: 1;
  padding: 0;
  border: 0;
  margin: 16px 0;
}
.intro h1 {
  font-size: clamp(88px, 10vw, 144px);
  letter-spacing: -0.075em;
}
.intro h1 span {
  color: var(--accent);
}
.showcase p {
  color: var(--vp-c-text-2);
  text-wrap: pretty;
}
.intro p {
  max-width: 470px;
  font-size: 20px;
  line-height: 1.55;
}
.intro img {
  margin: auto;
  width: 100%;
  height: auto;
}
.links {
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  margin-top: 30px;
}
.showcase a {
  text-decoration: none;
  font-weight: 600;
}
.links a {
  display: inline-flex;
  gap: 16px;
  align-items: center;
  border: 1px solid var(--line);
  border-radius: 30px;
  padding: 12px 22px;
  font-size: 15px;
  color: var(--vp-c-text-1);
}
.links a:first-child,
.options button[aria-pressed="true"] {
  color: var(--vp-c-bg);
  background: var(--accent);
  border-color: var(--accent);
}
.links a:hover,
.options button:hover {
  box-shadow: 0 0 0 3px var(--vp-c-brand-soft);
  border-color: var(--accent);
}
.experiment {
  border-top: 1px solid var(--line);
  padding: 46px 0 12px;
}
.experiment h2 {
  font-size: clamp(36px, 4vw, 55px);
  letter-spacing: -0.05em;
}
.experiment p {
  font-size: 17px;
}
.split {
  overflow: hidden;
  border: 1px solid var(--line);
  border-radius: 18px;
  margin: 26px 0 18px;
  background: var(--vp-c-bg-soft);
}
.source {
  min-width: 0;
}
.source :deep(div.language-ts) {
  margin: 0;
  border-radius: 0;
}
.source :deep(pre) {
  padding: 24px 0;
}
.source :deep(pre code) {
  font-size: 14px;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  line-height: 1.85;
}
.trace {
  display: grid;
  align-content: space-between;
  align-self: stretch;
  gap: 26px;
  padding: 26px 32px;
  background: var(--vp-c-bg);
}
.options,
.orders,
.output {
  display: flex;
  align-items: center;
  gap: 8px;
}
.options code,
.output code {
  font-size: 16px;
  color: var(--vp-c-text-1);
  background: transparent;
  padding: 0;
}
.options code {
  margin-right: auto;
}
.options button {
  border: 1px solid var(--line);
  font: 500 14px var(--vp-font-family-mono);
  width: 38px;
  height: 38px;
  border-radius: 50%;
}
.orders {
  justify-content: space-between;
  position: relative;
}
.orders::before {
  content: "";
  position: absolute;
  top: 22px;
  width: 100%;
  border-top: 1px dashed var(--vp-c-text-3);
}
.orders > span {
  position: relative;
  text-align: center;
}
.orders strong {
  display: grid;
  place-items: center;
  border-radius: 50%;
  width: 45px;
  height: 45px;
  font: 500 14px var(--vp-font-family-mono);
  background: var(--vp-c-bg);
  border: 1px solid var(--line);
  color: var(--vp-c-text-2);
  transition: background-color 0.18s;
}
.orders [data-state="Collected"] strong {
  background: var(--accent);
  border-color: var(--accent);
  color: var(--vp-c-bg);
}
.orders [data-state="Filtered"] strong {
  text-decoration: line-through;
  border-style: dashed;
}
.orders small {
  display: block;
  font-size: 12px;
  margin-top: 6px;
  color: var(--vp-c-text-2);
}
.output {
  gap: 20px;
  border-top: 1px solid var(--line);
  padding-top: 16px;
}
.stream-links {
  display: flex;
  flex-wrap: wrap;
  gap: 8px 24px;
}
.more:hover {
  text-decoration: underline;
}
@media (max-width: 870px) {
  .split {
    grid-template-columns: 1fr;
  }
  .intro p {
    font-size: 17px;
  }
  .links a {
    padding: 10px 16px;
    font-size: 14px;
    gap: 8px;
  }
}
@media (max-width: 700px) {
  .intro {
    grid-template-columns: 1fr;
    padding: 6px 0 36px;
    text-align: center;
  }
  .intro img {
    grid-row: 1;
    max-width: 265px;
  }
  .intro p {
    margin-inline: auto;
  }
  .links {
    justify-content: center;
    margin-top: 20px;
    gap: 8px;
  }
  .experiment {
    padding-top: 30px;
  }
  .trace {
    padding: 20px 12px;
    gap: 22px;
  }
  .options,
  .orders {
    gap: 3px;
  }
  .orders strong {
    width: 36px;
    height: 36px;
    font-size: 12px;
    margin: auto;
  }
  .orders::before {
    top: 18px;
  }
  .orders small {
    font-size: 10px;
  }
  .source :deep(pre code) {
    font-size: clamp(10px, 3.1vw, 12px);
    padding-inline: 12px;
  }
  .output {
    gap: 8px;
    flex-wrap: wrap;
  }
}
</style>
