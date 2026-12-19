<script setup lang="ts">
import { computed, onMounted, ref } from "vue";
import { compareRequests } from "../../../packages/core/examples/_cancel-requests";
import source from "../../../packages/core/examples/_cancel-requests.ts?raw";

const methods = [
  { key: "promises", label: "Promise.all" },
  { key: "effects", label: "Perfect’s all" },
  { key: "controlled", label: "With controller" },
] as const;
const denied = ref(true);
const result = ref<Awaited<ReturnType<typeof compareRequests>>>();
const busy = ref(false);
const message = ref("");
const standalone = source
  .replace('"../src"', '"@spilne/perfect-core"')
  .replace(/^\/\/ #.*region .*\n/gm, "");

const example = computed(
  () => standalone + `\nconsole.log(await compareRequests(${denied.value}));`,
);

async function copy() {
  try {
    await navigator.clipboard.writeText(example.value);
    message.value = "Copied";
  } catch {
    message.value = "Select the code below to copy";
  }
}

async function run(fail: boolean) {
  denied.value = fail;
  busy.value = true;
  message.value = "";
  try {
    result.value = await compareRequests(fail);
  } finally {
    busy.value = false;
  }
}

onMounted(() => run(true));
</script>

<template>
  <section class="experiment" aria-label="Cancellation experiment">
    <div class="options" role="group" aria-label="Profile response">
      <button
        v-for="fail in [true, false]"
        :key="String(fail)"
        :disabled="busy"
        :aria-pressed="denied === fail"
        @click="run(fail)"
      >
        {{ fail ? "Profile fails" : "Profile loads" }}
      </button>
    </div>
    <div class="trial" v-for="{ key: row, label } in methods" :key="row">
      <details v-if="row === 'controlled'">
        <summary>Get the same cancellation with AbortController</summary>
        <slot name="controlled" />
        <div v-if="result" class="outcome" aria-live="polite">
          <span>{{ label }}</span>
          <strong>Posts {{ result.controlled.atReturn.toLowerCase() }}</strong>
        </div>
      </details>
      <slot v-else :name="row" />
      <div v-if="row !== 'controlled'" class="outcome" aria-live="polite">
        <span>{{ label }}</span>
        <strong v-if="result"
          >Posts
          {{
            result[row].atReturn === "Running"
              ? "still running"
              : result[row].atReturn.toLowerCase()
          }}</strong
        >
      </div>
    </div>
    <details class="full">
      <summary>Run the experiment locally</summary>
      <p>
        Install with <code>bun add @spilne/perfect-core</code>. Save as <code>requests.ts</code> and
        run <code>bun requests.ts</code>.
      </p>
      <button class="copy-example" @click="copy">{{ message || "Copy full example" }}</button>
      <pre><code>{{ example }}</code></pre>
    </details>
  </section>
</template>

<style scoped>
.experiment {
  margin: 1.5rem 0;
  border: 1px solid var(--vp-c-divider);
  border-radius: 14px;
  overflow: hidden;
}
.options,
.outcome {
  display: flex;
  gap: 8px;
  align-items: center;
  flex-wrap: wrap;
  padding: 12px 16px;
}
button {
  border-radius: 20px;
  padding: 6px 12px;
  font-size: 14px;
  font-weight: 600;
}
.copy-example {
  margin: 12px 16px 0;
}
.copy-example,
button[aria-pressed="true"] {
  background: var(--vp-c-brand-1);
  color: var(--vp-c-bg);
}
.trial :deep(div[class*="language-"]) {
  margin: 0;
  border-radius: 0;
}
.trial :deep(pre) {
  padding: 12px 0;
}
.trial :deep(pre code) {
  padding: 0 16px;
  font-size: 13px;
  line-height: 1.65;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  min-width: 0;
}
.outcome {
  justify-content: space-between;
  font-size: 14px;
}
.outcome strong {
  color: var(--vp-c-brand-1);
}
details {
  border-top: 1px solid var(--vp-c-divider);
}
summary {
  cursor: pointer;
  font-weight: 600;
  padding: 12px 16px;
}
.full pre {
  overflow: auto;
  margin: 12px 16px;
}
.full p {
  margin: 0 16px;
}
</style>
