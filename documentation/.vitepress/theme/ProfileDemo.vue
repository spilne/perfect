<script setup lang="ts">
import { onMounted, ref } from "vue";
import { api, optionalPosts, profilePage } from "../../../packages/http/examples/_profile-page";

const cases = [
  {
    id: 7,
    label: "All healthy",
    note: "Both requests succeed. Either approach renders the full profile.",
  },
  {
    id: 9,
    label: "Posts offline",
    note: "Posts return 503. Only the second page can still show Ada’s name.",
  },
  {
    id: 8,
    label: "Private profile",
    note: "The API returns 403. The first page handles that status explicitly. The second uses a generic fallback.",
  },
];
const selected = ref(cases[1]!);
const required = ref("…");
const optional = ref("…");

async function show(example: (typeof cases)[number]) {
  selected.value = example;
  api.resetCalls();
  const result = await profilePage(api, example.id).runExit();
  const partial = await optionalPosts(api, example.id).run();
  if (selected.value.id !== example.id) return;
  required.value = result._tag === "Success" ? result.value : "Page failed";
  optional.value = partial;
}

onMounted(() => show(selected.value));
</script>

<template>
  <div class="demo">
    <div class="controls" role="group" aria-label="Mock API response">
      <button
        v-for="example in cases"
        :key="example.id"
        :aria-pressed="selected.id === example.id"
        @click="show(example)"
      >
        {{ example.label }}
      </button>
    </div>
    <div aria-live="polite">
      <div class="results">
        <div>
          <code>all</code><strong>{{ required }}</strong>
        </div>
        <div>
          <code>allSettled</code><strong>{{ optional }}</strong>
        </div>
      </div>
      <p>{{ selected.note }}</p>
    </div>
  </div>
</template>

<style scoped>
.demo {
  margin: 22px 0;
  border: 1px solid var(--vp-c-divider);
  border-radius: 16px;
  overflow: hidden;
}
.controls {
  display: flex;
  gap: 6px;
  flex-wrap: wrap;
  padding: 14px;
  background: var(--vp-c-bg-soft);
}
.controls button {
  border-radius: 20px;
  padding: 7px 13px;
  color: var(--vp-c-text-2);
  font-weight: 600;
  font-size: 14px;
}
.controls button:hover {
  background: var(--vp-c-brand-soft);
}
.controls button[aria-pressed="true"] {
  background: var(--vp-c-brand-1);
  color: var(--vp-c-bg);
}
.results {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(230px, 100%), 1fr));
}
.results div {
  padding: 20px;
}
.results strong {
  display: block;
  font: 500 24px/1.3 var(--perfect-display);
  margin-top: 12px;
}
.demo p {
  border-top: 1px solid var(--vp-c-divider);
  color: var(--vp-c-text-2);
  margin: 0;
  padding: 14px 20px;
  font-size: 15px;
  line-height: 1.6;
}
</style>
