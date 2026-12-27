<script setup lang="ts">
import { computed, onMounted, ref } from "vue";
import { api, optionalPosts, profilePage } from "../../../packages/http/examples/_profile-page";
import source from "../../../packages/http/examples/_profile-page.ts?raw";

const cases = [
  { id: 7, state: "healthy", label: "All healthy", user: "200 · Ada", posts: "200 · 2 posts" },
  { id: 9, state: "offline", label: "Posts offline", user: "200 · Ada", posts: "503 · Offline" },
  {
    id: 8,
    state: "private",
    label: "Private profile",
    user: "403 · Private",
    posts: "403 · Private",
  },
];
const selected = ref(cases[1]!);
const required = ref("…");
const optional = ref("…");
const copied = ref("");
const fullCode = computed(
  () =>
    source.replace('"../src"', '"@spilne/perfect-http"').replace(/^\/\/ #.*region .*\n/gm, "") +
    `\nconst id = ${selected.value.id};\nconsole.log(await profilePage(api, id).run());\nconsole.log(await optionalPosts(api, id).run());`,
);

async function copy() {
  try {
    await navigator.clipboard.writeText(fullCode.value);
    copied.value = "Copied";
  } catch {
    copied.value = "Select the code below to copy";
  }
}

async function show(example: (typeof cases)[number]) {
  selected.value = example;
  copied.value = "";
  required.value = optional.value = "…";
  api.resetCalls();
  const result = await profilePage(api, example.id).run();
  const partial = await optionalPosts(api, example.id).run();
  if (selected.value.id !== example.id) return;
  required.value = result;
  optional.value = partial;
}

onMounted(() => show(selected.value));
</script>

<template>
  <div class="demo" :data-state="selected.state">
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
    <div class="responses">
      <span
        >User <b>{{ selected.user }}</b></span
      >
      <span
        >Posts <b>{{ selected.posts }}</b></span
      >
    </div>
    <div class="example required">
      <div class="title">Require both requests</div>
      <slot name="required" />
      <div class="output" aria-live="polite">
        Page shows <strong>{{ required }}</strong>
      </div>
    </div>
    <div class="example optional">
      <div class="title">Keep the profile if posts fail</div>
      <slot name="optional" />
      <div class="output" aria-live="polite">
        Page shows <strong>{{ optional }}</strong>
      </div>
    </div>
    <details>
      <summary>Full runnable example with mock data</summary>
      <p>
        Install <code>bun add @spilne/perfect-core @spilne/perfect-http zod</code>. Save this as
        <code>profile.ts</code> and run <code>bun profile.ts</code>.
      </p>
      <button class="copy-all" @click="copy">{{ copied || "Copy full example" }}</button>
      <pre><code>{{ fullCode }}</code></pre>
    </details>
  </div>
</template>

<style scoped>
.demo {
  margin: 20px 0;
  border: 1px solid var(--vp-c-divider);
  border-radius: 14px;
  overflow: hidden;
}
.controls,
.responses,
.output {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
}
.controls {
  padding: 12px 14px;
  background: var(--vp-c-bg-soft);
}
button {
  border-radius: 20px;
  padding: 6px 12px;
  font-size: 14px;
  font-weight: 600;
}
button:hover {
  background: var(--vp-c-brand-soft);
}
button[aria-pressed="true"],
.copy-all {
  background: var(--vp-c-brand-1);
  color: var(--vp-c-bg);
}
.responses,
.output {
  padding: 10px 18px;
  gap: 4px 20px;
  font-size: 14px;
  color: var(--vp-c-text-2);
}
.responses b {
  margin-left: 4px;
  color: var(--vp-c-text-1);
}
.example,
details {
  border-top: 1px solid var(--vp-c-divider);
}
.title {
  padding: 12px 18px 8px;
  font-weight: 600;
}
.example :deep(div[class*="language-"]) {
  margin: 0;
  border-radius: 0;
}
.example :deep(pre) {
  padding: 10px 0;
}
.example :deep(pre code) {
  padding: 0 16px;
  font-size: 13px;
  line-height: 1.65;
}
[data-state="healthy"] .required :deep(.line:nth-child(3)),
[data-state="offline"] .required :deep(.line:nth-child(4)),
[data-state="private"] .required :deep(.line:nth-child(4)),
[data-state="healthy"] .optional :deep(.line:nth-child(6)),
[data-state="offline"] .optional :deep(.line:nth-child(5)),
[data-state="private"] .optional :deep(.line:nth-child(3)) {
  background: var(--vp-c-brand-soft);
  box-shadow: -3px 0 var(--vp-c-brand-1);
  box-decoration-break: clone;
}
.output strong {
  color: var(--vp-c-brand-1);
  font-size: 16px;
}
details {
  padding: 14px 18px;
}
summary {
  cursor: pointer;
  font-weight: 600;
}
details pre {
  overflow: auto;
  margin-top: 12px;
}
details pre code {
  padding: 0;
  font-size: 13px;
}
@media (max-width: 560px) {
  .controls {
    gap: 3px;
    padding: 8px 4px;
  }
  .controls button {
    padding: 5px 7px;
    font-size: 12px;
  }
  .example :deep(pre code) {
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    min-width: 0;
  }
}
</style>
