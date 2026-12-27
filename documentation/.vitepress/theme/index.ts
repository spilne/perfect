import DefaultTheme from "vitepress/theme";
import "./brand.css";
import { useData, type Theme } from "vitepress";
import { h } from "vue";
import SyntaxTabs from "./SyntaxTabs.vue";
import SyntaxToggle from "./SyntaxToggle.vue";
import PerfectPlayground from "./PerfectPlayground.vue";

export default {
  extends: DefaultTheme,
  Layout: () =>
    h(DefaultTheme.Layout, null, {
      "nav-bar-content-after": () =>
        useData().frontmatter.value.layout === "home" ? null : h(SyntaxToggle),
    }),
  enhanceApp({ app }) {
    app.component("SyntaxTabs", SyntaxTabs);
    app.component("PerfectPlayground", PerfectPlayground);
  },
} satisfies Theme;
