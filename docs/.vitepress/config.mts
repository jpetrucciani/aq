import { execSync } from "node:child_process";
import footnote from "markdown-it-footnote";
import { defineConfig } from "vitepress";

function repositoryUrlFromGitRemote(): string | null {
  try {
    const remote = execSync("git config --get remote.origin.url", {
      stdio: ["ignore", "pipe", "ignore"],
    })
      .toString()
      .trim();
    if (!remote) {
      return null;
    }

    if (remote.startsWith("https://github.com/")) {
      return remote.replace(/\.git$/, "");
    }

    const sshMatch = remote.match(/^git@github\.com:(.+?)(?:\.git)?$/);
    if (sshMatch) {
      return `https://github.com/${sshMatch[1]}`;
    }

    const sshUrlMatch = remote.match(/^ssh:\/\/git@github\.com\/(.+?)(?:\.git)?$/);
    if (sshUrlMatch) {
      return `https://github.com/${sshUrlMatch[1]}`;
    }

    return null;
  } catch {
    return null;
  }
}

function normalizeBasePath(basePath: string | undefined): string {
  const trimmed = basePath?.trim();
  if (!trimmed || trimmed === "/") {
    return "/";
  }

  const withLeadingSlash = trimmed.startsWith("/") ? trimmed : `/${trimmed}`;
  return withLeadingSlash.endsWith("/")
    ? withLeadingSlash
    : `${withLeadingSlash}/`;
}

const siteBasePath = normalizeBasePath(process.env.DOCS_BASE_PATH);
const iconHref = `${siteBasePath}aq-mark.svg`;
const repositoryUrl = process.env.GITHUB_REPOSITORY
  ? `https://github.com/${process.env.GITHUB_REPOSITORY}`
  : repositoryUrlFromGitRemote() ?? "https://github.com/jpetrucciani/aq";

export default defineConfig({
  title: "aq",
  description:
    "Fast jq-compatible CLI for JSON, JSONL, YAML, TOML, CSV, TSV, tables, and Starlark scripting",
  base: siteBasePath,
  head: [
    ["link", { rel: "icon", type: "image/svg+xml", href: iconHref }],
    ["link", { rel: "shortcut icon", href: iconHref }],
    ["meta", { name: "theme-color", content: "#12313a" }],
    ["meta", { property: "og:type", content: "website" }],
    ["meta", { property: "og:site_name", content: "aq" }],
    ["meta", { property: "og:title", content: "aq — Universal data query tool" }],
    [
      "meta",
      {
        property: "og:description",
        content:
          "Fast jq-compatible CLI for JSON, JSONL, YAML, TOML, CSV, TSV, tables, and Starlark scripting.",
      },
    ],
    ["meta", { name: "twitter:card", content: "summary" }],
  ],
  cleanUrls: true,
  lastUpdated: true,
  ignoreDeadLinks: false,
  markdown: {
    config(md) {
      md.use(footnote);
    },
  },
  themeConfig: {
    logo: {
      src: "/aq-mark.svg",
      alt: "aq",
    },
    outline: {
      level: [2, 3],
      label: "On this page",
    },
    nav: [
      { text: "Guide", link: "/" },
      { text: "CLI", link: "/cli" },
      { text: "Performance", link: "/performance" },
      { text: "jq Compatibility", link: "/jq-compatibility" },
      { text: "Starlark", link: "/starlark" },
    ],
    sidebar: [
      {
        text: "Overview",
        items: [
          { text: "Introduction", link: "/" },
          { text: "CLI Reference", link: "/cli" },
          { text: "Performance", link: "/performance" },
          { text: "jq Compatibility", link: "/jq-compatibility" },
          { text: "Starlark", link: "/starlark" },
        ],
      },
    ],
    editLink: {
      pattern: `${repositoryUrl}/edit/main/docs/:path`,
      text: "Edit this page on GitHub",
    },
    search: {
      provider: "local",
    },
    socialLinks: [{ icon: "github", link: repositoryUrl }],
    footer: {
      message: "Structured querying, rewriting, and Starlark scripting across common data formats.",
      copyright: "Released under the MIT License.",
    },
  },
});
