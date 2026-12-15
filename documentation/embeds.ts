export function rewriteEmbeddedExamples(
  markdown: string,
  render: (reference: { file: string; region: string }) => string,
): string {
  const embeds =
    /<!-- @embed (?<file>[^#\s]+)#(?<region>[^\s]+) -->\s*\r?\n```[a-z]*\r?\n[\s\S]*?\r?\n```\s*\r?\n<!-- @end -->/g;
  const matches = [...markdown.matchAll(embeds)];
  const starts = [...markdown.matchAll(/<!--\s*@embed\b/g)].length;
  const ends = [...markdown.matchAll(/<!--\s*@end\b/g)].length;
  if (matches.length !== starts || starts !== ends) {
    throw new Error("Malformed example embed: expected @embed, a fenced code block, and @end");
  }
  return markdown.replace(embeds, (...args) => {
    const reference = args[args.length - 1] as { file: string; region: string };
    const code = render(reference);
    return `<!-- @embed ${reference.file}#${reference.region} -->\n\n\`\`\`ts\n${code}\n\`\`\`\n\n<!-- @end -->`;
  });
}
export function identifiersIn(code: string): Set<string> {
  const identifiers = new Set<string>();
  // Tokenize strings before comments so https:// cannot erase the next line.
  // Keep template tokens conservatively: interpolations may reference imports.
  const tokens =
    /"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`|\/\/[^\n]*|\/\*[\s\S]*?\*\/|[A-Za-z_$][A-Za-z0-9_$]*/g;
  for (const [token] of code.matchAll(tokens)) {
    if (token.startsWith('"') || token.startsWith("'") || token.startsWith("/")) continue;
    for (const [identifier] of token.matchAll(/[A-Za-z_$][A-Za-z0-9_$]*/g))
      identifiers.add(identifier);
  }
  return identifiers;
}

/**
 * Split `assertEq(actual, expected)` at the top-level comma.
 * Returns `[actual, expected]` if found, else `null`.
 * Walks paren/bracket/brace depth and skips quoted strings.
 */
function splitArgs(argsSource: string): [string, string] | null {
  let depth = 0;
  let inString: string | null = null;
  for (let i = 0; i < argsSource.length; i++) {
    const ch = argsSource[i]!;
    if (inString) {
      if (ch === "\\") {
        i++;
        continue;
      }
      if (ch === inString) inString = null;
      continue;
    }
    if (ch === '"' || ch === "'" || ch === "`") {
      inString = ch;
      continue;
    }
    if (ch === "(" || ch === "[" || ch === "{") depth++;
    else if (ch === ")" || ch === "]" || ch === "}") depth--;
    else if (ch === "," && depth === 0) {
      return [argsSource.slice(0, i).trim(), argsSource.slice(i + 1).trim()];
    }
  }
  return null;
}

export function rewriteAsserts(code: string): string {
  const out: string[] = [];
  const lines = code.split("\n");
  for (let index = 0; index < lines.length; index++) {
    let line = lines[index]!;
    const open = line.match(/^(\s*)assert(Eq|Contains)\(/);
    if (!open) {
      out.push(line);
      continue;
    }
    const indent = open[1]!;
    const contains = open[2] === "Contains";
    const start = open[0].length;
    // Walk to the matching close paren so we can keep any trailing comment.
    let depth = 1;
    let inString: string | null = null;
    let i = start;
    for (; depth > 0; i++) {
      if (i >= line.length) {
        if (index + 1 === lines.length) break;
        line += "\n" + lines[++index]!;
      }
      const ch = line[i]!;
      if (inString) {
        if (ch === "\\") {
          i++;
          continue;
        }
        if (ch === inString) inString = null;
        continue;
      }
      if (ch === '"' || ch === "'" || ch === "`") inString = ch;
      else if (ch === "(") depth++;
      else if (ch === ")") depth--;
    }
    if (depth !== 0) {
      out.push(line);
      continue;
    }
    const inner = line.slice(start, i - 1);
    const trailing = line.slice(i);
    const trailingComment = trailing.match(/\/\/.*$/)?.[0] ?? "";
    const split = splitArgs(inner);
    if (!split) {
      out.push(line);
      continue;
    }
    const [actual, expected] = split;
    // Trim a trailing third arg (assertion message) — assertEq's optional msg.
    const expectedClean = (() => {
      const s = splitArgs(expected);
      return (s ? s[0] : expected).replace(/\n\s*/g, " ");
    })();
    if (trailingComment) out.push(`${indent}${trailingComment}`);
    out.push(
      contains
        ? `${indent}console.log(${actual}); // contains ${expectedClean}`
        : `${indent}console.log(${actual}); // → ${expectedClean}`,
    );
  }
  return out.join("\n");
}
