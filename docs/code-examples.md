# Checking code examples

The documentation check reads fenced examples directly from the [README](../README.md), migration guide, contributing guide, changelog and Markdown files in this directory. The packed runner executes standalone README examples and runs Vitest examples in a separate consumer project.

Run `npm run check:links` to validate local links and headings in every tracked or packaged Markdown file. Links to this repository's `main` branch are checked against the local `origin/main` reference; the command says so when it has to skip them.

The scheduled `npm run check:links:external` check spaces requests to each site one second apart. HTTP 429 means the checker reached the rate limit. The check fails and lists the unchecked link. Wait for the limit to clear before running it again.

| Class | Validation |
| --- | --- |
| `executed` | The complete module runs in a fresh Node process against the extracted `npm pack` tarball. Exported handlers are defined, not automatically invoked. |
| `syntax` | JavaScript parses with Acorn; TypeScript is type-checked; Svelte compiles in runes mode; JSON and YAML parse. Browser snippets using standard browser globals and blocks with application-provided identifiers stay here instead of running under Node. |
| `tutorial` | Code with application imports is parsed, package imports and immediate imported members are checked, and TypeScript is type-checked with application import shims. It needs the surrounding application to run. |
| `fragment` | An explicitly marked handler-body excerpt cannot parse as a standalone module. The marker explains its context, so readers know where it belongs. |
| `command` | Shell and SQL commands are reviewed instructions requiring their stated environment; the documentation check does not execute them. |
| `config` | Dockerfile, INI, and nginx configuration excerpts are reviewed, not executed. JSON and YAML use the syntax path instead. |
| `output` | Console output and directory listings are reviewed reference material. |

Package imports and immediate member accesses in compilable code are checked against the public TypeScript declarations, including re-exports. JavaScript argument types and application behavior are not inferred by the syntax check. The packed runner uses the lockfile-resolved dependency tree and imports this package from its tarball rather than the source checkout.

Run `npm run check:docs-code` for classification and compiler checks, or `npm run verify:docs` to include packed execution. The normal test suite includes both.

Put an exception marker immediately above its fence:

- `<!-- doc-code: fragment reason="Handler body; return exits the enclosing hook" -->` for an intentional excerpt that cannot parse on its own. Prefer a complete example when possible.
- `<!-- doc-code: no-run reason="external-service: Redis must be running" -->` for code that parses but needs a service. The other reason prefixes are `requires-browser` and `app-context`; describe the missing environment after the prefix.
- `<!-- doc-code: ambient names="event,locals" -->` for identifiers supplied by the surrounding application. In standalone README examples, import or declare every other name.
