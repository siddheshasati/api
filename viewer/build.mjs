// Builds the React app into dist/: one JavaScript file, one stylesheet and index.html.
//   npm install          (once)
//   npm run build        (after changing anything in src/)
import { build, context } from "esbuild";
import { copyFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";

const watch = process.argv.includes("--watch");
mkdirSync("dist", { recursive: true });
const version = Date.now().toString(36);
writeFileSync("dist/index.html", readFileSync("index.html", "utf8").replaceAll("__VERSION__", version));
copyFileSync("src/styles.css", "dist/app.css");
// The API page (/docs, FastAPI server only) uses these when present, so it works without the internet.
const swagger = "node_modules/swagger-ui-dist";
if (existsSync(swagger)) {
  mkdirSync("dist/swagger", { recursive: true });
  for (const f of ["swagger-ui-bundle.js", "swagger-ui.css"]) copyFileSync(`${swagger}/${f}`, `dist/swagger/${f}`);
}
const options = {
  entryPoints: ["src/main.jsx"], bundle: true, outfile: "dist/app.js", format: "iife", target: ["es2020"],
  minify: !watch, sourcemap: watch, jsx: "automatic", loader: { ".js": "jsx" },
  define: { "process.env.NODE_ENV": watch ? '"development"' : '"production"' }, logLevel: "info",
};
if (watch) {
  const ctx = await context(options);
  await ctx.watch();
} else {
  await build(options);
}
