/**
 * Write `public/licenses.txt`: the name and the license text of every npm package that the
 * app uses. The browser bundle contains code from them, and their licenses ask for this.
 */
import { execFileSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";

const list = execFileSync(process.execPath, [process.env.npm_execpath, "licenses", "list", "--prod", "--json"], {
  encoding: "utf8",
  maxBuffer: 1 << 26,
});

const parts = Object.values(JSON.parse(list))
  .flat()
  .sort((a, b) => a.name.localeCompare(b.name))
  .map(({ name, versions, license, homepage, paths }) => {
    const folder = paths.find((folder) => existsSync(folder));
    const files = folder ? readdirSync(folder).filter((file) => /^(licen[cs]e|notice|copying|third.?party)/i.test(file)) : [];
    const texts = files.map((file) => readFileSync(path.join(folder, file), "utf8").trim());
    return [`${name} ${versions.join(", ")} (${license})`, homepage, ...texts].filter(Boolean).join("\n\n");
  });

writeFileSync("public/licenses.txt", parts.join(`\n\n${"-".repeat(80)}\n\n`) + "\n");
console.log(`Wrote the licenses of ${parts.length} packages to public/licenses.txt`);
