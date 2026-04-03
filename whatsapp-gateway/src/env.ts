import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const loadedFiles = new Set<string>();

function parseEnvValue(raw: string) {
  const trimmed = raw.trim();
  if (!trimmed) {
    return "";
  }
  if (
    (trimmed.startsWith('"') && trimmed.endsWith('"')) ||
    (trimmed.startsWith("'") && trimmed.endsWith("'"))
  ) {
    return trimmed.slice(1, -1).replace(/\\n/g, "\n");
  }
  return trimmed;
}

function loadEnvFile(filePath: string) {
  if (!existsSync(filePath) || loadedFiles.has(filePath)) {
    return;
  }
  const content = readFileSync(filePath, "utf8");
  for (const line of content.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith("#")) {
      continue;
    }
    const separatorIndex = trimmed.indexOf("=");
    if (separatorIndex <= 0) {
      continue;
    }
    const key = trimmed.slice(0, separatorIndex).trim();
    if (!key || process.env[key] !== undefined) {
      continue;
    }
    process.env[key] = parseEnvValue(trimmed.slice(separatorIndex + 1));
  }
  loadedFiles.add(filePath);
}

export function loadGatewayEnv() {
  const currentDir = path.dirname(fileURLToPath(import.meta.url));
  const gatewayDir = path.resolve(currentDir, "..");
  const backendDir = path.resolve(gatewayDir, "..");

  [
    path.join(gatewayDir, ".env.local"),
    path.join(gatewayDir, ".env"),
    path.join(backendDir, ".env.local"),
    path.join(backendDir, ".env"),
  ].forEach(loadEnvFile);
}
