import { execArgv } from "./process.js";
import { REDACTED } from "./redact.js";

export const HEM_TOKEN_ENV = "VALHALL_HEM_TOKEN";
export const HEM_TOMBSTONE_PREFIX = "hem-tombstone:";
const HEM_TIMEOUT_MS = 5_000;
const SECRET_TTL_MS = 5 * 60_000;
const FAILURE_TTL_MS = 30_000;
const FRESH_RESOLVE_INTERVAL_MS = 60_000;
const HEM_REF_RE = /^hem:([A-Za-z0-9._-]+(?:\/[A-Za-z0-9._-]+)*)#([A-Za-z0-9._-]+)$/;
const SECRET_PLACEHOLDER_RE = /\{\{secret:((?:env|hem):[^{}\s]+)\}\}/g;

export type SecretErrorCode =
  | "invalid_ref"
  | "env_unset"
  | "hem_token_unset"
  | "hem_unavailable"
  | "hem_failed"
  | "hem_timeout"
  | "hem_approval_pending"
  | "hem_empty"
  | "hem_tombstoned"
  | "invalid_value";

export class SecretError extends Error {
  constructor(
    readonly ref: string,
    readonly code: SecretErrorCode,
    message: string,
  ) {
    super(message);
    this.name = "SecretError";
  }
}

type CacheEntry = { at: number; value?: string; error?: SecretError; pending?: Promise<string> };

const cache = new Map<string, CacheEntry>();
const lastFreshResolve = new Map<string, number>();

export function isSecretRef(value: string): boolean {
  return value.startsWith("env:") || value.startsWith("hem:");
}

export function isHemRef(value: string): boolean {
  return value.startsWith("hem:");
}

export function parseHemRef(ref: string): { path: string; field: string } {
  const match = HEM_REF_RE.exec(ref);
  if (!match) throw new SecretError(ref, "invalid_ref", `Invalid hem ref ${ref}: expected hem:<path>#<field>`);
  return { path: match[1], field: match[2] };
}

export function resolveEnvSecret(value: string): string {
  if (isHemRef(value)) throw new SecretError(value, "invalid_ref", `hem: refs are not supported here (${value})`);
  if (!value.startsWith("env:")) return value;
  const envName = value.slice("env:".length);
  const secret = process.env[envName];
  if (!secret) throw new SecretError(value, "env_unset", `Secret env var is not set: ${envName}`);
  return secret;
}

export async function resolveSecret(value: string): Promise<string> {
  if (!isHemRef(value)) return resolveEnvSecret(value);
  const cached = cache.get(value);
  if (cached?.pending) return cached.pending;
  if (cached && cached.value !== undefined && Date.now() - cached.at < SECRET_TTL_MS) return cached.value;
  if (cached?.error && Date.now() - cached.at < FAILURE_TTL_MS) throw cached.error;
  return readThroughHem(value);
}

export async function resolveSecretFresh(value: string): Promise<string | null> {
  if (!isHemRef(value)) return null;
  const last = lastFreshResolve.get(value);
  if (last !== undefined && Date.now() - last < FRESH_RESOLVE_INTERVAL_MS) return null;
  lastFreshResolve.set(value, Date.now());
  const pending = cache.get(value)?.pending;
  return (pending ?? readThroughHem(value)).catch(() => null);
}

export function invalidateSecret(ref: string): void {
  cache.delete(ref);
}

export function clearSecretCache(): void {
  cache.clear();
  lastFreshResolve.clear();
}

export type ResolvedHeaders = { headers: Record<string, string>; hemRefs: string[]; secretValues: string[] };

export async function resolveSecretHeaders(headers: Record<string, string> | undefined): Promise<ResolvedHeaders> {
  const resolved: Record<string, string> = {};
  const hemRefs = new Set<string>();
  const secretValues = new Set<string>();
  const resolveHeaderSecret = async (ref: string) => {
    if (isHemRef(ref)) hemRefs.add(ref);
    const secret = await resolveSecret(ref);
    if (/[\r\n\0]/.test(secret)) throw new SecretError(ref, "invalid_value", `${ref} contains characters that are not allowed in a header`);
    secretValues.add(secret);
    return secret;
  };
  for (const [name, value] of Object.entries(headers ?? {})) {
    if (isSecretRef(value)) {
      resolved[name] = await resolveHeaderSecret(value);
      continue;
    }
    const refs = [...value.matchAll(SECRET_PLACEHOLDER_RE)].map((match) => match[1]);
    if (refs.length === 0) {
      resolved[name] = value;
      continue;
    }
    const values = new Map<string, string>();
    for (const ref of refs) {
      if (!values.has(ref)) values.set(ref, await resolveHeaderSecret(ref));
    }
    resolved[name] = value.replace(SECRET_PLACEHOLDER_RE, (_literal, ref: string) => values.get(ref) ?? "");
  }
  return { headers: resolved, hemRefs: [...hemRefs], secretValues: [...secretValues] };
}

export function redactSecretValues(text: string, secretValues: readonly string[]): string {
  let out = text;
  for (const secret of secretValues) if (secret) out = out.split(secret).join(REDACTED);
  return out;
}

function readThroughHem(ref: string): Promise<string> {
  const owns = () => cache.get(ref)?.pending === pending;
  const pending: Promise<string> = readHem(ref).then(
    (value) => {
      if (owns()) cache.set(ref, { at: Date.now(), value });
      return value;
    },
    (error: unknown) => {
      const failure = error instanceof SecretError ? error : new SecretError(ref, "hem_failed", `hem: could not resolve ${ref}`);
      if (owns()) cache.set(ref, { at: Date.now(), error: failure });
      throw failure;
    },
  );
  cache.set(ref, { at: Date.now(), pending });
  return pending;
}

async function readHem(ref: string): Promise<string> {
  const { path, field } = parseHemRef(ref);
  if (!process.env[HEM_TOKEN_ENV]) throw new SecretError(ref, "hem_token_unset", `hem: ${HEM_TOKEN_ENV} is not set (${ref})`);
  const result = await execArgv("hem", ["get", path, field], { timeoutMs: HEM_TIMEOUT_MS }).catch(() => {
    throw new SecretError(ref, "hem_unavailable", `hem: could not run hem for ${ref}`);
  });
  if (result.timedOut) throw new SecretError(ref, "hem_timeout", `hem: timed out resolving ${ref}`);
  if (/pending_request_id/.test(result.stdout)) throw new SecretError(ref, "hem_approval_pending", `hem: ${ref} is waiting for approval (hem_approval_pending)`);
  if (result.exitCode !== 0) throw new SecretError(ref, "hem_failed", `hem: could not resolve ${ref} (exit ${result.exitCode})`);
  const value = result.stdout.replace(/\r?\n$/, "");
  if (!value) throw new SecretError(ref, "hem_empty", `hem: ${ref} resolved to an empty value`);
  if (value.startsWith(HEM_TOMBSTONE_PREFIX)) throw new SecretError(ref, "hem_tombstoned", `hem: ${ref} has been revoked (hem_tombstoned)`);
  return value;
}
