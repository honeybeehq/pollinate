import { createHash } from "node:crypto";
import { readdirSync, statSync, type Stats } from "node:fs";
import { open, readdir, readFile, stat, unlink } from "node:fs/promises";
import { join } from "node:path";
import {
  appendJsonLine,
  atomicWriteFile,
  daemonConfigPath,
  ensureStore,
  jobsDir,
  ledgerPath,
  readJsonOr,
  readLedgerGeneration,
  readTextOrNull,
  routerBindingsDir,
  stateDir,
  storeRoot,
  triggerDir,
  withFileLock,
  writeJson,
} from "./fsx.js";
import { idFromPath, parseDaemonConfigToml, parseTriggerToml, triggerToToml } from "./config.js";
import type { CursorState, DaemonConfig, DeliveriesSeen, DeliveryState, Job, JobStatus, LedgerEvent, RouterBinding, ScheduleState, Trigger, TriggerHealth, TriggerHealthEntry } from "./types.js";
import { nowIso } from "./time.js";
import { allocateJobIdentity, jobUuidsOf, matchesJobReference, readJobIdIndexSnapshot, reconcileJobIdIndex, type JobIdentity } from "./job-ids.js";
import { insertNewestFirst, jobFileNames, orderJobForWrite, readJobSummary, scanJobSummaries, type JobSummary } from "./job-scan.js";
import { redactHeaderValues } from "./redact.js";

export const DELIVERIES_SEEN_PER_TRIGGER = 2_000;
export const DELIVERIES_SEEN_MAX_AGE_MS = 72 * 60 * 60 * 1000;

export const TRIGGER_STATE_FILES = ["schedule-state.json", "delivery-state.json", "cursors.json", "deliveries-seen.json", "trigger-health.json"] as const;

export type TriggerStateFile = (typeof TRIGGER_STATE_FILES)[number];

export type TriggerStatePruneResult = {
  entries: number;
  files: Partial<Record<TriggerStateFile, { before: number; after: number }>>;
};

export type TriggerStatePruneSelector = { remove: string[] } | { keepOnly: Set<string> };

export type JobRetentionOptions = {
  /** Required opt-in retention window; terminal jobs newer than this are never deleted. */
  terminalOlderThanDays: number;
  /** Optional safety floor that keeps the newest N terminal jobs per trigger even when older than the window. */
  keepLastPerTrigger?: number;
  maxPerTrigger?: number;
  maxTotal?: number;
  liveTriggerIds?: ReadonlySet<string>;
  now?: Date;
  /** Compute what would be removed without unlinking anything or pruning the job-id index. */
  dryRun?: boolean;
};

export type JobRetentionResult = {
  cutoff: string;
  deleted: number;
  deletedByCap: number;
  kept: number;
  keptBytes: number;
  prunedJobUuids: number;
  deletedJobIds: string[];
  /** Per-trigger breakdown of terminal jobs removed vs. retained. */
  perTrigger: Record<string, { deleted: number; kept: number }>;
};

export type JobStoreCensus = {
  files: number;
  bytes: number;
  byStatus: Partial<Record<JobStatus, number>>;
  byTrigger: Record<string, { files: number; bytes: number }>;
};

type LedgerCache = {
  path: string;
  size: number;
  lines: string[];
  partial: string;
};

type InvalidTriggerFile = { path: string; signature: string; message: string };

export type InvalidTrigger = { id: string; path: string; error: string };

export type LoadedTriggerFiles = { triggers: Trigger[]; invalid: InvalidTrigger[]; signature: string };

export type TriggerFileScan = { signature: string; triggers: readonly Trigger[]; invalid: InvalidTrigger[] };

type CachedTriggerFile = { ino: number; mtimeMs: number; size: number; trigger?: Trigger; error?: string };

export class TriggerExistsError extends Error {
  constructor(readonly triggerId: string) {
    super(`Trigger "${triggerId}" already exists`);
    this.name = "TriggerExistsError";
  }
}

export function isValidStoreId(id: string): boolean {
  return /^[A-Za-z0-9._-]+$/.test(id) && id !== "." && id !== "..";
}

export class PollinateStore {
  readonly root: string;
  private ledgerCache?: LedgerCache;
  private ledgerRead: Promise<unknown> = Promise.resolve();
  private readonly warnedInvalidTriggers = new Map<string, string>();
  private readonly triggerFileCache = new Map<string, CachedTriggerFile>();
  private reportedInvalidSignature?: string;
  onJobAllocated?: (triggerId: string) => void;
  onJobTerminal?: (job: Job, cursor: string) => void;

  constructor(root = storeRoot()) {
    this.root = root;
  }

  async ensure(): Promise<void> {
    await ensureStore(this.root);
  }

  triggerPath(id: string): string {
    return join(triggerDir(this.root), `${assertStoreId("trigger", id)}.toml`);
  }

  jobPath(id: string): string {
    return join(jobsDir(this.root), `${assertStoreId("job", id)}.json`);
  }

  triggerLockPath(id: string): string {
    return join(stateDir(this.root), "trigger-locks", `${assertStoreId("trigger", id)}.lock`);
  }

  jobLockPath(id: string): string {
    return join(stateDir(this.root), "job-locks", `${assertStoreId("job", id)}.lock`);
  }

  routerBindingPath(triggerId: string, subjectKey: string): string {
    return join(routerBindingsDir(this.root), safePathPart(triggerId), `${safePathPart(subjectKey)}.json`);
  }

  routerBindingLockPath(triggerId: string, subjectKey: string): string {
    return join(routerBindingsDir(this.root), safePathPart(triggerId), `${safePathPart(subjectKey)}.lock`);
  }

  scheduleStatePath(): string {
    return join(stateDir(this.root), "schedule-state.json");
  }

  invalidTriggersStatePath(): string {
    return join(stateDir(this.root), "invalid-triggers.json");
  }

  deliveryStatePath(): string {
    return join(stateDir(this.root), "delivery-state.json");
  }

  deliveriesSeenPath(): string {
    return join(stateDir(this.root), "deliveries-seen.json");
  }

  deliveriesSeenLockPath(): string {
    return join(stateDir(this.root), "deliveries-seen.lock");
  }

  cursorStatePath(): string {
    return join(stateDir(this.root), "cursors.json");
  }

  triggerHealthPath(): string {
    return join(stateDir(this.root), "trigger-health.json");
  }

  triggerHealthLockPath(): string {
    return join(stateDir(this.root), "trigger-health.lock");
  }

  async daemonConfig(): Promise<DaemonConfig> {
    return parseDaemonConfigToml(await readTextOrNull(daemonConfigPath(this.root)));
  }

  private async readStoredTrigger(path: string, info: Stats): Promise<Trigger> {
    const fileId = idFromPath(path);
    assertStoreId("trigger", fileId);
    const text = await readFile(path, "utf8");
    const parsed = parseTriggerToml(text, fileId, info.mtime.toISOString());
    if (parsed.id !== fileId) {
      console.warn(`[pollinate] Trigger id "${parsed.id}" in ${path} does not match filename id "${fileId}"; using filename id`);
      return { ...parsed, id: fileId };
    }
    return parsed;
  }

  private async getTriggerUnlocked(id: string): Promise<Trigger | null> {
    const path = this.triggerPath(id);
    const text = await readTextOrNull(path);
    if (text === null) return null;
    const modifiedAt = (await stat(path).catch(() => undefined))?.mtime.toISOString();
    const parsed = parseTriggerToml(text, id, modifiedAt);
    if (parsed.id !== id) {
      console.warn(`[pollinate] Trigger id "${parsed.id}" in ${path} does not match filename id "${id}"; using filename id`);
      return { ...parsed, id };
    }
    return parsed;
  }

  private async writeTriggerUnlocked(trigger: Trigger): Promise<void> {
    await atomicWriteFile(this.triggerPath(trigger.id), triggerToToml({ ...trigger, updatedAt: nowIso() }), { mode: 0o600, sync: true });
  }

  private async mutateTrigger(id: string, mutate: (trigger: Trigger) => Trigger): Promise<Trigger> {
    await this.ensure();
    return withFileLock(this.triggerLockPath(id), async () => {
      const current = await this.getTriggerUnlocked(id);
      if (!current) throw new Error(`No trigger found with id "${id}"`);
      const updated = { ...mutate(current), updatedAt: nowIso() };
      await this.writeTriggerUnlocked(updated);
      return updated;
    });
  }

  async loadTriggers(): Promise<Trigger[]> {
    return (await this.loadTriggerFiles()).triggers;
  }

  async loadTriggerFiles(): Promise<LoadedTriggerFiles> {
    await this.ensure();
    const scan = await this.scanTriggerFiles();
    return { triggers: scan.triggers.map((trigger) => structuredClone(trigger)), invalid: scan.invalid, signature: scan.signature };
  }

  async scanTriggerFiles(): Promise<TriggerFileScan> {
    const dir = triggerDir(this.root);
    const names = triggerFileNames(dir);
    const present = new Set(names);
    for (const name of this.triggerFileCache.keys()) if (!present.has(name)) this.triggerFileCache.delete(name);
    const triggers: Trigger[] = [];
    const seen = new Set<string>();
    const invalid: InvalidTriggerFile[] = [];
    const signature: string[] = [];
    for (const name of names) {
      const path = join(dir, name);
      const cached = await this.cachedTriggerFile(name, path);
      if (!cached) continue;
      signature.push(triggerFileStamp(name, cached));
      if (!cached.trigger) {
        invalid.push({ path, signature: `${cached.mtimeMs}:${cached.size}`, message: cached.error ?? "unreadable trigger file" });
        continue;
      }
      if (seen.has(cached.trigger.id)) {
        console.warn(`[pollinate] Skipping duplicate trigger id "${cached.trigger.id}" from ${path}`);
        continue;
      }
      seen.add(cached.trigger.id);
      triggers.push(cached.trigger);
    }
    await this.reportInvalidTriggerFiles(invalid);
    return {
      signature: signature.sort().join("|"),
      triggers,
      invalid: invalid.map((file) => ({ id: idFromPath(file.path), path: file.path, error: file.message })),
    };
  }

  restampTriggerFile(signature: string, id: string): string {
    const name = `${assertStoreId("trigger", id)}.toml`;
    const entries = signature ? signature.split("|").filter((entry) => !entry.startsWith(`${name}:`)) : [];
    const info = statSync(join(triggerDir(this.root), name), { throwIfNoEntry: false });
    if (info?.isFile()) entries.push(triggerFileStamp(name, info));
    return entries.sort().join("|");
  }

  private async cachedTriggerFile(name: string, path: string): Promise<CachedTriggerFile | undefined> {
    const info = statSync(path, { throwIfNoEntry: false });
    if (!info?.isFile()) {
      this.triggerFileCache.delete(name);
      return undefined;
    }
    const cached = this.triggerFileCache.get(name);
    if (cached && cached.ino === info.ino && cached.mtimeMs === info.mtimeMs && cached.size === info.size) return cached;
    const fresh: CachedTriggerFile = { ino: info.ino, mtimeMs: info.mtimeMs, size: info.size };
    try {
      fresh.trigger = await this.readStoredTrigger(path, info);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") {
        this.triggerFileCache.delete(name);
        return undefined;
      }
      fresh.error = error instanceof Error ? error.message : String(error);
    }
    this.triggerFileCache.set(name, fresh);
    return fresh;
  }

  private async reportInvalidTriggerFiles(invalid: InvalidTriggerFile[]): Promise<void> {
    if (invalid.length === 0) {
      this.reportedInvalidSignature = undefined;
      return;
    }
    const reported = invalid.map((file) => `${file.path}:${file.signature}`).join("|");
    if (reported === this.reportedInvalidSignature) return;
    for (const file of invalid) {
      if (this.warnedInvalidTriggers.get(file.path) === file.signature) continue;
      this.warnedInvalidTriggers.set(file.path, file.signature);
      console.warn(`[pollinate] Skipping trigger file ${file.path}: ${file.message}`);
    }
    const statePath = this.invalidTriggersStatePath();
    const recorded = await readJsonOr<Record<string, string>>(statePath, {});
    const unrecorded = invalid.filter((file) => recorded[file.path] !== file.signature);
    const stale = Object.keys(recorded).some((path) => !invalid.some((file) => file.path === path));
    if (unrecorded.length === 0 && !stale) {
      this.reportedInvalidSignature = reported;
      return;
    }
    await writeJson(statePath, Object.fromEntries(invalid.map((file) => [file.path, file.signature])));
    for (const file of unrecorded) {
      await this.appendLedger({ event: "pollinate.trigger.invalid", trigger_id: idFromPath(file.path), path: file.path, error: file.message });
    }
    this.reportedInvalidSignature = reported;
  }

  async getTrigger(id: string): Promise<Trigger | null> {
    return this.getTriggerUnlocked(id);
  }

  async saveTrigger(trigger: Trigger): Promise<void> {
    await this.ensure();
    assertStoreId("trigger", trigger.id);
    await withFileLock(this.triggerLockPath(trigger.id), async () => {
      const current = await this.getTriggerUnlocked(trigger.id);
      const updated = prepareTriggerForSave(trigger, current);
      Object.assign(trigger, updated);
      await this.writeTriggerUnlocked(updated);
    });
  }

  async putTrigger(trigger: Trigger, options: { ifAbsent?: boolean } = {}): Promise<{ trigger: Trigger; created: boolean }> {
    await this.ensure();
    assertStoreId("trigger", trigger.id);
    const created = await withFileLock(this.triggerLockPath(trigger.id), async () => {
      const current = await this.getTriggerUnlocked(trigger.id).catch(() => null);
      const exists = current !== null || (await readTextOrNull(this.triggerPath(trigger.id))) !== null;
      if (options.ifAbsent && exists) throw new TriggerExistsError(trigger.id);
      await this.writeTriggerUnlocked(prepareTriggerForSave(trigger, current));
      return !exists;
    });
    await this.appendLedger({ event: "pollinate.trigger.added", trigger_id: trigger.id });
    return { trigger: await this.requireTrigger(trigger.id), created };
  }

  async latestJobsByTrigger(triggerIds: ReadonlySet<string>): Promise<Map<string, Job>> {
    const latest = new Map<string, JobSummary>();
    if (triggerIds.size === 0) return new Map();
    await this.ensure();
    for await (const summary of scanJobSummaries(jobsDir(this.root))) {
      if (!triggerIds.has(summary.triggerId)) continue;
      const known = latest.get(summary.triggerId);
      if (!known || (summary.queuedAt ?? "") > (known.queuedAt ?? "")) latest.set(summary.triggerId, summary);
    }
    const jobs = new Map<string, Job>();
    for (const [triggerId, summary] of latest) {
      const job = await readJsonOr<Job | null>(join(jobsDir(this.root), summary.file), null);
      if (job) jobs.set(triggerId, job);
    }
    return jobs;
  }

  async addTriggerFromToml(text: string, fallbackId?: string): Promise<Trigger> {
    const trigger = parseTriggerToml(text, fallbackId);
    await this.saveTrigger(trigger);
    await this.appendLedger({ event: "pollinate.trigger.added", trigger_id: trigger.id });
    return trigger;
  }

  async setTriggerEnabled(id: string, enabled: boolean): Promise<Trigger> {
    const updated = await this.mutateTrigger(id, (trigger) => ({ ...trigger, enabled }));
    await this.appendLedger({ event: enabled ? "pollinate.trigger.enabled" : "pollinate.trigger.disabled", trigger_id: id });
    return updated;
  }

  async removeTrigger(id: string): Promise<void> {
    await this.ensure();
    await withFileLock(this.triggerLockPath(id), async () => {
      await unlink(this.triggerPath(id));
    });
    await this.appendLedger({ event: "pollinate.trigger.removed", trigger_id: id });
    await this.pruneTriggerState({ remove: [id] }, { trigger_id: id });
  }

  async countDelivery(id: string): Promise<Trigger> {
    return this.mutateTrigger(id, (trigger) => {
      if (!trigger.lifecycle) return trigger;
      const deliveries = (trigger.lifecycle.deliveries ?? 0) + 1;
      const maxDeliveries = trigger.lifecycle.maxDeliveries;
      const spent = maxDeliveries !== undefined && deliveries >= maxDeliveries;
      return { ...trigger, enabled: spent ? false : trigger.enabled, lifecycle: { ...trigger.lifecycle, deliveries } };
    });
  }

  async pruneOrphanedTriggerState(): Promise<TriggerStatePruneResult> {
    return this.pruneTriggerState({ keepOnly: await this.triggerIdsOnDisk() }, { reason: "startup" });
  }

  private triggerStateLockPath(file: TriggerStateFile): string | undefined {
    if (file === "deliveries-seen.json") return this.deliveriesSeenLockPath();
    if (file === "trigger-health.json") return this.triggerHealthLockPath();
    return undefined;
  }

  async pruneTriggerState(selector: TriggerStatePruneSelector, ledgerFields: Record<string, unknown> = {}): Promise<TriggerStatePruneResult> {
    await this.ensure();
    const result: TriggerStatePruneResult = { entries: 0, files: {} };
    const drops = (key: string) => ("remove" in selector ? selector.remove.includes(key) : !selector.keepOnly.has(key));
    for (const file of TRIGGER_STATE_FILES) {
      const path = join(stateDir(this.root), file);
      const prune = async () => {
        const state = await readJsonOr<Record<string, unknown> | null>(path, null);
        if (!state || typeof state !== "object" || Array.isArray(state)) return;
        const keys = Object.keys(state);
        const dropped = keys.filter(drops);
        result.files[file] = { before: keys.length, after: keys.length - dropped.length };
        if (dropped.length === 0) return;
        for (const key of dropped) delete state[key];
        await writeJson(path, state);
        result.entries += dropped.length;
      };
      const lock = this.triggerStateLockPath(file);
      if (lock) await withFileLock(lock, prune);
      else await prune();
    }
    if (result.entries > 0) await this.appendLedger({ event: "pollinate.state.pruned", ...ledgerFields, entries: result.entries, files: result.files });
    return result;
  }

  async requireTrigger(id: string): Promise<Trigger> {
    const trigger = await this.getTrigger(id);
    if (!trigger) throw new Error(`No trigger found with id "${id}"`);
    return trigger;
  }

  async readScheduleState(): Promise<ScheduleState> {
    return readJsonOr<ScheduleState>(this.scheduleStatePath(), {});
  }

  async writeScheduleState(state: ScheduleState): Promise<void> {
    await writeJson(this.scheduleStatePath(), state);
  }

  async readDeliveryState(): Promise<DeliveryState> {
    return readJsonOr<DeliveryState>(this.deliveryStatePath(), {});
  }

  async writeDeliveryState(state: DeliveryState): Promise<void> {
    await writeJson(this.deliveryStatePath(), state, { sync: false });
  }

  async readDeliveriesSeen(): Promise<DeliveriesSeen> {
    return readJsonOr<DeliveriesSeen>(this.deliveriesSeenPath(), {});
  }

  async hasSeenDelivery(triggerId: string, deliveryId: string, now = Date.now()): Promise<boolean> {
    const seenAt = (await this.readDeliveriesSeen())[triggerId]?.[deliveryId];
    return seenAt !== undefined && now - seenAt < DELIVERIES_SEEN_MAX_AGE_MS;
  }

  async claimDelivery(triggerId: string, deliveryId: string, now = Date.now()): Promise<boolean> {
    await this.ensure();
    return withFileLock(this.deliveriesSeenLockPath(), async () => {
      const seen = await this.readDeliveriesSeen();
      const seenAt = seen[triggerId]?.[deliveryId];
      if (seenAt !== undefined && now - seenAt < DELIVERIES_SEEN_MAX_AGE_MS) return false;
      seen[triggerId] = { ...(seen[triggerId] ?? {}), [deliveryId]: now };
      await writeJson(this.deliveriesSeenPath(), pruneDeliveriesSeen(seen, now));
      return true;
    });
  }

  async forgetDeliveries(triggerId: string): Promise<void> {
    await this.ensure();
    await withFileLock(this.deliveriesSeenLockPath(), async () => {
      const seen = await this.readDeliveriesSeen();
      if (!seen[triggerId]) return;
      delete seen[triggerId];
      await writeJson(this.deliveriesSeenPath(), pruneDeliveriesSeen(seen, Date.now()));
    });
  }

  async readTriggerHealth(): Promise<TriggerHealth> {
    return readJsonOr<TriggerHealth>(this.triggerHealthPath(), {});
  }

  async updateTriggerHealth(triggerId: string, update: (current: TriggerHealthEntry | undefined) => TriggerHealthEntry | undefined): Promise<TriggerHealth> {
    await this.ensure();
    return withFileLock(this.triggerHealthLockPath(), async () => {
      const health = await this.readTriggerHealth();
      const current = health[triggerId];
      const next = update(current);
      if (next === current) return health;
      if (next) health[triggerId] = next;
      else delete health[triggerId];
      await writeJson(this.triggerHealthPath(), health, { sync: false });
      return health;
    });
  }

  async readCursorState(): Promise<CursorState> {
    return readJsonOr<CursorState>(this.cursorStatePath(), {});
  }

  async writeCursorState(state: CursorState): Promise<void> {
    await writeJson(this.cursorStatePath(), state);
  }

  async saveJob(job: Job): Promise<void> {
    await this.ensure();
    assertStoreId("job", job.id);
    await writeJson(this.jobPath(job.id), orderJobForWrite(job.action ? { ...job, action: redactHeaderValues(job.action) } : job));
  }

  async getRouterBinding(triggerId: string, subjectKey: string): Promise<RouterBinding | null> {
    return readJsonOr<RouterBinding | null>(this.routerBindingPath(triggerId, subjectKey), null);
  }

  async saveRouterBinding(binding: RouterBinding): Promise<void> {
    await this.ensure();
    await writeJson(this.routerBindingPath(binding.triggerId, binding.subjectKey), binding, { sync: true });
  }

  async deleteRouterBinding(triggerId: string, subjectKey: string): Promise<void> {
    await unlink(this.routerBindingPath(triggerId, subjectKey)).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT") throw error;
    });
  }

  async withRouterBindingLock<T>(triggerId: string, subjectKey: string, fn: () => Promise<T>): Promise<T> {
    await this.ensure();
    return withFileLock(this.routerBindingLockPath(triggerId, subjectKey), fn);
  }

  async listRouterBindings(options: { triggerId?: string } = {}): Promise<RouterBinding[]> {
    await this.ensure();
    const root = routerBindingsDir(this.root);
    const triggerDirs = options.triggerId ? [safePathPart(options.triggerId)] : await readdir(root).catch(() => []);
    const bindings: RouterBinding[] = [];
    for (const triggerDirName of triggerDirs.sort()) {
      const dir = join(root, triggerDirName);
      const entries = await readdir(dir).catch(() => []);
      for (const entry of entries.filter((item) => item.endsWith(".json")).sort()) {
        const binding = await readJsonOr<RouterBinding | null>(join(dir, entry), null);
        if (binding && (!options.triggerId || binding.triggerId === options.triggerId)) bindings.push(binding);
      }
    }
    bindings.sort((a, b) => (b.lastActivityAt ?? b.updatedAt).localeCompare(a.lastActivityAt ?? a.updatedAt));
    return bindings;
  }

  async allocateJobIdentity(trigger: Trigger): Promise<JobIdentity> {
    await this.ensure();
    const identity = await allocateJobIdentity({ root: this.root, trigger });
    this.onJobAllocated?.(trigger.id);
    return identity;
  }

  async getJob(id: string): Promise<Job | null> {
    const exact = await readJsonOr<Job | null>(this.jobPath(id), null);
    if (exact) return exact;
    return this.resolveJobReference(id);
  }

  async updateJob(id: string, patch: Partial<Job>, options: { onlyFrom?: readonly JobStatus[] } = {}): Promise<Job> {
    const current = await this.getJob(id);
    if (!current) throw new Error(`No job found with id "${id}"`);
    return withFileLock(this.jobLockPath(current.id), async () => {
      const fresh = await this.getJob(current.id);
      if (!fresh) throw new Error(`No job found with id "${current.id}"`);
      if (fresh.status === "cancelled" && patch.status && patch.status !== "cancelled") return fresh;
      if (options.onlyFrom && !options.onlyFrom.includes(fresh.status)) return fresh;
      const updated = { ...fresh, ...patch };
      await this.saveJob(updated);
      if (!isTerminalJobStatus(fresh.status) && isTerminalJobStatus(updated.status)) await this.notifyJobTerminal(updated);
      return updated;
    });
  }

  async listJobs(options: { status?: JobStatus; statuses?: JobStatus[]; triggerId?: string; last?: number } = {}): Promise<Job[]> {
    await this.ensure();
    const statusSet = new Set(options.statuses ?? (options.status ? [options.status] : []));
    const last = options.last && options.last > 0 ? Math.floor(options.last) : 0;
    const selected: JobSummary[] = [];
    for await (const summary of scanJobSummaries(jobsDir(this.root))) {
      if (statusSet.size && !statusSet.has(summary.status)) continue;
      if (options.triggerId && summary.triggerId !== options.triggerId) continue;
      insertNewestFirst(selected, summary, (item) => item.queuedAt ?? "", last);
    }
    const jobs: Job[] = [];
    for (const summary of selected) {
      const job = await readJsonOr<Job | null>(join(jobsDir(this.root), summary.file), null);
      if (job) jobs.push(job);
    }
    return jobs;
  }

  async triggersWithLiveJobs(triggerIds: Set<string>): Promise<Set<string>> {
    const live = new Set<string>();
    if (triggerIds.size === 0) return live;
    await this.ensure();
    for await (const summary of scanJobSummaries(jobsDir(this.root))) {
      if (triggerIds.has(summary.triggerId) && !isTerminalJobStatus(summary.status)) live.add(summary.triggerId);
    }
    return live;
  }

  async censusJobs(): Promise<JobStoreCensus> {
    await this.ensure();
    const census: JobStoreCensus = { files: 0, bytes: 0, byStatus: {}, byTrigger: {} };
    for await (const summary of scanJobSummaries(jobsDir(this.root))) {
      census.files += 1;
      census.bytes += summary.bytes;
      census.byStatus[summary.status] = (census.byStatus[summary.status] ?? 0) + 1;
      const bucket = census.byTrigger[summary.triggerId] ?? { files: 0, bytes: 0 };
      bucket.files += 1;
      bucket.bytes += summary.bytes;
      census.byTrigger[summary.triggerId] = bucket;
    }
    return census;
  }

  async cancelJob(id: string, options: { reason?: string } = {}): Promise<Job> {
    const job = await this.getJob(id);
    if (!job) throw new Error(`No job found with id "${id}"`);
    return withFileLock(this.jobLockPath(job.id), async () => {
      const fresh = await this.getJob(job.id);
      if (!fresh) throw new Error(`No job found with id "${job.id}"`);
      if (isTerminalJobStatus(fresh.status)) return fresh;
      const updated = {
        ...fresh,
        status: "cancelled" as const,
        completedAt: nowIso(),
        nextAttemptAt: undefined,
        error: cancellationMessage(fresh.status, options.reason),
      };
      await this.saveJob(updated);
      await this.notifyJobTerminal(updated);
      await this.appendLedger({ event: "pollinate.job.cancelled", job_id: fresh.id, trigger_id: fresh.triggerId, ...(options.reason ? { reason: options.reason } : {}) });
      return updated;
    });
  }

  private async resolveJobReference(reference: string): Promise<Job | null> {
    await this.ensure();
    const query = reference.trim();
    if (!query) return null;
    const matches: JobSummary[] = [];
    for await (const file of jobFileNames(jobsDir(this.root))) {
      if (!couldMatchJobReference(file.slice(0, -".json".length), query)) continue;
      const summary = await readJobSummary(join(jobsDir(this.root), file), file);
      if (summary && matchesJobReference(summary, query)) matches.push(summary);
    }
    if (matches.length === 0) return null;
    if (matches.length > 1) {
      const ids = matches.map((job) => job.id).sort().join(", ");
      throw new Error(`Job reference "${reference}" is ambiguous: ${ids}`);
    }
    return readJsonOr<Job | null>(join(jobsDir(this.root), matches[0].file), null);
  }

  async garbageCollectJobs(options: JobRetentionOptions): Promise<JobRetentionResult> {
    if (!Number.isFinite(options.terminalOlderThanDays) || options.terminalOlderThanDays <= 0) {
      throw new Error("Job retention requires terminalOlderThanDays > 0");
    }
    await this.ensure();
    const keepLastPerTrigger = Math.max(0, Math.floor(options.keepLastPerTrigger ?? 0));
    const maxPerTrigger = Math.max(0, Math.floor(options.maxPerTrigger ?? 0));
    const maxTotal = Math.max(0, Math.floor(options.maxTotal ?? 0));
    const now = options.now ?? new Date();
    const cutoffMs = now.getTime() - options.terminalOlderThanDays * 24 * 60 * 60_000;
    const cutoff = new Date(cutoffMs).toISOString();
    const dir = jobsDir(this.root);
    const liveTriggerIds = options.liveTriggerIds ?? (await this.triggerIdsOnDisk());
    const indexSnapshot = options.dryRun ? new Set<string>() : await readJobIdIndexSnapshot(this.root);
    const liveUuids = new Set<string>();
    const keptByTrigger = new Map<string, JobSummary[]>();
    const keptOverall: JobSummary[] = [];
    const perTrigger: Record<string, { deleted: number; kept: number }> = {};
    const deletedJobIds: string[] = [];
    let files = 0;
    let bytes = 0;
    let deletedBytes = 0;
    let deletedByCap = 0;

    const filesToUnlink: string[] = [];
    const remove = (job: JobSummary, byCap: boolean) => {
      filesToUnlink.push(job.file);
      deletedJobIds.push(job.id);
      deletedBytes += job.bytes;
      if (byCap) deletedByCap += 1;
      perTrigger[job.triggerId].deleted += 1;
      perTrigger[job.triggerId].kept -= 1;
    };
    const dropFrom = (list: JobSummary[] | undefined, job: JobSummary) => {
      const at = list?.indexOf(job) ?? -1;
      if (list && at >= 0) list.splice(at, 1);
    };

    for await (const job of scanJobSummaries(dir)) {
      files += 1;
      bytes += job.bytes;
      if (!isTerminalJobStatus(job.status)) {
        for (const uuid of jobUuidsOf(job)) liveUuids.add(uuid);
        continue;
      }
      if (!perTrigger[job.triggerId]) perTrigger[job.triggerId] = { deleted: 0, kept: 0 };
      perTrigger[job.triggerId].kept += 1;
      const kept = keptByTrigger.get(job.triggerId) ?? [];
      keptByTrigger.set(job.triggerId, kept);
      const overTriggerCap = insertNewestFirst(kept, job, finishedAt, maxPerTrigger);
      if (overTriggerCap) {
        if (overTriggerCap !== job) dropFrom(keptOverall, overTriggerCap);
        remove(overTriggerCap, true);
        if (overTriggerCap === job) continue;
      }
      const overTotalCap = insertNewestFirst(keptOverall, job, finishedAt, maxTotal);
      if (overTotalCap) {
        const list = keptByTrigger.get(overTotalCap.triggerId);
        dropFrom(list, overTotalCap);
        if (list?.length === 0) keptByTrigger.delete(overTotalCap.triggerId);
        remove(overTotalCap, true);
      }
    }

    for (const [triggerId, kept] of keptByTrigger) {
      const floor = liveTriggerIds.has(triggerId) ? keepLastPerTrigger : 0;
      for (const [rank, job] of kept.entries()) {
        if (rank >= floor && new Date(finishedAt(job)).getTime() < cutoffMs) remove(job, false);
        else for (const uuid of jobUuidsOf(job)) liveUuids.add(uuid);
      }
    }

    if (!options.dryRun) {
      for (const file of filesToUnlink) {
        await unlink(join(dir, file)).catch((error) => {
          if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        });
      }
    }
    const prunedJobUuids = options.dryRun ? 0 : await reconcileJobIdIndex(this.root, indexSnapshot, liveUuids);
    return {
      cutoff,
      deleted: deletedJobIds.length,
      deletedByCap,
      kept: files - deletedJobIds.length,
      keptBytes: bytes - deletedBytes,
      prunedJobUuids,
      deletedJobIds,
      perTrigger,
    };
  }

  private async triggerIdsOnDisk(): Promise<Set<string>> {
    const entries = await readdir(triggerDir(this.root)).catch((error) => {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return [] as string[];
      throw error;
    });
    return new Set(entries.filter((entry) => entry.endsWith(".toml")).map((entry) => entry.slice(0, -".toml".length)));
  }

  async ledgerCursor(): Promise<string> {
    const generation = await readLedgerGeneration(this.root);
    const size = await stat(ledgerPath(this.root)).then(
      (info) => info.size,
      () => 0,
    );
    return `${generation}-${size}`;
  }

  private async notifyJobTerminal(job: Job): Promise<void> {
    const listener = this.onJobTerminal;
    if (!listener) return;
    const cursor = await this.ledgerCursor().catch(() => undefined);
    if (cursor !== undefined) listener(job, cursor);
  }

  async appendLedger(event: LedgerEvent): Promise<void> {
    await appendJsonLine(ledgerPath(this.root), { ts: nowIso(), ...event });
  }

  async readLedger(lines?: number): Promise<string[]> {
    const path = ledgerPath(this.root);
    if (lines !== undefined) return readLedgerTail(path, lines);
    const read = this.ledgerRead.then(() => this.readLedgerThroughCache(path));
    this.ledgerRead = read.catch(() => undefined);
    return read;
  }

  private async readLedgerThroughCache(path: string): Promise<string[]> {
    const info = await stat(path).catch((error) => {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
      throw error;
    });
    if (!info) {
      this.ledgerCache = undefined;
      return [];
    }

    if (!this.ledgerCache || this.ledgerCache.path !== path || info.size < this.ledgerCache.size) {
      const text = await readFileRange(path, 0, info.size).catch((error) => {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
        throw error;
      });
      if (text === undefined) {
        this.ledgerCache = undefined;
        return [];
      }
      this.ledgerCache = { path, size: info.size, ...splitLedgerText(text) };
      return ledgerLinesWithPartial(this.ledgerCache);
    }

    if (info.size === this.ledgerCache.size) return ledgerLinesWithPartial(this.ledgerCache);

    const appended = await readFileRange(path, this.ledgerCache.size, info.size - this.ledgerCache.size);
    const parsed = splitLedgerText(`${this.ledgerCache.partial}${appended}`);
    this.ledgerCache.lines.push(...parsed.lines);
    this.ledgerCache.partial = parsed.partial;
    this.ledgerCache.size = info.size;
    return ledgerLinesWithPartial(this.ledgerCache);
  }
}

function safePathPart(value: string): string {
  const safe = value.replace(/[^A-Za-z0-9_.:-]+/g, "-").replace(/^-+|-+$/g, "");
  if (safe && safe === value) return safe;
  const hash = createHash("sha1").update(value).digest("hex").slice(0, 8);
  return `${safe || "binding"}-${hash}`;
}

function assertStoreId(kind: "trigger" | "job", id: string): string {
  if (isValidStoreId(id)) return id;
  throw new Error(`Invalid ${kind} id "${id}"; use only letters, numbers, ".", "_", and "-"`);
}

function prepareTriggerForSave(incoming: Trigger, current: Trigger | null): Trigger {
  const updatedAt = nowIso();
  if (!current) return { ...incoming, updatedAt };
  if (isDeliveryCounterSave(current, incoming)) return mergeDeliveryCounterSave(current, incoming, updatedAt);
  if (isEnabledOnlySave(current, incoming)) return { ...current, enabled: incoming.enabled, updatedAt };
  return { ...incoming, updatedAt };
}

function mergeDeliveryCounterSave(current: Trigger, incoming: Trigger, updatedAt: string): Trigger {
  const currentDeliveries = current.lifecycle?.deliveries ?? 0;
  const incomingDeliveries = incoming.lifecycle?.deliveries ?? 0;
  const maxDeliveries = current.lifecycle?.maxDeliveries ?? incoming.lifecycle?.maxDeliveries;
  if (incomingDeliveries > currentDeliveries) {
    const maxReached = maxDeliveries !== undefined && incomingDeliveries >= maxDeliveries;
    return {
      ...current,
      enabled: maxReached ? false : incoming.enabled,
      lifecycle: { ...current.lifecycle, ...incoming.lifecycle, deliveries: incomingDeliveries },
      updatedAt,
    };
  }
  if (maxDeliveries !== undefined && currentDeliveries >= maxDeliveries) {
    throw new Error(`Trigger "${incoming.id}" already reached maxDeliveries (${maxDeliveries})`);
  }

  const deliveries = currentDeliveries + 1;
  const maxReached = maxDeliveries !== undefined && deliveries >= maxDeliveries;
  return {
    ...current,
    enabled: maxReached ? false : incoming.enabled,
    lifecycle: { ...current.lifecycle, ...incoming.lifecycle, deliveries },
    updatedAt,
  };
}

function isDeliveryCounterSave(current: Trigger, incoming: Trigger): boolean {
  if (!current.lifecycle?.temporary || !incoming.lifecycle?.temporary) return false;
  if (incoming.lifecycle.deliveries === undefined) return false;
  if ((incoming.lifecycle.deliveries ?? 0) < 0) return false;
  return JSON.stringify(stripDeliveryCounterFields(current)) === JSON.stringify(stripDeliveryCounterFields(incoming));
}

function stripDeliveryCounterFields(trigger: Trigger): Trigger {
  const lifecycle = trigger.lifecycle ? { ...trigger.lifecycle, deliveries: undefined } : undefined;
  return { ...trigger, enabled: undefined as unknown as boolean, updatedAt: "", lifecycle };
}

function isEnabledOnlySave(current: Trigger, incoming: Trigger): boolean {
  return JSON.stringify({ ...current, enabled: undefined as unknown as boolean, updatedAt: "" }) === JSON.stringify({ ...incoming, enabled: undefined as unknown as boolean, updatedAt: "" });
}

function cancellationMessage(status: JobStatus, reason?: string): string {
  const base = status === "running" ? "Cancellation requested after process start" : status === "retrying" ? "Cancelled while waiting to retry" : "Cancelled before start";
  return reason ? `${base} (${reason})` : base;
}

function isTerminalJobStatus(status: JobStatus): boolean {
  return status === "completed" || status === "errored" || status === "timed-out" || status === "cancelled";
}

function finishedAt(job: Pick<JobSummary, "completedAt" | "queuedAt">): string {
  return job.completedAt ?? job.queuedAt ?? "";
}

function couldMatchJobReference(fileId: string, query: string): boolean {
  const dot = fileId.indexOf(".");
  const display = dot >= 0 ? fileId.slice(dot + 1) : fileId;
  if (!/^[0-9a-f]+$/.test(display)) return true;
  return query.startsWith(fileId) || query.startsWith(display) || fileId.startsWith(query);
}

async function readLedgerTail(path: string, lines: number): Promise<string[]> {
  if (lines <= 0) return [];
  const info = await stat(path).catch((error) => {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
    throw error;
  });
  if (!info || info.size === 0) return [];

  const chunks: string[] = [];
  let end = info.size;
  const chunkSize = 64 * 1024;
  while (end > 0) {
    const start = Math.max(0, end - chunkSize);
    chunks.unshift(await readFileRange(path, start, end - start));
    const parsed = ledgerLinesFromText(chunks.join(""));
    if (start === 0 || parsed.length > lines) return parsed.slice(-lines);
    end = start;
  }
  return [];
}

async function readFileRange(path: string, start: number, length: number): Promise<string> {
  if (length <= 0) return "";
  const handle = await open(path, "r");
  try {
    const buffer = Buffer.alloc(length);
    const { bytesRead } = await handle.read(buffer, 0, length, start);
    return buffer.subarray(0, bytesRead).toString("utf8");
  } finally {
    await handle.close();
  }
}

function splitLedgerText(text: string): { lines: string[]; partial: string } {
  if (!text) return { lines: [], partial: "" };
  const parts = text.split("\n");
  const partial = text.endsWith("\n") ? "" : (parts.pop() ?? "");
  const lines = (text.endsWith("\n") ? parts.slice(0, -1) : parts).filter(Boolean);
  return { lines, partial };
}

function ledgerLinesWithPartial(cache: LedgerCache): string[] {
  return cache.partial ? [...cache.lines, cache.partial] : [...cache.lines];
}

function ledgerLinesFromText(text: string): string[] {
  const parsed = splitLedgerText(text);
  return parsed.partial ? [...parsed.lines, parsed.partial] : parsed.lines;
}

function pruneDeliveriesSeen(seen: DeliveriesSeen, now: number): DeliveriesSeen {
  const pruned: DeliveriesSeen = {};
  for (const [triggerId, ids] of Object.entries(seen)) {
    const fresh = Object.entries(ids)
      .filter(([, seenAt]) => typeof seenAt === "number" && now - seenAt < DELIVERIES_SEEN_MAX_AGE_MS)
      .sort((a, b) => b[1] - a[1])
      .slice(0, DELIVERIES_SEEN_PER_TRIGGER);
    if (fresh.length) pruned[triggerId] = Object.fromEntries(fresh);
  }
  return pruned;
}

function triggerFileStamp(name: string, file: { ino: number; mtimeMs: number; size: number }): string {
  return `${name}:${file.ino}:${file.mtimeMs}:${file.size}`;
}

function triggerFileNames(dir: string): string[] {
  try {
    return readdirSync(dir)
      .filter((name) => name.endsWith(".toml"))
      .sort();
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
    throw error;
  }
}
