import { basename, extname, isAbsolute } from "node:path";
import { parse, stringify } from "smol-toml";
import type {
  Action,
  ActionStep,
  ContextSource,
  ContextResolver,
  DaemonConfig,
  Delivery,
  DeliveryMode,
  Filter,
  ExecutionProfile,
  HiveUrgency,
  OnFailurePolicy,
  PollCursor,
  PollFetch,
  PollSpec,
  RetentionConfig,
  RetryPolicy,
  RouterConfig,
  ScheduleTiming,
  Source,
  Trigger,
  TriggerLifecycle,
  WebhookSpec,
  WebhookRelayConfig,
} from "./types.js";
import { parseDuration } from "./time.js";

type AnyRecord = Record<string, unknown>;

const DEFAULT_MAX_BATCH = 1_000;

export const DEFAULT_DAEMON_CONFIG: DaemonConfig = {
  webhook: { bind: "127.0.0.1", port: 3978, relay: { maxAgeSeconds: 300 } },
  defaults: { contextTimeout: "5s", commandTimeout: "10m", hiveStartingWait: "15m", tickMs: 1_000, triggerReloadMs: 1_000, bindingGcMs: 60_000 },
  execution: {
    shell: "/bin/sh",
    shellArgs: ["-c"],
    inheritEnv: true,
    env: {},
  },
  retention: {
    jobsMaxAge: "14d",
    jobsKeepLastPerTrigger: 50,
    jobsMaxPerTrigger: 500,
    jobsMaxTotal: 20_000,
    jobsWarnFiles: 25_000,
    jobsWarnMb: 1024,
    jobsGcMs: 3_600_000,
    ledgerMaxMb: 64,
  },
  router: { bindingRetention: "7d" },
  honeybee: {},
};

export function parseTriggerToml(text: string, fallbackId?: string, fallbackTimestamp?: string): Trigger {
  const doc = parse(text) as AnyRecord;
  const rawTrigger = asRecord(doc.trigger, "trigger");
  return normalizeTrigger(rawTrigger, fallbackId, fallbackTimestamp);
}

export function parseTriggerRecord(raw: Record<string, unknown>, fallbackId?: string): Trigger {
  return normalizeTrigger(asRecord(raw, "trigger"), fallbackId);
}

export function triggerToToml(trigger: Trigger): string {
  return stringify({ trigger: stripRuntimeDates(trigger) }) as string;
}

export function parseDaemonConfigToml(text: string | null): DaemonConfig {
  if (!text || text.trim() === "") return DEFAULT_DAEMON_CONFIG;
  const doc = parse(text) as AnyRecord;
  const webhook = asOptionalRecord(doc.webhook) ?? {};
  const relay = asOptionalRecord(webhook.relay) ?? {};
  const defaults = asOptionalRecord(doc.defaults) ?? {};
  const execution = asOptionalRecord(doc.execution) ?? {};
  const retention = asOptionalRecord(doc.retention) ?? {};
  const router = asOptionalRecord(doc.router) ?? {};
  const honeybee = asOptionalRecord(doc.honeybee) ?? {};
  const onFailure = normalizeOnFailure(asOptionalRecord(defaults.onFailure ?? defaults.on_failure), "defaults.onFailure");
  return {
    webhook: {
      bind: stringOr(webhook.bind, DEFAULT_DAEMON_CONFIG.webhook.bind),
      port: numberOr(webhook.port, DEFAULT_DAEMON_CONFIG.webhook.port),
      publicUrl: optionalString(webhook.publicUrl ?? webhook.public_url),
      relay: normalizeWebhookRelay(webhook, relay),
    },
    defaults: {
      contextTimeout: stringOr(defaults.contextTimeout ?? defaults.context_timeout, DEFAULT_DAEMON_CONFIG.defaults.contextTimeout),
      commandTimeout: stringOr(defaults.commandTimeout ?? defaults.command_timeout, DEFAULT_DAEMON_CONFIG.defaults.commandTimeout),
      hiveStartingWait: stringOr(defaults.hiveStartingWait ?? defaults.hive_starting_wait, DEFAULT_DAEMON_CONFIG.defaults.hiveStartingWait),
      tickMs: numberOr(defaults.tickMs ?? defaults.tick_ms, DEFAULT_DAEMON_CONFIG.defaults.tickMs),
      triggerReloadMs: numberOr(defaults.triggerReloadMs ?? defaults.trigger_reload_ms, DEFAULT_DAEMON_CONFIG.defaults.triggerReloadMs),
      bindingGcMs: numberOr(defaults.bindingGcMs ?? defaults.binding_gc_ms, DEFAULT_DAEMON_CONFIG.defaults.bindingGcMs),
      ...(onFailure ? { onFailure } : {}),
    },
    execution: normalizeExecution(execution),
    retention: normalizeRetention(retention),
    router: normalizeDaemonRouter(router),
    honeybee: normalizeHoneybeeConfig(honeybee),
    ...normalizeHints(asOptionalRecord(doc.hints)),
  };
}

function normalizeHints(raw: AnyRecord | undefined): Pick<DaemonConfig, "hints"> {
  if (!raw) return {};
  const url = requiredString(raw.url, "hints.url");
  const protocol = new URL(url).protocol;
  if (protocol !== "http:" && protocol !== "https:") throw new Error(`hints.url must be http or https (got "${protocol}")`);
  const bearer = optionalString(raw.bearer);
  return { hints: { url, ...(bearer ? { bearer } : {}) } };
}

function normalizeHoneybeeConfig(raw: AnyRecord): DaemonConfig["honeybee"] {
  const bin = optionalString(raw.bin);
  if (bin !== undefined && !isAbsolute(bin)) throw new Error(`honeybee.bin must be an absolute path (got "${bin}")`);
  return bin ? { bin } : {};
}

function normalizeDaemonRouter(raw: AnyRecord): DaemonConfig["router"] {
  const bindingRetention = stringOr(raw.bindingRetention ?? raw.binding_retention, DEFAULT_DAEMON_CONFIG.router.bindingRetention);
  parseDuration(bindingRetention);
  return { bindingRetention };
}

function positiveOr(value: unknown, fallback: number): number {
  const number = numberOr(value, fallback);
  return Number.isFinite(number) && number > 0 ? number : fallback;
}

function normalizeRetention(raw: AnyRecord): RetentionConfig {
  const jobsMaxAge = stringOr(raw.jobsMaxAge ?? raw.jobs_max_age, DEFAULT_DAEMON_CONFIG.retention.jobsMaxAge);
  parseDuration(jobsMaxAge);
  return {
    jobsMaxAge,
    jobsKeepLastPerTrigger: Math.max(
      0,
      Math.floor(numberOr(raw.jobsKeepLastPerTrigger ?? raw.jobs_keep_last_per_trigger, DEFAULT_DAEMON_CONFIG.retention.jobsKeepLastPerTrigger)),
    ),
    jobsMaxPerTrigger: Math.max(0, Math.floor(numberOr(raw.jobsMaxPerTrigger ?? raw.jobs_max_per_trigger, DEFAULT_DAEMON_CONFIG.retention.jobsMaxPerTrigger))),
    jobsMaxTotal: Math.max(0, Math.floor(numberOr(raw.jobsMaxTotal ?? raw.jobs_max_total, DEFAULT_DAEMON_CONFIG.retention.jobsMaxTotal))),
    jobsWarnFiles: positiveOr(raw.jobsWarnFiles ?? raw.jobs_warn_files, DEFAULT_DAEMON_CONFIG.retention.jobsWarnFiles),
    jobsWarnMb: positiveOr(raw.jobsWarnMb ?? raw.jobs_warn_mb, DEFAULT_DAEMON_CONFIG.retention.jobsWarnMb),
    jobsGcMs: numberOr(raw.jobsGcMs ?? raw.jobs_gc_ms, DEFAULT_DAEMON_CONFIG.retention.jobsGcMs),
    ledgerMaxMb: numberOr(raw.ledgerMaxMb ?? raw.ledger_max_mb, DEFAULT_DAEMON_CONFIG.retention.ledgerMaxMb),
  };
}

function normalizeWebhookRelay(webhook: AnyRecord, relay: AnyRecord): WebhookRelayConfig {
  return {
    secret: optionalString(relay.secret ?? webhook.relaySecret ?? webhook.relay_secret),
    maxAgeSeconds: numberOr(
      relay.maxAgeSeconds ?? relay.max_age_seconds ?? webhook.relayMaxAgeSeconds ?? webhook.relay_max_age_seconds,
      DEFAULT_DAEMON_CONFIG.webhook.relay.maxAgeSeconds,
    ),
  };
}

export function idFromPath(path: string): string {
  return basename(path, extname(path));
}

export function slugify(value: string): string {
  const slug = value
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, "-")
    .replace(/^-+|-+$/g, "");
  return slug || "trigger";
}

function normalizeTrigger(raw: AnyRecord, fallbackId?: string, fallbackTimestamp?: string): Trigger {
  const now = fallbackTimestamp ?? new Date().toISOString();
  const name = stringOr(raw.name, fallbackId ?? "trigger");
  const id = stringOr(raw.id, fallbackId ?? slugify(name));
  const source = normalizeSource(asRecord(raw.source, "trigger.source"));
  const delivery = normalizeDelivery(raw.delivery === undefined ? undefined : asRecord(raw.delivery, "trigger.delivery"));
  const router = normalizeRouter(asOptionalRecord(raw.router));
  const actionRaw = asOptionalRecord(raw.action);
  if (!actionRaw && !router) throw new Error("Trigger requires either [trigger.action] or [trigger.router]");
  return {
    id,
    name,
    description: optionalString(raw.description),
    cwd: optionalString(raw.cwd),
    tags: stringArray(raw.tags),
    enabled: booleanOr(raw.enabled, true),
    source,
    filter: normalizeFilter(asOptionalRecord(raw.filter)),
    delivery,
    retry: normalizeRetry(asOptionalRecord(raw.retry)),
    onFailure: normalizeOnFailure(asOptionalRecord(raw.onFailure ?? raw.on_failure), "trigger.onFailure"),
    context: normalizeContext(asOptionalRecord(raw.context)),
    lifecycle: normalizeLifecycle(asOptionalRecord(raw.lifecycle)),
    router,
    action: actionRaw ? normalizeAction(actionRaw) : undefined,
    createdAt: stringOr(raw.createdAt ?? raw.created_at, now),
    updatedAt: stringOr(raw.updatedAt ?? raw.updated_at, now),
  };
}

function normalizeLifecycle(raw: AnyRecord | undefined): TriggerLifecycle | undefined {
  if (!raw) return undefined;
  const expiresAt = optionalString(raw.expiresAt ?? raw.expires_at);
  if (expiresAt && Number.isNaN(new Date(expiresAt).getTime())) throw new Error(`Invalid lifecycle expiresAt: ${expiresAt}`);
  const maxDeliveries = optionalNumber(raw.maxDeliveries ?? raw.max_deliveries);
  const deliveries = optionalNumber(raw.deliveries);
  return {
    temporary: booleanOr(raw.temporary, false),
    expiresAt,
    maxDeliveries: maxDeliveries === undefined ? undefined : Math.max(1, maxDeliveries),
    deliveries: deliveries === undefined ? undefined : Math.max(0, deliveries),
  };
}

function normalizeExecution(raw: AnyRecord): ExecutionProfile {
  const rawShellArgs = raw.shellArgs ?? raw.shell_args;
  return {
    shell: stringOr(raw.shell, DEFAULT_DAEMON_CONFIG.execution.shell),
    shellArgs: Array.isArray(rawShellArgs) ? stringArray(rawShellArgs) : DEFAULT_DAEMON_CONFIG.execution.shellArgs,
    inheritEnv: booleanOr(raw.inheritEnv ?? raw.inherit_env, DEFAULT_DAEMON_CONFIG.execution.inheritEnv),
    env: stringRecord(asOptionalRecord(raw.env)) ?? {},
  };
}

function normalizeSource(raw: AnyRecord): Source {
  const kind = stringOr(raw.kind, "");
  if (kind === "schedule") {
    return { kind, timing: normalizeTiming(asRecord(raw.timing, "trigger.source.timing")) };
  }
  if (kind === "poll") {
    return { kind, poll: normalizePoll(asRecord(raw.poll, "trigger.source.poll")) };
  }
  if (kind === "webhook") {
    return { kind, webhook: normalizeWebhook(asRecord(raw.webhook, "trigger.source.webhook")) };
  }
  if (kind === "manual") return { kind };
  throw new Error(`Unsupported source kind: ${kind || "(missing)"}`);
}

function normalizeTiming(raw: AnyRecord): ScheduleTiming {
  const type = stringOr(raw.type, "");
  const missedFirePolicy = normalizeMissedFirePolicy(raw.missedFirePolicy ?? raw.missed_fire_policy);
  if (type !== "every" && (raw.startAt ?? raw.start_at) !== undefined) throw new Error(`trigger.source.timing.startAt applies only to type = "every"`);
  if (type === "cron") {
    const expression = requiredString(raw.expression, "trigger.source.timing.expression");
    const timezone = stringOr(raw.timezone, "UTC");
    validateCronTiming(expression, timezone);
    return {
      type,
      expression,
      timezone,
      ...(missedFirePolicy ? { missedFirePolicy } : {}),
    };
  }
  if (type === "every") {
    const interval = requiredString(raw.interval, "trigger.source.timing.interval");
    parseDuration(interval);
    const startAt = optionalString(raw.startAt ?? raw.start_at);
    if (startAt !== undefined && Number.isNaN(new Date(startAt).getTime())) throw new Error(`Invalid every schedule startAt: ${startAt}`);
    return { type, interval, ...(startAt !== undefined ? { startAt } : {}), ...(missedFirePolicy ? { missedFirePolicy } : {}) };
  }
  if (type === "once") {
    const at = requiredString(raw.at, "trigger.source.timing.at");
    if (Number.isNaN(new Date(at).getTime())) throw new Error(`Invalid once schedule time: ${at}`);
    return { type, at, ...(missedFirePolicy ? { missedFirePolicy } : {}) };
  }
  throw new Error(`Unsupported schedule timing type: ${type || "(missing)"}`);
}

function normalizePoll(raw: AnyRecord): PollSpec {
  const interval = requiredString(raw.interval, "trigger.source.poll.interval");
  parseDuration(interval);
  const emit = stringOr(raw.emit, "per-item");
  if (emit !== "per-item" && emit !== "per-poll") throw new Error(`Unsupported poll emit mode: ${emit}`);
  const baseline = booleanOr(raw.baseline, false);
  const items = optionalString(raw.items);
  const itemIdPath = optionalString(raw.itemIdPath ?? raw.item_id_path);
  return {
    interval,
    emit,
    ...(baseline ? { baseline } : {}),
    ...(items ? { items } : {}),
    ...(itemIdPath ? { itemIdPath } : {}),
    fetch: normalizePollFetch(asRecord(raw.fetch, "trigger.source.poll.fetch")),
    cursor: normalizePollCursor(asRecord(raw.cursor, "trigger.source.poll.cursor")),
  };
}

function normalizePollFetch(raw: AnyRecord): PollFetch {
  const kind = stringOr(raw.kind, "");
  if (kind === "command") return { kind, command: requiredString(raw.command, "fetch.command"), cwd: optionalString(raw.cwd) };
  if (kind === "http") {
    return {
      kind,
      method: stringOr(raw.method, "GET"),
      url: requiredString(raw.url, "fetch.url"),
      headers: stringRecord(asOptionalRecord(raw.headers)),
      ...(optionalString(raw.body) !== undefined ? { body: optionalString(raw.body) } : {}),
    };
  }
  if (kind === "file") return { kind, path: requiredString(raw.path, "fetch.path") };
  throw new Error(`Unsupported poll fetch kind: ${kind || "(missing)"}`);
}

function normalizePollCursor(raw: AnyRecord): PollCursor {
  const strategy = stringOr(raw.strategy, "");
  if (strategy === "append-offset") return { strategy };
  if (strategy === "hash") return { strategy };
  if (strategy === "jsonpath") return { strategy, jsonpath: requiredString(raw.jsonpath, "cursor.jsonpath") };
  throw new Error(`Unsupported poll cursor strategy: ${strategy || "(missing)"}`);
}

function normalizeWebhook(raw: AnyRecord): WebhookSpec {
  return {
    path: requiredString(raw.path, "trigger.source.webhook.path").replace(/^\/+/, ""),
    secret: optionalString(raw.secret),
    transform: stringRecord(asOptionalRecord(raw.transform)),
    deliveryIdHeader: optionalString(raw.deliveryIdHeader ?? raw.delivery_id_header)?.toLowerCase(),
    deliveryIdPath: optionalString(raw.deliveryIdPath ?? raw.delivery_id_path),
  };
}

function normalizeDelivery(raw: AnyRecord | undefined): Delivery {
  const value = raw ?? {};
  const maxConcurrent = Math.max(1, numberOr(value.maxConcurrent ?? value.max_concurrent, 1));
  const maxQueued = optionalNumber(value.maxQueued ?? value.max_queued);
  return {
    mode: normalizeDeliveryMode(value),
    maxConcurrent,
    ...(maxQueued === undefined ? {} : { maxQueued: Math.max(1, Math.floor(maxQueued)) }),
  };
}

const RETRY_ON_PATTERN = /^(transport|timeout|exit|status:[1-5](\d\d|xx)|[a-z][a-z0-9_]*)$/;

function normalizeRetry(raw: AnyRecord | undefined): RetryPolicy | undefined {
  if (!raw) return undefined;
  const maxAttempts = Math.max(1, Math.floor(numberOr(raw.maxAttempts ?? raw.max_attempts, 1)));
  const backoff = stringOr(raw.backoff, "2s");
  const maxBackoff = stringOr(raw.maxBackoff ?? raw.max_backoff, "5m");
  const maxElapsed = stringOr(raw.maxElapsed ?? raw.max_elapsed, "1h");
  for (const [label, value] of [["backoff", backoff], ["maxBackoff", maxBackoff], ["maxElapsed", maxElapsed]] as const) {
    if (parseDuration(value) <= 0) throw new Error(`trigger.retry.${label} must be a positive duration`);
  }
  const policy: RetryPolicy = { maxAttempts, backoff, maxBackoff, maxElapsed };
  if (raw.on !== undefined) {
    if (!Array.isArray(raw.on)) throw new Error("trigger.retry.on must be an array of strings");
    const on = stringArray(raw.on).map((item) => item.trim().toLowerCase());
    const invalid = on.find((item) => !RETRY_ON_PATTERN.test(item));
    if (invalid !== undefined) throw new Error(`trigger.retry.on: unsupported entry "${invalid}"; use transport, timeout, exit, status:<code>, status:<n>xx or a hive error code`);
    policy.on = on;
  }
  return policy;
}

function normalizeOnFailure(raw: AnyRecord | undefined, label: string): OnFailurePolicy | undefined {
  if (!raw) return undefined;
  const policy: OnFailurePolicy = {};
  if (raw.after !== undefined) {
    const after = numberOr(raw.after, Number.NaN);
    if (!Number.isInteger(after) || after < 1) throw new Error(`${label}.after must be a whole number of at least 1`);
    policy.after = after;
  }
  if (raw.cooldown !== undefined) {
    const cooldown = String(raw.cooldown);
    parseDuration(cooldown);
    policy.cooldown = cooldown;
  }
  if (raw.disabled !== undefined) policy.disabled = booleanOr(raw.disabled, false);
  const action = asOptionalRecord(raw.action);
  if (raw.action !== undefined && !action) throw new Error(`Expected table at ${label}.action`);
  if (action) policy.action = normalizeAction(action);
  return policy;
}

function normalizeDeliveryMode(raw: AnyRecord): DeliveryMode {
  const modeRaw = asOptionalRecord(raw.mode);
  const strategyValue = modeRaw?.strategy ?? raw.strategy ?? raw.mode;
  if (strategyValue === undefined) return { strategy: "immediate" };
  const strategy = stringOr(strategyValue, "");
  if (strategy === "immediate") return { strategy };
  if (strategy === "throttled") {
    const interval = requiredString(modeRaw?.interval ?? raw.interval, "trigger.delivery.interval");
    parseDuration(interval);
    return { strategy, interval, collect: booleanOr(modeRaw?.collect ?? raw.collect, false) };
  }
  if (strategy === "batched") {
    const window = requiredString(modeRaw?.window ?? raw.window, "trigger.delivery.window");
    parseDuration(window);
    return { strategy, window, maxBatch: Math.max(1, numberOr(modeRaw?.maxBatch ?? modeRaw?.max_batch ?? raw.maxBatch ?? raw.max_batch, DEFAULT_MAX_BATCH)) };
  }
  if (strategy === "debounced") {
    const quietPeriod = requiredString(
      modeRaw?.quietPeriod ?? modeRaw?.quiet_period ?? raw.quietPeriod ?? raw.quiet_period,
      "trigger.delivery.quietPeriod",
    );
    parseDuration(quietPeriod);
    return { strategy, quietPeriod };
  }
  throw new Error(`Unsupported delivery mode: ${strategy || "(missing)"}`);
}

function normalizeFilter(raw: AnyRecord | undefined): Filter | undefined {
  if (!raw) return undefined;
  return raw as Filter;
}

function normalizeContext(raw: AnyRecord | undefined): ContextResolver | undefined {
  if (!raw) return undefined;
  if (raw.sources !== undefined && !Array.isArray(raw.sources)) {
    throw new Error("trigger.context.sources must be an array of tables — use [[trigger.context.sources]]");
  }
  const sources = Array.isArray(raw.sources)
    ? raw.sources.map((entry, index) => normalizeContextSource(asRecord(entry, `trigger.context.sources[${index}]`)))
    : undefined;
  return {
    sources,
    static: stringRecord(asOptionalRecord(raw.static)),
  };
}

function normalizeContextSource(raw: AnyRecord): ContextSource {
  const kind = stringOr(raw.kind, "");
  const variable = requiredString(raw.var, "context source var");
  if (kind === "command") {
    return { var: variable, kind, command: requiredString(raw.command, "context command"), cwd: optionalString(raw.cwd), timeout: optionalString(raw.timeout) };
  }
  if (kind === "http") {
    return { var: variable, kind, url: requiredString(raw.url, "context url"), jsonpath: optionalString(raw.jsonpath), timeout: optionalString(raw.timeout) };
  }
  if (kind === "file") return { var: variable, kind, path: requiredString(raw.path, "context file path"), timeout: optionalString(raw.timeout) };
  if (kind === "honeybee") return { var: variable, kind, query: requiredString(raw.query, "context honeybee query"), timeout: optionalString(raw.timeout) };
  throw new Error(`Unsupported context source kind: ${kind || "(missing)"}`);
}

function normalizeRouter(raw: AnyRecord | undefined): RouterConfig | undefined {
  if (!raw) return undefined;
  const plugin = requiredString(raw.plugin, "trigger.router.plugin");
  const openOn = eventList(raw.openOn ?? raw.open_on, "trigger.router.openOn");
  const closeOn = eventList(raw.closeOn ?? raw.close_on, "trigger.router.closeOn");
  const onOpen = normalizeAction(asRecord(raw.onOpen ?? raw.on_open, "trigger.router.onOpen"));
  const onActivity = normalizeAction(asRecord(raw.onActivity ?? raw.on_activity, "trigger.router.onActivity"));
  const onCloseRaw = asOptionalRecord(raw.onClose ?? raw.on_close);
  const onClose = onCloseRaw ? normalizeAction(onCloseRaw) : undefined;
  return {
    plugin,
    openOn,
    closeOn,
    openWhen: normalizeFilter(asOptionalRecord(raw.openWhen ?? raw.open_when)),
    idleTtl: optionalString(raw.idleTtl ?? raw.idle_ttl),
    onOpen,
    onActivity,
    onClose,
  };
}

const REMOVED_HONEYBEE_RUNS = new Map([
  ["buz", 'use run = "send" instead.'],
  ["comb", 'schedule a run = "spawn" or run = "send" instead.'],
  ["flow", 'schedule a run = "spawn" or run = "send" instead.'],
  ["loop", 'schedule a run = "spawn" or run = "send" instead.'],
]);

export function removedActionMessage(kind: string, run?: string): string | undefined {
  if (kind === "hermes") return 'action kind "hermes" was removed from Pollinate; use a "command" action that runs hermes instead.';
  const replacement = kind === "honeybee" && run !== undefined ? REMOVED_HONEYBEE_RUNS.get(run) : undefined;
  return replacement ? `honeybee run "${run}" was removed from Pollinate; ${replacement}` : undefined;
}

export function removedActionMessageIn(action: Action | undefined): string | undefined {
  if (!action) return undefined;
  if (action.kind === "sequence") {
    for (const step of action.actions ?? []) {
      const message = removedActionMessageIn(step.action);
      if (message) return message;
    }
    return undefined;
  }
  return removedActionMessage(action.kind, (action as { run?: string }).run);
}

function normalizeAction(raw: AnyRecord): Action {
  const kind = stringOr(raw.kind, "");
  const removed = removedActionMessage(kind, optionalString(raw.run));
  if (removed) throw new Error(removed);
  if (kind === "sequence") {
    const mode = optionalString(raw.mode) ?? "serial";
    if (mode !== "serial" && mode !== "parallel") throw new Error(`Unsupported sequence mode: ${mode}`);
    const actions = Array.isArray(raw.actions)
      ? raw.actions.map((entry, index) => normalizeActionStep(asRecord(entry, `trigger.action.actions[${index}]`)))
      : [];
    if (actions.length === 0) throw new Error("Sequence actions require at least one action");
    return {
      kind,
      mode,
      primary: optionalString(raw.primary),
      continueOnError: optionalBoolean(raw.continueOnError ?? raw.continue_on_error),
      actions,
    };
  }
  if (kind === "command") {
    return {
      kind,
      command: requiredString(raw.command, "trigger.action.command"),
      cwd: optionalString(raw.cwd),
      timeout: optionalString(raw.timeout),
    };
  }
  if (kind === "http") {
    return {
      kind,
      method: stringOr(raw.method, "POST"),
      url: requiredString(raw.url, "trigger.action.url"),
      headers: stringRecord(asOptionalRecord(raw.headers)),
      body: optionalString(raw.body),
      timeout: optionalString(raw.timeout),
    };
  }
  if (kind === "honeybee") {
    const run = stringOr(raw.run, "");
    if (run === "spawn") {
      const colony = optionalString(raw.colony);
      const tags = [...stringArray(raw.tags), ...(colony ? [`colony=${colony}`] : [])];
      return {
        kind,
        run,
        agent: requiredString(raw.agent ?? raw.bee, "trigger.action.agent"),
        name: optionalString(raw.name),
        account: optionalString(raw.account ?? raw.home),
        ...(tags.length ? { tags } : {}),
        title: optionalString(raw.title),
        cwd: optionalString(raw.cwd),
        yolo: optionalBoolean(raw.yolo),
        args: stringArray(raw.args ?? raw.beeArgs ?? raw.bee_args),
        message: optionalString(raw.message ?? raw.prompt),
        timeout: optionalString(raw.timeout),
      };
    }
    if (run === "send") {
      return {
        kind,
        run,
        target: requiredString(raw.target, "trigger.action.target"),
        message: requiredString(raw.message ?? raw.prompt, "trigger.action.message"),
        urgency: optionalUrgency(raw.urgency),
        timeout: optionalString(raw.timeout),
      };
    }
    if (run === "stop" || run === "kill") {
      return { kind, run: "stop", target: requiredString(raw.target, "trigger.action.target"), timeout: optionalString(raw.timeout) };
    }
    throw new Error(`Unsupported honeybee run mode: ${run || "(missing)"}`);
  }
  if (kind === "emit") {
    return { kind, subject: requiredString(raw.subject, "trigger.action.subject"), payload: optionalString(raw.payload) };
  }
  throw new Error(`Unsupported action kind: ${kind || "(missing)"}`);
}

const HIVE_URGENCIES = ["now", "next", "idle"] as const;

function optionalUrgency(value: unknown): HiveUrgency | undefined {
  const urgency = optionalString(value);
  if (urgency === undefined) return undefined;
  if (!(HIVE_URGENCIES as readonly string[]).includes(urgency)) throw new Error(`trigger.action.urgency must be one of ${HIVE_URGENCIES.join(", ")} (got "${urgency}")`);
  return urgency as HiveUrgency;
}

function normalizeActionStep(raw: AnyRecord): ActionStep {
  const nested = asOptionalRecord(raw.action);
  const actionRaw = nested ?? withoutStepOnlyFields(raw);
  return {
    id: optionalString(raw.id),
    action: normalizeAction(actionRaw),
  };
}

function withoutStepOnlyFields(raw: AnyRecord): AnyRecord {
  const copy: AnyRecord = { ...raw };
  delete copy.id;
  return copy;
}

function eventList(value: unknown, label: string): string[] {
  const list = stringArray(value).filter((item) => item.length > 0);
  if (list.length === 0) throw new Error(`Missing required event list: ${label}`);
  return list;
}

function normalizeMissedFirePolicy(value: unknown): ScheduleTiming["missedFirePolicy"] | undefined {
  if (value === undefined) return undefined;
  const policy = String(value);
  if (policy === "skip" || policy === "fire-once" || policy === "fire-all") return policy;
  throw new Error(`Unsupported missed-fire policy: ${policy}`);
}

type CronValidationFields = {
  dayOfMonth: Set<number>;
  month: Set<number>;
  domAny: boolean;
  dowAny: boolean;
};

function validateCronTiming(expression: string, timezone: string): void {
  try {
    new Intl.DateTimeFormat(undefined, { timeZone: timezone });
  } catch {
    throw new Error(`Invalid cron timezone: ${timezone}`);
  }

  const fields = parseCronValidationFields(expression);
  if (!fields.domAny && fields.dowAny && !hasPossibleDayOfMonth(fields.dayOfMonth, fields.month)) {
    throw new Error(`Cron expression can never match a selected day in selected months: ${expression}`);
  }
}

function parseCronValidationFields(expression: string): CronValidationFields {
  const parts = expression.trim().split(/\s+/);
  if (parts.length !== 5) throw new Error(`Cron expression must have 5 fields: ${expression}`);
  const [minute, hour, dom, month, dow] = parts;
  parseCronValidationField(minute, 0, 59);
  parseCronValidationField(hour, 0, 23);
  const dayOfMonth = parseCronValidationField(dom, 1, 31);
  const months = parseCronValidationField(month, 1, 12);
  parseCronValidationField(dow.replace(/\b7\b/g, "0"), 0, 6);
  return {
    dayOfMonth,
    month: months,
    domAny: dom === "*",
    dowAny: dow === "*",
  };
}

function parseCronValidationField(field: string, min: number, max: number): Set<number> {
  const out = new Set<number>();
  for (const token of field.split(",")) {
    if (!token) throw new Error(`Invalid cron field "${field}"`);
    const [rangePart, stepPart] = token.split("/");
    const step = stepPart ? Number(stepPart) : 1;
    if (!Number.isInteger(step) || step <= 0) throw new Error(`Invalid cron step: ${token}`);
    let start: number;
    let end: number;
    if (rangePart === "*") {
      start = min;
      end = max;
    } else if (rangePart.includes("-")) {
      const [rawStart, rawEnd] = rangePart.split("-");
      start = Number(rawStart);
      end = Number(rawEnd);
    } else {
      start = Number(rangePart);
      end = start;
    }
    if (!Number.isInteger(start) || !Number.isInteger(end) || start < min || end > max || start > end) {
      throw new Error(`Invalid cron field "${field}"`);
    }
    for (let value = start; value <= end; value += step) out.add(value);
  }
  return out;
}

function hasPossibleDayOfMonth(dayOfMonth: Set<number>, months: Set<number>): boolean {
  for (const month of months) {
    const maxDay = month === 2 ? 29 : [4, 6, 9, 11].includes(month) ? 30 : 31;
    for (const day of dayOfMonth) {
      if (day <= maxDay) return true;
    }
  }
  return false;
}

function stripRuntimeDates(trigger: Trigger): AnyRecord {
  return {
    id: trigger.id,
    name: trigger.name,
    description: trigger.description,
    cwd: trigger.cwd,
    tags: trigger.tags,
    enabled: trigger.enabled,
    source: trigger.source,
    filter: trigger.filter,
    delivery: deliveryToToml(trigger.delivery),
    retry: trigger.retry,
    onFailure: trigger.onFailure,
    context: trigger.context,
    lifecycle: trigger.lifecycle,
    router: trigger.router,
    action: trigger.action,
    createdAt: trigger.createdAt,
    updatedAt: trigger.updatedAt,
  };
}

function deliveryToToml(delivery: Delivery): AnyRecord {
  const { strategy } = delivery.mode;
  return {
    mode: strategy,
    maxConcurrent: delivery.maxConcurrent,
    ...(delivery.maxQueued === undefined ? {} : { maxQueued: delivery.maxQueued }),
    ...Object.fromEntries(Object.entries(delivery.mode).filter(([key]) => key !== "strategy")),
  };
}

function asRecord(value: unknown, label: string): AnyRecord {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new Error(`Expected table at ${label}`);
  return value as AnyRecord;
}

function asOptionalRecord(value: unknown): AnyRecord | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
  return value as AnyRecord;
}

function requiredString(value: unknown, label: string): string {
  const out = optionalString(value);
  if (!out) throw new Error(`Missing required string: ${label}`);
  return out;
}

function optionalString(value: unknown): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value === "string") return value;
  return String(value);
}

function stringOr(value: unknown, fallback: string): string {
  return optionalString(value) ?? fallback;
}

function booleanOr(value: unknown, fallback: boolean): boolean {
  if (typeof value === "boolean") return value;
  if (typeof value === "string") return value === "true";
  return fallback;
}

function optionalBoolean(value: unknown): boolean | undefined {
  if (value === undefined || value === null) return undefined;
  return booleanOr(value, false);
}

function numberOr(value: unknown, fallback: number): number {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "bigint") return Number(value);
  if (typeof value === "string" && value.trim() !== "" && Number.isFinite(Number(value))) return Number(value);
  return fallback;
}

function optionalNumber(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  const number = numberOr(value, Number.NaN);
  return Number.isFinite(number) ? number : undefined;
}

function stringArray(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value.map((item) => String(item));
}

function stringRecord(value: AnyRecord | undefined): Record<string, string> | undefined {
  if (!value) return undefined;
  const entries = Object.entries(value).map(([key, val]) => [key, String(val)] as const);
  return Object.fromEntries(entries);
}
