import type { HintsConfig, Job, JsonValue } from "./types.js";
import type { PollinateStore } from "./store.js";
import { redactSecretValues, resolveSecret } from "./secrets.js";

const HINT_TIMEOUT_MS = 3_000;
const MAX_HINTS_IN_FLIGHT = 8;
const MAX_EMIT_PAYLOAD_BYTES = 16 * 1024;

export type EmitNotice = { jobId?: string; triggerId?: string; subject: string; payload: JsonValue | string | undefined; cursor: string };

type Hint =
  | { kind: "job"; jobId: string; triggerId: string; status: string; deliveryId?: string; cursor: string }
  | { kind: "emit"; jobId: string | null; triggerId: string | null; subject: string; payload?: JsonValue | string; truncated?: true; cursor: string };

export class HintSender {
  private inFlight = new Set<Promise<void>>();

  constructor(
    private readonly store: PollinateStore,
    private readonly config: HintsConfig,
  ) {}

  jobTerminal(job: Job, cursor: string): void {
    this.post({
      kind: "job",
      jobId: job.id,
      triggerId: job.triggerId,
      status: job.status,
      ...(job.deliveryId ? { deliveryId: job.deliveryId } : {}),
      cursor,
    });
  }

  emitted(notice: EmitNotice): void {
    const base = { kind: "emit" as const, jobId: notice.jobId ?? null, triggerId: notice.triggerId ?? null, subject: notice.subject, cursor: notice.cursor };
    const size = Buffer.byteLength(JSON.stringify(notice.payload ?? null), "utf8");
    this.post(size > MAX_EMIT_PAYLOAD_BYTES ? { ...base, truncated: true } : { ...base, ...(notice.payload === undefined ? {} : { payload: notice.payload }) });
  }

  async drain(): Promise<void> {
    await Promise.allSettled([...this.inFlight]);
  }

  private post(hint: Hint): void {
    if (this.inFlight.size >= MAX_HINTS_IN_FLIGHT) {
      void this.store.appendLedger({ event: "pollinate.hint.dropped", kind: hint.kind, job_id: hint.jobId, in_flight: this.inFlight.size }).catch(() => undefined);
      return;
    }
    const sending = this.send(hint).catch((error: unknown) =>
      this.store
        .appendLedger({ event: "pollinate.hint.failed", kind: hint.kind, job_id: hint.jobId, error: hintError(error) })
        .catch(() => undefined),
    );
    this.inFlight.add(sending);
    void sending.finally(() => this.inFlight.delete(sending));
  }

  private async send(hint: Hint): Promise<void> {
    const headers: Record<string, string> = { "content-type": "application/json" };
    const bearer = this.config.bearer ? await resolveSecret(this.config.bearer) : undefined;
    if (bearer !== undefined && /[\r\n\0]/.test(bearer)) throw new Error("[hints].bearer contains characters that are not allowed in a header");
    if (bearer !== undefined) headers.authorization = `Bearer ${bearer}`;
    const secretValues = bearer === undefined ? [] : [bearer];
    try {
      const response = await fetch(this.config.url, { method: "POST", headers, body: JSON.stringify(hint), signal: AbortSignal.timeout(HINT_TIMEOUT_MS) });
      await response.body?.cancel().catch(() => undefined);
      if (!response.ok) throw new Error(`hint receiver answered HTTP ${response.status}`);
    } catch (error) {
      if (error instanceof Error && error.name !== "TimeoutError" && error.name !== "AbortError") throw new Error(redactSecretValues(error.message, secretValues));
      throw error;
    }
  }
}

function hintError(error: unknown): string {
  if (error instanceof Error && (error.name === "TimeoutError" || error.name === "AbortError")) return `hint timed out after ${HINT_TIMEOUT_MS}ms`;
  return error instanceof Error ? error.message : String(error);
}
