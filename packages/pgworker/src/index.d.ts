/** A job, with the column names of the database. */
export interface Job<Payload = unknown> {
    id: string;
    task_identifier: string;
    payload: Payload;
    queue_name: string | null;
    run_at: Date;
    /** Counts the attempt in progress. */
    attempts: number;
    max_attempts: number;
    last_error: string | null;
    created_at: Date;
    key: string | null;
    priority: number;
    flags: string[] | null;
}

/** When, where and how to run a job. */
export interface TaskSpec {
    /** Jobs in the same queue run one after the other. */
    queueName?: string;
    /** Defaults to now. */
    runAt?: Date;
    /** Defaults to 25. */
    maxAttempts?: number;
    /** Replaces the job that has the same key, or as `jobKeyMode` says. */
    jobKey?: string;
    jobKeyMode?: "replace" | "preserve_run_at" | "unsafe_dedupe";
    /** Lower numbers run first. Defaults to 0. */
    priority?: number;
    flags?: string[];
}

export interface TaskHelpers<Payload = unknown> {
    job: Job<Payload>;
    /** Queues another job. */
    addJob(identifier: string, payload?: unknown, spec?: TaskSpec): Promise<Job>;
}

/**
 * The default export of a file in the task directory. The job succeeds when it returns; if it
 * throws, the job is retried later.
 *
 * `Payload` is not checked at runtime: validate payloads you do not control.
 */
export type Task<Payload = unknown> = (
    payload: Payload,
    helpers: TaskHelpers<Payload>,
) => unknown;

/** The path of the pgworker binary for this platform, or of the one in PGWORKER_BIN. */
export function binaryPath(): string;
