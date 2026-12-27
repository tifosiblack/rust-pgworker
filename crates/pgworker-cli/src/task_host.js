// Runs the JavaScript and TypeScript tasks of a directory for the pgworker binary, which embeds
// this file and evaluates it with Node.js or Bun (see task_host.rs for the other end).
//
// Both sides exchange one JSON message per line over a loopback connection, which leaves stdout and
// stderr to the tasks. The connection closing means that the worker has stopped, or died.
//
// This is evaluated as a plain script, hence `getBuiltinModule` rather than imports.
"use strict";

const [fs, net, path, url] = ["fs", "net", "path", "url"].map((name) =>
    process.getBuiltinModule(`node:${name}`),
);

const { port, token, directory } = JSON.parse(process.env.PGWORKER_TASK_HOST);
delete process.env.PGWORKER_TASK_HOST;

const TASK_FILE = /(?<!\.d)\.[cm]?[jt]s$/;

/** Every task file under `dir`, as [identifier, path] pairs: `tasks/a/b.ts` is the task `a/b`. */
function findTasks(dir, prefix = "") {
    return fs
        .readdirSync(dir, { withFileTypes: true })
        .filter((entry) => !entry.name.startsWith(".") && entry.name !== "node_modules")
        .flatMap((entry) => {
            const file = path.join(dir, entry.name);
            // Follows symbolic links, unlike the methods of `entry`.
            if (fs.statSync(file).isDirectory()) return findTasks(file, `${prefix}${entry.name}/`);
            if (!TASK_FILE.test(entry.name)) return [];
            return [[prefix + entry.name.replace(TASK_FILE, ""), file]];
        });
}

async function loadTasks() {
    const tasks = new Map();
    for (const [identifier, file] of findTasks(directory)) {
        if (tasks.has(identifier)) {
            throw new Error(`two files define the task '${identifier}', one of them is ${file}`);
        }
        let module;
        try {
            module = await import(url.pathToFileURL(file).href);
        } catch (error) {
            console.error(error);
            const hint =
                error?.code === "ERR_UNKNOWN_FILE_EXTENSION"
                    ? " (running TypeScript needs Node.js 22.18 or newer, or Bun)"
                    : "";
            throw new Error(`failed to load ${file}: ${messageOf(error)}${hint}`);
        }
        // A CommonJS file compiled from `export default` has its function one level deeper.
        const task = module.default?.default ?? module.default;
        if (typeof task !== "function") {
            throw new Error(`${file} must export a function as its default export`);
        }
        tasks.set(identifier, task);
    }
    return tasks;
}

function messageOf(error) {
    return String(error?.message || error);
}

const socket = net.connect({ port, host: "127.0.0.1", noDelay: true });
const send = (message) => socket.write(`${JSON.stringify(message)}\n`);

let tasks;
let lastRequest = 0;
const requests = new Map();

function addJob(identifier, payload = {}, options = {}) {
    return new Promise((resolve, reject) => {
        const request = ++lastRequest;
        // First, as it throws if the payload cannot be serialized.
        send({ type: "add_job", request, job: { ...options, identifier, payload } });
        requests.set(request, { resolve, reject });
    });
}

const withDates = (job) => ({
    ...job,
    run_at: new Date(job.run_at),
    created_at: new Date(job.created_at),
});

async function run(call, job) {
    try {
        const task = tasks.get(job.task_identifier);
        if (!task) throw new Error(`the task '${job.task_identifier}' no longer exists`);
        await task(job.payload, { job: withDates(job), addJob });
        send({ type: "done", call });
    } catch (error) {
        console.error(`Task '${job.task_identifier}' failed (job ${job.id}):`, error);
        send({ type: "done", call, error: messageOf(error) });
    }
}

function receive(message) {
    if (message.type === "run") {
        run(message.call, message.job);
    } else if (message.type === "job_added") {
        const { resolve, reject } = requests.get(message.request);
        requests.delete(message.request);
        if (message.job) resolve(withDates(message.job));
        else reject(new Error(message.error));
    }
}

let partial = "";
socket.setEncoding("utf8");
socket.on("data", (chunk) => {
    const lines = chunk.split("\n");
    lines[0] = partial + lines[0];
    partial = lines.pop();
    for (const line of lines) receive(JSON.parse(line));
});
socket.on("error", () => process.exit(1));
socket.on("close", () => process.exit(0));

// Ctrl-C and some supervisors signal every process at once. The worker decides when to stop: it
// first lets running tasks finish.
for (const signal of ["SIGINT", "SIGTERM"]) process.on(signal, () => {});

send({ token });
loadTasks().then(
    (loaded) => {
        tasks = loaded;
        send({ type: "ready", tasks: [...tasks.keys()] });
    },
    (error) => send({ type: "load_failed", error: messageOf(error) }),
);
