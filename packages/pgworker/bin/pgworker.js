#!/usr/bin/env node
import { spawn } from "node:child_process";
import { constants } from "node:os";
import { isatty } from "node:tty";
import { binaryPath } from "../src/index.js";

let binary;
try {
    binary = binaryPath();
} catch (error) {
    console.error(`error: ${error.message}`);
    process.exit(1);
}
const args = process.argv.slice(2);
// Tasks run on what runs this script, unless configured otherwise.
const env = { PGWORKER_RUNTIME: process.execPath, ...process.env };

// Becoming the binary, where possible, lets it receive signals directly. A worker needs them to
// finish its running jobs before it exits.
if (process.execve && !process.versions.bun) {
    // It warns that it is experimental.
    process.removeAllListeners("warning");
    process.execve(binary, [binary, ...args], env);
}

const child = spawn(binary, args, { stdio: "inherit", env });
// A terminal sends Ctrl-C to the binary too, and a second one would cut its shutdown short.
const inTerminal = [0, 1, 2].some((fd) => isatty(fd));
process.on("SIGINT", () => inTerminal || child.kill("SIGINT"));
process.on("SIGTERM", () => child.kill("SIGTERM"));
child.on("error", (error) => {
    console.error(`error: failed to run ${binary}: ${error.message}`);
    process.exit(1);
});
child.on("exit", (code, signal) => process.exit(code ?? 128 + constants.signals[signal]));
