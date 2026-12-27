import { createRequire } from "node:module";

/** The path of the pgworker binary for this platform, or of the one in PGWORKER_BIN. */
export function binaryPath() {
    if (process.env.PGWORKER_BIN) return process.env.PGWORKER_BIN;

    const { platform, arch } = process;
    const name = `pgworker-${platform}-${arch}`;
    const file = platform === "win32" ? "pgworker.exe" : "pgworker";
    try {
        return createRequire(import.meta.url).resolve(`${name}/${file}`);
    } catch {
        throw new Error(
            `the package ${name} is not installed. Either pgworker has no binary for this platform, or ` +
                "optional dependencies were left out of the installation. " +
                "Set PGWORKER_BIN to use a binary you built yourself.",
        );
    }
}
