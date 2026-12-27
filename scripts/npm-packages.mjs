// Assembles the npm packages to publish, from the binaries of a release.
//
//   node scripts/npm-packages.mjs <binaries> <output>
//
// <binaries> has one directory per platform, named like its package (pgworker-linux-x64), holding
// the binary. Writes a package for each of them, and `@tifosiblack/pgworker`, which depends on all of
// them so that npm installs the one that fits. Their version is the one in Cargo.toml.
import fs from "node:fs";
import path from "node:path";
import { workspaceVersion } from "./release.mjs";

// The Linux binaries are static, so they need neither glibc nor musl.
const PLATFORMS = ["linux-x64", "linux-arm64", "darwin-x64", "darwin-arm64", "windows-x64"];

const [binaries, output] = process.argv.slice(2);
if (!output) throw new Error("usage: node scripts/npm-packages.mjs <binaries> <output>");

const root = path.resolve(import.meta.dirname, "..");
const source = path.join(root, "packages/pgworker");
const version = workspaceVersion(fs.readFileSync(path.join(root, "Cargo.toml"), "utf8"));
const { devDependencies, scripts, ...base } = JSON.parse(
    fs.readFileSync(path.join(source, "package.json"), "utf8"),
);

function writePackage(manifest, readme) {
    const directory = path.join(output, path.basename(manifest.name));
    fs.mkdirSync(directory, { recursive: true });
    fs.writeFileSync(path.join(directory, "package.json"), `${JSON.stringify(manifest, null, 2)}\n`);
    fs.writeFileSync(path.join(directory, "README.md"), readme);
    for (const license of ["LICENSE-MIT", "LICENSE-APACHE"]) {
        fs.copyFileSync(path.join(root, license), path.join(directory, license));
    }
    return directory;
}

const optionalDependencies = {};
for (const platform of PLATFORMS) {
    const [system, cpu] = platform.split("-");
    const windows = system === "windows";
    const name = `pgworker-${platform}`;
    const file = windows ? "pgworker.exe" : "pgworker";
    const manifest = {
        name,
        version,
        description: `The pgworker binary for ${platform}`,
        license: base.license,
        repository: base.repository,
        homepage: base.homepage,
        os: [windows ? "win32" : system],
        cpu: [cpu],
        files: [file],
    };
    const directory = writePackage(
        manifest,
        `# ${name}\n\nThe ${platform} binary of [${base.name}](https://www.npmjs.com/package/${base.name}). Install that package instead.\n`,
    );
    fs.copyFileSync(path.join(binaries, name, file), path.join(directory, file));
    // Artifacts of GitHub Actions lose the executable bit.
    fs.chmodSync(path.join(directory, file), 0o755);
    optionalDependencies[name] = version;
}

const directory = writePackage(
    { ...base, version, optionalDependencies },
    fs.readFileSync(path.join(source, "README.md"), "utf8"),
);
for (const part of base.files) {
    fs.cpSync(path.join(source, part), path.join(directory, part), { recursive: true });
}
console.log(`${base.name} ${version} and ${PLATFORMS.length} platform packages are in ${output}`);
