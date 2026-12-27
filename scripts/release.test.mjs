import assert from "node:assert/strict";
import { test } from "node:test";
import {
    bumpFromNotes,
    nextVersion,
    releaseChangelog,
    setPathDependencyVersions,
    setWorkspaceVersion,
    unreleasedNotes,
    workspaceVersion,
} from "./release.mjs";

const changelog = "# Changelog\n\n## Unreleased\n\n### Fixed\n\n- A bug\n  on two lines.\n\n## 0.2.0\n\n### Added\n\n- Old.\n";

test("moves the unreleased entries under the new version", () => {
    assert.equal(
        releaseChangelog(changelog, "0.2.1"),
        "# Changelog\n\n## Unreleased\n\n## 0.2.1\n\n### Fixed\n\n- A bug\n  on two lines.\n\n## 0.2.0\n\n### Added\n\n- Old.\n",
    );
});

test("refuses a changelog with nothing to release", () => {
    assert.throws(() => unreleasedNotes(releaseChangelog(changelog, "0.2.1")), /nothing to release/);
    assert.throws(() => unreleasedNotes("# Changelog\n\n## 0.2.0\n\n- old\n"), /no "## Unreleased"/);
});

test("chooses the bump from the headings above the entries", () => {
    assert.equal(bumpFromNotes("### Fixed\n\n- a\n\n### Documentation\n\n- b", "0.2.0"), "patch");
    assert.equal(bumpFromNotes("### Fixed\n\n- a\n\n### Added\n\n- b", "0.2.0"), "minor");
    assert.equal(bumpFromNotes("- no heading", "0.2.0"), "minor");
    assert.equal(bumpFromNotes("### Fixed\n\n- **Breaking for library users:** a", "0.2.0"), "minor");
    assert.equal(bumpFromNotes("### Fixed\n\n- **Breaking for library users:** a", "1.2.0"), "major");
    assert.equal(bumpFromNotes("### Breaking\n\n- a", "1.2.0"), "major");
});

test("computes the next version", () => {
    assert.equal(nextVersion("0.2.3", "auto", "### Fixed\n\n- a"), "0.2.4");
    assert.equal(nextVersion("0.2.3", "minor", ""), "0.3.0");
    assert.equal(nextVersion("0.2.3", "major", ""), "1.0.0");
    assert.equal(nextVersion("0.9.0", "0.10.0", ""), "0.10.0");
    assert.throws(() => nextVersion("0.2.3", "0.2.3", ""), /not newer/);
    assert.throws(() => nextVersion("0.2.3", "0.1.9", ""), /not newer/);
    assert.throws(() => nextVersion("0.2.3", "v1", ""), /not a version/);
});

test("bumps only the workspace version and its path dependencies", () => {
    const cargo = '[workspace]\nmembers = []\n\n[workspace.package]\nedition = "2024"\nversion = "0.2.0"\n\n[workspace.dependencies]\ntokio = { version = "0.2.0" }\n';
    assert.equal(workspaceVersion(cargo), "0.2.0");
    assert.equal(setWorkspaceVersion(cargo, "0.3.0"), cargo.replace('version = "0.2.0"\n', 'version = "0.3.0"\n'));

    const dependencies =
        'clap = { version = "0.2.0" }\npgworker-db = { path = "crates/pgworker-db", version = "0.2.0" }\npgworker = { path = "crates/pgworker", version = "0.2.0" }\n';
    assert.equal(
        setPathDependencyVersions(dependencies, "0.3.0"),
        'clap = { version = "0.2.0" }\npgworker-db = { path = "crates/pgworker-db", version = "0.3.0" }\npgworker = { path = "crates/pgworker", version = "0.3.0" }\n',
    );
});
