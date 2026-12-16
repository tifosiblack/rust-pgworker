# Security policy

## Supported versions

rust-pgworker is pre-1.0. Security fixes go into the latest `0.x` release. Older releases are not
patched.

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub's
[private vulnerability reporting](https://github.com/tifosiblack/rust-pgworker/security/advisories/new)
rather than a public issue. Include the affected version, a description of the impact, and steps or
SQL that reproduce it.

The fix is developed in the private advisory, released, and the reporter is credited unless they
prefer otherwise.

## Scope

rust-pgworker executes background jobs with the privileges of the configured database role, so
issues such as SQL injection in the job queue functions, privilege escalation via task execution,
unintended job data exposure through the admin functions, and authentication bypass in any exposed
admin API examples are in scope.
