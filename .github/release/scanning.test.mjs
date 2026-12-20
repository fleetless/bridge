// SPDX-License-Identifier: Apache-2.0
// Tests of .github/release/scanning.mjs. Every repository carries both files
// byte-identical.
//
//   node --test .github/release/scanning.test.mjs
import assert from 'node:assert/strict'
import { execFileSync, spawnSync } from 'node:child_process'
import { createHash, randomUUID } from 'node:crypto'
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { GITLEAKS_CONFIG, SCANNERS, auditFindings, auditIgnores, checkPinTags, checkPins, evaluate, findingLine, gitleaksArgs, grypeFindings, logOpts, readAllowlist, readPins, scannerFile, secretRange, verifyArchive } from './scanning.mjs'

const here = dirname(fileURLToPath(import.meta.url))
const script = join(here, 'scanning.mjs')
const NOW = '2026-12-05'

const entry = (over = {}) => ({
  id: 'GHSA-c859-jr93-m5j4',
  package: 'minimatch',
  reachable: false,
  reason: 'Build only: not in the image.',
  review_by: '2027-03-04',
  ...over,
})
const list = (...advisories) => ({ $comment: 'test', advisories })
const finding = (over = {}) => ({ id: 'GHSA-c859-jr93-m5j4', package: 'minimatch', severity: 'moderate', ...over })

test('an allowlisted finding passes', () => {
  const r = evaluate([finding()], list(entry()), { now: NOW })
  assert.deepEqual(r.problems, [])
  assert.equal(r.accepted.length, 1)
})

test('a finding without an entry fails', () => {
  const r = evaluate([finding(), finding({ id: 'GHSA-p6mc-m468-83gw' })], list(entry()), { now: NOW })
  assert.equal(r.problems.length, 1)
  assert.match(r.problems[0], /^unlisted GHSA-p6mc-m468-83gw minimatch/)
})

test('the same id under another package is another entry', () => {
  const r = evaluate([finding({ package: 'tar' })], list(entry()), { now: NOW })
  assert.ok(r.problems.some((p) => p.startsWith('unlisted GHSA-c859-jr93-m5j4 tar')))
  assert.ok(r.problems.some((p) => p.startsWith('stale GHSA-c859-jr93-m5j4 minimatch')))
})

test('an entry past review_by fails, the day itself still passes', () => {
  assert.deepEqual(evaluate([finding()], list(entry({ review_by: NOW })), { now: NOW }).problems, [])
  const r = evaluate([finding()], list(entry({ review_by: '2026-12-04' })), { now: NOW })
  assert.equal(r.problems.length, 1)
  assert.match(r.problems[0], /^expired /)
})

test('review_by at most 92 days ahead, 30 for a reachable entry', () => {
  assert.deepEqual(readAllowlist(list(entry({ review_by: '2027-03-07' })), { now: NOW }).problems, [])
  assert.match(readAllowlist(list(entry({ review_by: '2027-03-08' })), { now: NOW }).problems[0], /more than 92 days/)
  assert.deepEqual(readAllowlist(list(entry({ reachable: true, review_by: '2027-01-04' })), { now: NOW }).problems, [])
  assert.match(readAllowlist(list(entry({ reachable: true, review_by: '2027-01-05' })), { now: NOW }).problems[0], /more than 30 days/)
})

test('a stale entry fails the audit and only warns the image scan', () => {
  const audit = evaluate([], list(entry()), { now: NOW, staleFails: true })
  assert.match(audit.problems[0], /^stale /)
  const image = evaluate([], list(entry()), { now: NOW, staleFails: false })
  assert.deepEqual(image.problems, [])
  assert.match(image.warnings[0], /^stale /)
})

test('invalid entries fail, each with its reason', () => {
  const cases = [
    [{ id: 'CVE-2024' }, /not a GHSA, CVE or GO id/],
    [{ id: 'GHSA-aaaa-bbbb-cccc' }, /not a GHSA, CVE or GO id/],
    [{ package: ' ' }, /package is empty/],
    [{ reachable: 'no' }, /reachable is not true or false/],
    [{ reason: '' }, /reason is empty/],
    [{ reason: 'one\ntwo' }, /more than one line/],
    [{ review_by: '2027-02-30' }, /not a date/],
    [{ review_by: 'soon' }, /not a date/],
  ]
  for (const [over, re] of cases) {
    const { problems } = readAllowlist(list(entry(over)), { now: NOW })
    assert.equal(problems.length, 1, JSON.stringify(over))
    assert.match(problems[0], re)
  }
  assert.deepEqual(readAllowlist(list(entry({ id: 'CVE-2025-12345' })), { now: NOW }).problems, [])
  assert.deepEqual(readAllowlist(list(entry({ id: 'GO-2026-6612', package: 'stdlib' })), { now: NOW }).problems, [])
  assert.match(readAllowlist({}, { now: NOW }).problems[0], /no "advisories" array/)
})

test('a duplicate entry fails', () => {
  assert.match(readAllowlist(list(entry(), entry()), { now: NOW }).problems[0], /^duplicate /)
})

test('a public repository keeps its reason to one short line', () => {
  const long = entry({ reason: 'x'.repeat(161) })
  assert.deepEqual(readAllowlist(list(long), { now: NOW }).problems, [])
  assert.match(readAllowlist(list(long), { now: NOW, isPublic: true }).problems[0], /longer than 160/)
  assert.deepEqual(readAllowlist(list(entry({ reason: 'x'.repeat(160) })), { now: NOW, isPublic: true }).problems, [])
})

test('pnpm audit output: one finding per advisory', () => {
  const report = {
    advisories: {
      1: { github_advisory_id: 'GHSA-p6mc-m468-83gw', module_name: 'minimatch', severity: 'moderate', title: 't' },
      2: { github_advisory_id: 'GHSA-c859-jr93-m5j4', module_name: 'minimatch', severity: 'moderate', title: 't' },
    },
    metadata: {},
  }
  assert.deepEqual(auditFindings(report).map((f) => f.id), ['GHSA-p6mc-m468-83gw', 'GHSA-c859-jr93-m5j4'])
  assert.deepEqual(auditFindings({ advisories: {}, metadata: {} }), [])
  assert.throws(() => auditFindings({ error: { code: 'ECONNRESET' } }), /not a pnpm audit report/)
})

test('Grype: only High and Critical with a fix are gated', () => {
  const m = (id, severity, state, name = 'libssl3') => ({
    vulnerability: { id, severity, fix: { state, versions: state === 'fixed' ? ['3.0.17'] : [] } },
    artifact: { name, version: '3.0.15', type: 'deb' },
  })
  const { gated, counts } = grypeFindings({
    matches: [
      m('CVE-2025-0001', 'Critical', 'fixed'),
      m('CVE-2025-0002', 'High', 'not-fixed'),
      m('CVE-2025-0003', 'High', 'wont-fix'),
      m('CVE-2025-0004', 'Medium', 'fixed'),
      m('GHSA-c859-jr93-m5j4', 'High', 'fixed', 'minimatch'),
    ],
  })
  assert.deepEqual(gated.map((g) => `${g.id} ${g.package}`), ['CVE-2025-0001 libssl3', 'GHSA-c859-jr93-m5j4 minimatch'])
  assert.deepEqual(counts.High, { fixed: 1, other: 2 })
  assert.throws(() => grypeFindings({}), /not a Grype JSON report/)
  const located = grypeFindings({ matches: [{ ...m('CVE-2025-0001', 'High', 'fixed', 'tar'), artifact: { name: 'tar', version: '7', type: 'npm', locations: [{ path: '/b/package.json' }, { path: '/a/package.json' }, { path: '/a/package.json' }] } }] })
  assert.deepEqual(located.gated[0].locations, ['/a/package.json', '/b/package.json'])
})

test('image: an entry with a location excuses only findings under it', () => {
  const npm = '/usr/local/lib/node_modules/npm/'
  const f = (path) => finding({ id: 'GHSA-9239-v992-p74f', package: 'tar', severity: 'High', locations: [path] })
  const doc = list(entry({ id: 'GHSA-9239-v992-p74f', package: 'tar', location: npm }))
  assert.deepEqual(evaluate([f(`${npm}node_modules/tar/package.json`)], doc, { now: NOW, locations: true }).problems, [])
  const app = evaluate([f('/app/node_modules/tar/package.json')], doc, { now: NOW, locations: true, staleFails: false })
  assert.match(app.problems[0], /^unlisted GHSA-9239-v992-p74f tar .* at \/app\/node_modules\/tar\/package\.json$/)
  assert.match(app.warnings[0], /^stale GHSA-9239-v992-p74f tar \/usr\/local\/lib\/node_modules\/npm\//)
  // Without a location an entry excuses the package anywhere, as before.
  assert.deepEqual(evaluate([f('/app/x/package.json')], list(entry({ id: 'GHSA-9239-v992-p74f', package: 'tar' })), { now: NOW, locations: true }).problems, [])
  // The same id and package at two locations are two entries, not a duplicate.
  assert.deepEqual(readAllowlist(list(entry({ location: '/a/' }), entry({ location: '/b/' }), entry()), { now: NOW, locations: true }).problems, [])
  assert.match(readAllowlist(list(entry({ location: '/a/' })), { now: NOW }).problems[0], /location applies to image findings only/)
  assert.match(readAllowlist(list(entry({ location: 'usr/lib' })), { now: NOW, locations: true }).problems[0], /not an absolute path/)
  // A location is a directory: it holds its own paths, never a sibling that shares its prefix.
  for (const loc of ['/usr/local/lib/node_modules/npm', npm]) {
    const by = list(entry({ id: 'GHSA-9239-v992-p74f', package: 'tar', location: loc }))
    assert.deepEqual(evaluate([f(`${npm}node_modules/tar/package.json`)], by, { now: NOW, locations: true }).problems, [], loc)
    assert.match(evaluate([f('/usr/local/lib/node_modules/npm-foo/node_modules/tar/package.json')], by, { now: NOW, locations: true, staleFails: false }).problems[0], /^unlisted GHSA-9239-v992-p74f tar .* at \/usr\/local\/lib\/node_modules\/npm-foo\//, loc)
  }
  const file = list(entry({ id: 'GHSA-9239-v992-p74f', package: 'tar', location: '/usr/bin/node' }))
  assert.deepEqual(evaluate([f('/usr/bin/node')], file, { now: NOW, locations: true }).problems, [], 'the path itself')
})

test('pins: a SHA with its release tag passes, anything else fails', () => {
  const sha = 'fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09'
  const good = [
    `      - uses: actions/checkout@${sha} # v5.1.0`,
    `        uses: actions/cache/restore@${sha} # v4.3.0`,
    '    uses: ./.github/workflows/verified-main.yml',
    `      - uses: 'actions/checkout@${sha}' # v5.1.0`,
    `      - uses: docker://alpine@sha256:${'a'.repeat(64)}`,
  ].join('\n')
  assert.deepEqual(checkPins(good, 'w.yml'), [])
  const bad = [
    '      - uses: actions/checkout@v5',
    `      - uses: actions/checkout@${sha}`,
    `      - uses: actions/checkout@${sha} # v5`,
    `      - uses: actions/checkout@${sha.slice(0, 39)} # v5.1.0`,
    '      - uses: docker://alpine:3',
  ].join('\n')
  const problems = checkPins(bad, 'w.yml')
  assert.equal(problems.length, 5)
  assert.match(problems[0], /^w\.yml:1: actions\/checkout@v5 is not pinned/)
  assert.match(problems[1], /^w\.yml:2: .* has no "# vX\.Y\.Z"/)
})

test('pins: each tag must name the pinned commit', () => {
  const sha = 'fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09'
  const other = 'a0853c24544627f65ddf259abe73b1d18a591444'
  const text = [
    `      - uses: actions/checkout@${sha} # v5.1.0`,
    `      - uses: actions/checkout@${sha} # v5.1.0`,
    `      - uses: actions/cache/restore@${other} # v4.3.0`,
    `      - uses: actions/setup-node@${other} # v9.9.9`,
  ].join('\n')
  const { pins } = readPins(text, 'w.yml')
  assert.deepEqual(pins.map((p) => p.repo), ['actions/checkout', 'actions/checkout', 'actions/cache', 'actions/setup-node'])
  const asked = []
  const tags = { 'actions/checkout v5.1.0': sha, 'actions/cache v4.3.0': sha }
  const { problems, tags: resolved } = checkPinTags(pins, (repo, tag) => { asked.push(`${repo} ${tag}`); return tags[`${repo} ${tag}`] ?? null })
  assert.equal(resolved, 3)
  assert.deepEqual(asked, ['actions/checkout v5.1.0', 'actions/cache v4.3.0', 'actions/setup-node v9.9.9'], 'each tag asked once')
  assert.deepEqual(problems, [
    `w.yml:3: actions/cache@${other} is not v4.3.0, which is ${sha}`,
    'w.yml:4: actions/setup-node has no tag v9.9.9',
  ])
})

test('pins: the CLI resolves tags with git ls-remote, or not at all with --offline', () => {
  const dir = mkdtempSync(join(tmpdir(), 'scanning-'))
  try {
    const sha = 'fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09'
    const wf = join(dir, 'wf')
    mkdirSync(wf)
    writeFileSync(join(wf, 'a.yml'), `jobs:\n  x:\n    steps:\n      - uses: actions/checkout@${sha} # v5.1.0\n`)
    const bin = join(dir, 'bin')
    mkdirSync(bin)
    const calls = join(dir, 'calls')
    // A stand-in git: the annotated tag's own object first, then the commit it peels to.
    writeFileSync(join(bin, 'git'), `#!/bin/sh
echo "$*" >> "${calls}"
printf '%s\\trefs/tags/v5.1.0\\n%s\\trefs/tags/v5.1.0^{}\\n' 1111111111111111111111111111111111111111 "$PEELED"
`)
    chmodSync(join(bin, 'git'), 0o755)
    const run = (peeled, ...extra) => spawnSync(process.execPath, [script, 'pins', '--dir', wf, ...extra], { encoding: 'utf8', env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, PEELED: peeled } })
    const ok = run(sha)
    assert.equal(ok.status, 0, ok.stdout + ok.stderr)
    assert.match(ok.stdout, /1 tag\(s\) resolved/)
    assert.match(readFileSync(calls, 'utf8'), /^ls-remote https:\/\/github\.com\/actions\/checkout\.git refs\/tags\/v5\.1\.0 refs\/tags\/v5\.1\.0\^\{\}$/m)
    const moved = run('2'.repeat(40))
    assert.equal(moved.status, 1)
    assert.match(moved.stdout, /a\.yml:4: actions\/checkout@fbc6f399\S+ is not v5\.1\.0, which is 2{40}/)
    const offline = run('2'.repeat(40), '--offline')
    assert.equal(offline.status, 0)
    assert.match(offline.stdout, /not checked against their tags \(--offline\)/)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('allowlist: the CLI checks a list without a report', () => {
  const dir = mkdtempSync(join(tmpdir(), 'scanning-'))
  try {
    const allow = join(dir, 'image-scan-allowlist.json')
    const env = { ...process.env, SCANNING_TODAY: NOW }
    writeFileSync(allow, JSON.stringify(list(entry({ location: '/usr/' }))))
    const ok = spawnSync(process.execPath, [script, 'allowlist', allow, '--image'], { env, encoding: 'utf8' })
    assert.equal(ok.status, 0, ok.stdout)
    assert.match(ok.stdout, /valid, 1 entry/)
    writeFileSync(allow, JSON.stringify(list(entry({ review_by: '2026-12-04' }))))
    const expired = spawnSync(process.execPath, [script, 'allowlist', allow, '--image'], { env, encoding: 'utf8' })
    assert.equal(expired.status, 1)
    assert.match(expired.stdout, /expired entry 0/)
    writeFileSync(allow, JSON.stringify(list(entry({ reason: 'x'.repeat(161) }))))
    assert.equal(spawnSync(process.execPath, [script, 'allowlist', allow], { env, encoding: 'utf8' }).status, 0)
    assert.equal(spawnSync(process.execPath, [script, 'allowlist', allow, '--public'], { env, encoding: 'utf8' }).status, 1)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test("audit: pnpm's own ignore lists are refused, the allowlist is the one place", () => {
  const dir = mkdtempSync(join(tmpdir(), 'scanning-'))
  try {
    writeFileSync(join(dir, 'package.json'), JSON.stringify({ name: 'x', pnpm: { overrides: {} } }))
    assert.deepEqual(auditIgnores([dir, dir]), [])
    writeFileSync(join(dir, 'pnpm-workspace.yaml'), 'auditConfig:\n  ignoreGhsas:\n    - GHSA-c859-jr93-m5j4\n')
    assert.deepEqual(auditIgnores([dir, dir]), [join(dir, 'pnpm-workspace.yaml')])
    writeFileSync(join(dir, 'package.json'), JSON.stringify({ name: 'x', pnpm: { auditConfig: { ignoreCves: ['CVE-2025-1'] } } }))
    assert.equal(auditIgnores([dir]).length, 2)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

// The CLI, with a stand-in `pnpm` first on PATH: it prints nothing useful twice,
// then a report, so the retry is what makes the run pass.
test('audit: retries while pnpm prints no report, then gates the report', () => {
  const dir = mkdtempSync(join(tmpdir(), 'scanning-'))
  try {
    const bin = join(dir, 'bin')
    const counter = join(dir, 'count')
    writeFileSync(counter, '0')
    mkdirSync(bin)
    const report = JSON.stringify({ advisories: { 1: { github_advisory_id: 'GHSA-c859-jr93-m5j4', module_name: 'minimatch', severity: 'moderate', title: 'ReDoS' } }, metadata: {} })
    writeFileSync(join(bin, 'pnpm'), `#!/bin/sh
n=$(cat "${counter}"); n=$((n + 1)); echo "$n" > "${counter}"
if [ "$n" -lt 3 ]; then echo "ERR_PNPM_AUDIT_BAD_RESPONSE" >&2; exit 1; fi
printf '%s' '${report}'; exit 1
`)
    chmodSync(join(bin, 'pnpm'), 0o755)
    const allow = join(dir, 'allow.json')
    writeFileSync(allow, JSON.stringify(list(entry())))
    const env = { ...process.env, PATH: `${bin}:${process.env.PATH}`, SCANNING_TODAY: NOW, GITHUB_STEP_SUMMARY: '' }
    writeFileSync(join(dir, 'package.json'), '{"name":"x"}')
    const ok = spawnSync(process.execPath, [script, 'audit', '--dir', dir, '--allowlist', allow], { env, encoding: 'utf8' })
    assert.equal(ok.status, 0, ok.stdout + ok.stderr)
    assert.equal(readFileSync(counter, 'utf8').trim(), '3')
    assert.match(ok.stderr, /try 1 of 3/)

    writeFileSync(allow, JSON.stringify(list()))
    writeFileSync(counter, '5')
    const refused = spawnSync(process.execPath, [script, 'audit', '--dir', dir, '--allowlist', allow], { env, encoding: 'utf8' })
    assert.equal(refused.status, 1)
    assert.match(refused.stdout, /unlisted GHSA-c859-jr93-m5j4 minimatch/)

    writeFileSync(join(bin, 'pnpm'), '#!/bin/sh\necho offline >&2; exit 1\n')
    const broken = spawnSync(process.execPath, [script, 'audit', '--dir', dir, '--allowlist', allow], { env, encoding: 'utf8' })
    assert.equal(broken.status, 2, 'no report is no pass')
    assert.match(broken.stderr, /printed no report after 3 tries/)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('image: the CLI writes its verdict to the step summary', () => {
  const dir = mkdtempSync(join(tmpdir(), 'scanning-'))
  try {
    const rep = join(dir, 'grype.json')
    writeFileSync(rep, JSON.stringify({ matches: [{ vulnerability: { id: 'CVE-2025-0001', severity: 'Critical', fix: { state: 'fixed', versions: ['2'] } }, artifact: { name: 'zlib1g', version: '1', type: 'deb' } }] }))
    const allow = join(dir, 'allow.json')
    writeFileSync(allow, JSON.stringify(list()))
    const sum = join(dir, 'summary.md')
    const env = { ...process.env, SCANNING_TODAY: NOW, GITHUB_STEP_SUMMARY: sum }
    const r = spawnSync(process.execPath, [script, 'image', '--report', rep, '--allowlist', allow], { env, encoding: 'utf8' })
    assert.equal(r.status, 1)
    assert.match(readFileSync(sum, 'utf8'), /image scan: refused: 1 problem/)
    writeFileSync(allow, JSON.stringify(list(entry({ id: 'CVE-2025-0001', package: 'zlib1g' }), entry())))
    const ok = spawnSync(process.execPath, [script, 'image', '--report', rep, '--allowlist', allow], { env, encoding: 'utf8' })
    assert.equal(ok.status, 0, ok.stdout)
    assert.match(ok.stdout, /::warning::image scan: stale GHSA-c859-jr93-m5j4 minimatch/)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('pins: the CLI reads every workflow in the directory', () => {
  const dir = mkdtempSync(join(tmpdir(), 'scanning-'))
  try {
    writeFileSync(join(dir, 'a.yml'), 'jobs:\n  x:\n    steps:\n      - uses: actions/checkout@v5\n')
    writeFileSync(join(dir, 'b.yaml'), 'jobs: {}\n')
    const r = spawnSync(process.execPath, [script, 'pins', '--dir', dir, '--offline'], { encoding: 'utf8' })
    assert.equal(r.status, 1)
    assert.match(r.stdout, /a\.yml:4: actions\/checkout@v5 is not pinned/)
    assert.match(r.stdout, /2 workflow\(s\)/)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('an unknown command cannot pass', () => {
  const r = spawnSync(process.execPath, [script, 'audits'], { encoding: 'utf8' })
  assert.equal(r.status, 2)
})

test('leaks: the range follows the event', () => {
  const sha = (c) => c.repeat(40)
  const h = sha('c')
  const known = new Set([sha('a'), sha('b'), h, 'origin/main'])
  // `ahead` is what origin/main..head counts; any other range counts `other`.
  const git = (ahead, other = 1) => ({ isCommit: (x) => known.has(x), count: (r) => (r.startsWith('origin/main..') ? ahead : other) })
  assert.equal(secretRange({ event: 'pull_request', base: sha('a'), head: h }, git(0)), `${sha('a')}..${h}`)
  assert.throws(() => secretRange({ event: 'pull_request', base: sha('d'), head: h }, git(0)), /not in this checkout/)
  assert.throws(() => secretRange({ event: 'pull_request', base: '', head: h }, git(0)), /not in this checkout/)
  assert.throws(() => secretRange({ event: 'pull_request', base: sha('a'), head: h }, git(0, 0)), /holds no commit/)
  // A head that is not here is an error on every event: it would scan nothing.
  for (const event of ['pull_request', 'push', 'workflow_dispatch', 'workflow_call']) {
    assert.throws(() => secretRange({ event, base: sha('a'), before: sha('b'), head: sha('f') }, git(1)), /head f{40} is not a commit/, event)
    assert.throws(() => secretRange({ event, base: sha('a'), head: '' }, git(1)), /head \(none\)/, event)
  }
  // A branch push reads every commit main lacks, not only the newest push.
  assert.equal(secretRange({ event: 'push', before: sha('b'), head: h }, git(2)), `origin/main..${h}`)
  assert.equal(secretRange({ event: 'push', before: sha('0'), head: h }, git(3)), `origin/main..${h}`)
  // A push to main: main lacks nothing, so what was pushed.
  assert.equal(secretRange({ event: 'push', before: sha('b'), head: h }, git(0)), `${sha('b')}..${h}`)
  // A first push of main, a before the checkout lacks, a before..head with nothing in it: the head alone.
  assert.equal(secretRange({ event: 'push', before: sha('0'), head: h }, git(0)), `-1 ${h}`)
  assert.equal(secretRange({ event: 'push', before: sha('e'), head: h }, git(0)), `-1 ${h}`)
  assert.equal(secretRange({ event: 'push', before: sha('b'), head: h }, git(0, 0)), `-1 ${h}`)
  assert.equal(secretRange({ event: 'workflow_dispatch', head: h }, git(2)), `origin/main..${h}`)
  assert.equal(secretRange({ event: 'workflow_dispatch', head: h }, git(0)), `-1 ${h}`)
  assert.equal(secretRange({ event: 'workflow_call', head: h }, git(0)), `-1 ${h}`)
  // count throws when git cannot count: that is no empty range either.
  const broken = { isCommit: (x) => known.has(x), count: () => { throw new Error('git rev-list --count: fatal') } }
  assert.throws(() => secretRange({ event: 'push', before: sha('b'), head: h }, broken), /fatal/)
})

const repo = () => {
  const dir = mkdtempSync(join(tmpdir(), 'scanning-git-'))
  const env = { ...process.env, GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.invalid', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.invalid', GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' }
  const g = (...a) => execFileSync('git', a, { cwd: dir, encoding: 'utf8', env }).trim()
  const commit = (file, text, msg) => { writeFileSync(join(dir, file), text); g('add', file); g('commit', '-qm', msg); return g('rev-parse', 'HEAD') }
  const io = {
    isCommit: (x) => spawnSync('git', ['cat-file', '-e', `${x}^{commit}`], { cwd: dir }).status === 0,
    count: (r) => Number(g('rev-list', '--count', r)),
  }
  g('init', '-q', '-b', 'main')
  return { dir, g, commit, io, env }
}

test('leaks: the range is what git log reads, in a real repository', () => {
  const { dir, g, commit, io } = repo()
  try {
    const c1 = commit('f', '1', 'c1')
    const c2 = commit('f', '2', 'c2')
    const c3 = commit('f', '3', 'c3')
    const range = secretRange({ event: 'pull_request', base: c1, head: c3 }, io)
    assert.equal(g('rev-list', '--count', range), '2')
    assert.equal(secretRange({ event: 'push', before: c2, head: c3 }, io), `${c2}..${c3}`, 'no origin/main here: what was pushed')
    assert.equal(secretRange({ event: 'workflow_dispatch', head: c3 }, io), `-1 ${c3}`, 'no origin/main here')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('leaks: a file .gitattributes keeps out of diffs is still shown to gitleaks', () => {
  const { dir, g, commit } = repo()
  try {
    const base = commit('.gitattributes', '*.secret -diff\n*.bin binary\n', 'attributes')
    const value = ['planted', randomUUID()].join('-')
    commit('app.secret', `token=${value}\n`, 'marked -diff')
    commit('blob.bin', `token=${value}-bin\n`, 'marked binary')
    const range = `${base}..HEAD`
    assert.doesNotMatch(g('log', '-p', range), new RegExp(value), 'plain git log -p hides both')
    const shown = g('log', '-p', ...logOpts(range).split(' '))
    assert.match(shown, new RegExp(`token=${value}(?!-bin)`))
    assert.match(shown, new RegExp(`token=${value}-bin`))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('leaks: a clean push on top of a leaky one still reads the leaky commit', () => {
  const { dir, g, commit, io } = repo()
  try {
    const m = commit('f', 'main', 'main')
    g('update-ref', 'refs/remotes/origin/main', m)
    g('checkout', '-qb', 'topic')
    const leaky = commit('k', 'the value', 'push 1 adds it')
    const clean = commit('k', 'gone', 'push 2 removes it')
    const range = secretRange({ event: 'push', before: leaky, head: clean }, io)
    assert.equal(range, `origin/main..${clean}`)
    assert.ok(g('rev-list', range).split('\n').includes(leaky))
    // The same push landing on main: main lacks nothing, so before..after.
    g('update-ref', 'refs/remotes/origin/main', clean)
    assert.equal(secretRange({ event: 'push', before: leaky, head: clean }, io), `${leaky}..${clean}`)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('leaks: the CLI refuses a head it does not have, before any download', () => {
  const { dir, commit, env } = repo()
  try {
    const c1 = commit('f', '1', 'c1')
    for (const [event, extra] of [['pull_request', { BASE_SHA: c1 }], ['push', { BEFORE_SHA: c1 }], ['workflow_call', {}]]) {
      const r = spawnSync(process.execPath, [script, 'leaks'], { cwd: dir, encoding: 'utf8', env: { ...env, EVENT: event, HEAD_SHA: '2'.repeat(40), ...extra, GITHUB_STEP_SUMMARY: '' } })
      assert.equal(r.status, 2, `${event}: ${r.stdout}${r.stderr}`)
      assert.match(r.stderr, /head 2{40} is not a commit in this checkout/)
      assert.doesNotMatch(r.stderr, /install: gitleaks/)
    }
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('leaks: gitleaks always redacts, reads the range with merges and reports to a file, not the log', () => {
  const args = gitleaksArgs('/repo', 'a..b', '/tmp/g.toml', '/tmp/r.json')
  assert.deepEqual(args.slice(0, 2), ['git', '/repo'])
  for (const want of ['--redact', '--no-color', '--log-opts=--text --remerge-diff a..b', '--config', '/tmp/g.toml', '--exit-code', '--report-path', '/tmp/r.json']) assert.ok(args.includes(want), want)
  assert.equal(args[args.indexOf('--exit-code') + 1], '1')
  assert.equal(args[args.indexOf('--report-format') + 1], 'json')
  assert.ok(!args.includes('--verbose'), '--verbose prints the line around a finding')
  const line = findingLine({ RuleID: 'github-pat', File: 'a.js', StartLine: 3, Commit: 'abcdef0123456789', Fingerprint: 'abcdef0123456789:a.js:github-pat:3', Secret: 'REDACTED', Match: 'x', Line: 'y' })
  assert.equal(line, 'github-pat a.js:3 commit abcdef012345 fingerprint abcdef0123456789:a.js:github-pat:3')
})

test('leaks: the allowlist holds for generic-api-key alone; our NetBird rule stands beside the defaults', () => {
  assert.match(GITLEAKS_CONFIG, /^\[extend\]\nuseDefault = true\n/)
  assert.doesNotMatch(GITLEAKS_CONFIG, /paths\s*=/)
  const blocks = GITLEAKS_CONFIG.split('[[allowlists]]')
  assert.equal(blocks.length, 3, 'two allowlists')
  assert.match(blocks[1], /^targetRules = \["generic-api-key"\]$/m)
  assert.doesNotMatch(blocks[2], /stopwords/, 'no stopword holds for every rule')
  const spelled = [...blocks[2].matchAll(/'''\(\?i\)(.*?)'''/g)].map((m) => new RegExp(m[1], 'i'))
  const standIn = (v) => spelled.some((re) => re.test(v))
  for (const v of ['rk_test_FAKEFAKEFAKE', 'eyJhbGciOiJIUzI1NiJ9.eyJraW5kIjoiZGV2In0.fixture-signature', 'placeholder', 'not-a-real-key']) assert.ok(standIn(v), v)
  // Built here, so this file holds nothing shaped like a live key.
  const live = (rest) => ['sk', 'live', rest].join('_')
  for (const v of [live('9fakeQ2xY7mKpLzR4tW'), 'MIIEowIBAAKCAQEAfixtureZ', live('placeholderish0Q'), 'dGVzdGZha2U']) assert.ok(!standIn(v), v)
  const uuid = new RegExp(blocks[1].match(/'''(.*)'''/)[1])
  assert.ok(uuid.test('0b9a1c2d-3e4f-4a5b-8c6d-7e8f9a0b1c2d'))
  assert.ok(!uuid.test('0B9A1C2D-3E4F-4A5B-8C6D-7E8F9A0B1C2D'), 'uppercase, as NetBird writes its keys, stays a finding')
  assert.ok(!uuid.test('0b9a1c2d3e4f4a5b8c6d7e8f9a0b1c2d'), 'the same hex without its dashes')
  const rule = new RegExp(blocks[0].match(/regex = '''\(\?i\)(.*)'''/)[1], 'i')
  const key = randomUUID().toUpperCase()
  for (const line of [`NB_SETUP_KEY=${key}`, `netbird up --setup-key ${key}`, `"setupKey": "${key.toLowerCase()}"`, `setup_key: '${key}'`]) {
    assert.equal(line.match(rule)?.[1], line.includes(key) ? key : key.toLowerCase(), line)
  }
  assert.equal('setup_keys_total: 3'.match(rule), null)
})

// gitleaks itself, when SCANNING_GITLEAKS names its binary (the proof run;
// CI's leak step runs the real thing on every push). The planted values are
// built here at run time, so this file holds none that a scan would find.
test('leaks: gitleaks with these rules finds UUID-shaped keys and leaves UUID ids alone', { skip: !process.env.SCANNING_GITLEAKS && 'SCANNING_GITLEAKS is not set' }, () => {
  const { dir, commit } = repo()
  // Config and reports in a directory of this run's own: two runs at once
  // must not read or delete each other's files.
  const work = mkdtempSync(join(tmpdir(), 'scanning-gitleaks-'))
  try {
    const u = () => randomUUID()
    const name = (...p) => p.join('_')
    const conf = join(work, 'gitleaks.toml')
    writeFileSync(conf, GITLEAKS_CONFIG)
    const findings = (file, text) => {
      commit(file, text, file)
      const out = join(work, `${file}.json`)
      const r = spawnSync(process.env.SCANNING_GITLEAKS, gitleaksArgs(dir, '-1 HEAD', conf, out), { cwd: dir, encoding: 'utf8' })
      assert.ok(r.status === 0 || r.status === 1, r.stdout + r.stderr)
      assert.doesNotMatch(r.stdout + r.stderr, /\bERR\b/)
      // gitleaks writes [] when it finds nothing: no report is no answer, never "no findings".
      assert.ok(existsSync(out), `gitleaks wrote no report for ${file}`)
      return JSON.parse(readFileSync(out, 'utf8')).map((f) => f.RuleID).sort()
    }
    assert.deepEqual(findings('heroku.env', `${name('HEROKU', 'API', 'KEY')}="${u()}"\n`), ['heroku-api-key'])
    assert.deepEqual(findings('snyk.env', `${name('SNYK', 'TOKEN')}=${u()}\n`), ['snyk-api-token'])
    assert.deepEqual(findings('netbird.env', `${name('NB', 'SETUP', 'KEY')}=${u().toUpperCase()}\n`).filter((r) => r === 'netbird-setup-key'), ['netbird-setup-key'])
    assert.deepEqual(findings('ids.ts', `const ${name('client', 'id')} = "${u()}"\nconst apiKey = "${u()}"\nconst ${name('client', 'secret')} = '${u()}'\n`), [], 'lowercase UUID ids stay quiet')
    assert.deepEqual(findings('fixture.ts', `const ${name('api', 'key')} = "fixture-${u().replaceAll('-', '')}"\n`), [], 'a value that says it is a fixture')
    commit('.gitattributes', '*.secret -diff\n', 'attributes')
    assert.deepEqual(findings('app.secret', `${name('HEROKU', 'API', 'KEY')}="${u()}"\n`), ['heroku-api-key'], 'a -diff file is read too')
  } finally {
    rmSync(dir, { recursive: true, force: true })
    rmSync(work, { recursive: true, force: true })
  }
})

test('install: every scanner is pinned by version and SHA-256 for both architectures', () => {
  for (const tool of Object.keys(SCANNERS)) {
    for (const arch of ['x64', 'arm64']) {
      const f = scannerFile(tool, arch)
      assert.match(f.sha256, /^[0-9a-f]{64}$/)
      assert.ok(f.file.includes(SCANNERS[tool].version), f.file)
      assert.match(f.url, new RegExp(`^https://github\\.com/[a-z]+/${tool}/releases/download/v${SCANNERS[tool].version.replaceAll('.', '\\.')}/`))
    }
  }
  assert.throws(() => scannerFile('trivy', 'x64'), /unknown scanner/)
  assert.throws(() => scannerFile('grype', 'ppc64'), /no pinned grype/)
})

test('install: bytes that are not the pinned archive are refused', () => {
  const bytes = Buffer.from('an archive')
  const sha = createHash('sha256').update(bytes).digest('hex')
  assert.doesNotThrow(() => verifyArchive(bytes, sha))
  assert.throws(() => verifyArchive(Buffer.from('an archive, swapped'), sha, 'grype.tar.gz'), /grype\.tar\.gz: SHA-256 [0-9a-f]{64}, pinned/)
})

test('image: --ref or --report, exactly one', () => {
  for (const args of [['image'], ['image', '--ref', 'x@sha256:1', '--report', 'r.json']]) {
    const r = spawnSync(process.execPath, [script, ...args], { encoding: 'utf8' })
    assert.equal(r.status, 2, args.join(' '))
    assert.match(r.stderr, /--ref <image@digest> or --report/)
  }
})

test('image: --local takes an image id, never a tag, and nothing beside it', () => {
  for (const ref of ['ghcr.io/example/server:1.2.3', 'sha256:abc', 'server']) {
    const r = spawnSync(process.execPath, [script, 'image', '--local', ref], { encoding: 'utf8' })
    assert.equal(r.status, 2, ref)
    assert.match(r.stderr, /is not an image id/)
  }
  const both = spawnSync(process.execPath, [script, 'image', '--local', `sha256:${'a'.repeat(64)}`, '--report', 'r.json'], { encoding: 'utf8' })
  assert.equal(both.status, 2)
  assert.match(both.stderr, /or --local/)
})

test('image: --ref takes a digest, never a tag that can move', () => {
  for (const ref of ['ghcr.io/example/server:1.2.3', 'ghcr.io/example/server@sha256:abc', `ghcr.io/example/server:1@sha256:${'A'.repeat(64)}`]) {
    const r = spawnSync(process.execPath, [script, 'image', '--ref', ref], { encoding: 'utf8' })
    assert.equal(r.status, 2, ref)
    assert.match(r.stderr, /is not <image>@sha256:<digest>/)
  }
})
