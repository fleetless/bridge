// SPDX-License-Identifier: Apache-2.0
// Tests of .github/release/scanning.mjs (fleetless/fleetless#1419). The source
// copy lives in fleetless/fleetless; every repository carries it byte-identical.
//
//   node --test .github/release/scanning.test.mjs
import assert from 'node:assert/strict'
import { execFileSync, spawnSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { GITLEAKS_CONFIG, SCANNERS, auditFindings, checkPins, evaluate, gitleaksArgs, grypeFindings, readAllowlist, scannerFile, secretRange, verifyArchive } from './scanning.mjs'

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
    const r = spawnSync(process.execPath, [script, 'pins', '--dir', dir], { encoding: 'utf8' })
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
  const known = new Set([sha('a'), sha('b'), 'origin/main'])
  const git = (ahead) => ({ isCommit: (x) => known.has(x), count: () => ahead })
  const h = sha('c')
  assert.equal(secretRange({ event: 'pull_request', base: sha('a'), head: h }, git(0)), `${sha('a')}..${h}`)
  assert.throws(() => secretRange({ event: 'pull_request', base: sha('d'), head: h }, git(0)), /not in this checkout/)
  assert.throws(() => secretRange({ event: 'pull_request', base: '', head: h }, git(0)), /not in this checkout/)
  assert.equal(secretRange({ event: 'push', before: sha('b'), head: h }, git(0)), `${sha('b')}..${h}`)
  // A first push, or a before the checkout does not have: what main lacks, or the head alone.
  assert.equal(secretRange({ event: 'push', before: sha('0'), head: h }, git(3)), `origin/main..${h}`)
  assert.equal(secretRange({ event: 'push', before: sha('e'), head: h }, git(0)), `-1 ${h}`)
  assert.equal(secretRange({ event: 'workflow_dispatch', head: h }, git(2)), `origin/main..${h}`)
  assert.equal(secretRange({ event: 'workflow_dispatch', head: h }, git(0)), `-1 ${h}`)
})

test('leaks: the range is what git log reads, in a real repository', () => {
  const dir = mkdtempSync(join(tmpdir(), 'scanning-git-'))
  try {
    const g = (...a) => execFileSync('git', a, { cwd: dir, encoding: 'utf8', env: { ...process.env, GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.invalid', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.invalid' } }).trim()
    g('init', '-q', '-b', 'main')
    for (const n of [1, 2, 3]) { writeFileSync(join(dir, 'f'), String(n)); g('add', 'f'); g('commit', '-qm', `c${n}`) }
    const [c3, c2, c1] = g('log', '--format=%H').split('\n')
    const io = { isCommit: (x) => spawnSync('git', ['cat-file', '-e', `${x}^{commit}`], { cwd: dir }).status === 0, count: (r) => Number(g('rev-list', '--count', r)) }
    const range = secretRange({ event: 'pull_request', base: c1, head: c3 }, io)
    assert.equal(g('rev-list', '--count', range), '2')
    assert.equal(secretRange({ event: 'push', before: c2, head: c3 }, io), `${c2}..${c3}`)
    assert.equal(secretRange({ event: 'workflow_dispatch', head: c3 }, io), `-1 ${c3}`, 'no origin/main here')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('leaks: gitleaks always redacts, reads the range and fails on a finding', () => {
  const args = gitleaksArgs('/repo', 'a..b', '/tmp/g.toml')
  assert.deepEqual(args.slice(0, 2), ['git', '/repo'])
  for (const want of ['--redact', '--log-opts=a..b', '--config', '/tmp/g.toml', '--exit-code']) assert.ok(args.includes(want), want)
  assert.equal(args[args.indexOf('--exit-code') + 1], '1')
})

test('leaks: the rules are the defaults plus UUIDs and self-declared placeholders, nothing by path', () => {
  assert.match(GITLEAKS_CONFIG, /^\[extend\]\nuseDefault = true\n/)
  assert.doesNotMatch(GITLEAKS_CONFIG, /paths\s*=/)
  const uuid = new RegExp(GITLEAKS_CONFIG.match(/'''(.*)'''/)[1])
  assert.ok(uuid.test('0b9a1c2d-3e4f-4a5b-8c6d-7e8f9a0b1c2d'))
  assert.ok(!uuid.test('0b9a1c2d3e4f4a5b8c6d7e8f9a0b1c2d'), 'the same hex without its dashes')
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
