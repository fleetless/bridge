// SPDX-License-Identifier: Apache-2.0
// The scan gates of every Fleetless repository.
//
// Every repository carries this file and its test byte-identical, under the same
// licence. Change them in all of them, never in one repository alone.
//
//   node .github/release/scanning.mjs audit   [--dir <d>] [--allowlist <file>] [--public]
//   node .github/release/scanning.mjs image   (--ref <image@digest> [--platform <p>] | --local <image id> | --report <grype.json>)
//                                        [--allowlist <file>] [--public]
//   node .github/release/scanning.mjs leaks
//   node .github/release/scanning.mjs pins    [--dir <d>] [--offline]
//   node .github/release/scanning.mjs allowlist <file> [--image] [--public]
//   node .github/release/scanning.mjs install <grype|gitleaks> <dir>
//
// `audit` runs `pnpm audit --prod --json` and holds every advisory it reports
// against audit-allowlist.json. `image` scans an image by its digest with Grype,
// or one the local Docker holds by its id, before it is pushed (or reads a report) and holds its High and Critical findings that have a fix
// against image-scan-allowlist.json: a Medium gate would block every release on
// the base distribution's backlog, and an unfixed finding cannot be closed by a
// rebuild. `leaks` runs gitleaks over the commits this run brings. `pins` fails
// a workflow `uses:` that is not a commit SHA with its release tag beside it, or
// whose tag names another commit. `allowlist` checks an allowlist without a
// report, so an entry that expires shows in verify, not first at a release.
// `install` fetches a pinned scanner and checks its SHA-256.
//
// An allowlist entry is { id, package, reachable, reason, review_by }; an image
// entry may add `location`, a directory in the image, and then excuses only
// findings under it. The gate fails on a finding without an entry, an entry
// past review_by, an entry that is not valid, and (audit only) an entry nothing
// reports any more: the list must not outlive what it excuses. In `image` such
// an entry only warns, so a release never fails because its image got better.
//
// Exit codes: 0 pass, 1 the gate refused, 2 the gate could not run.
import { spawnSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { appendFileSync, chmodSync, copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

export const MAX_DAYS = 92
export const MAX_DAYS_REACHABLE = 30
export const PUBLIC_REASON_MAX = 160
export const GATED_SEVERITIES = new Set(['High', 'Critical'])
const DAY = 86_400_000

/**
 * The scanners, pinned. The archive must match the SHA-256 written here before
 * anything is unpacked: a checksum file fetched from the same release would only
 * prove the download was not cut short. Dependabot does not see these pins; they
 * move by hand, in every repository.
 */
export const SCANNERS = {
  grype: {
    version: '0.122.1',
    url: (v, file) => `https://github.com/anchore/grype/releases/download/v${v}/${file}`,
    files: {
      x64: ['grype_0.122.1_linux_amd64.tar.gz', 'f1ba7e2917ee1395618de20a98da0aa7c0fb1788927797651047c50502a37538'],
      arm64: ['grype_0.122.1_linux_arm64.tar.gz', '819e5be3d9516432fedb7b6b56df7306c3a16607606dfc05826eefbb00e471da'],
    },
  },
  gitleaks: {
    version: '8.30.1',
    url: (v, file) => `https://github.com/gitleaks/gitleaks/releases/download/v${v}/${file}`,
    files: {
      x64: ['gitleaks_8.30.1_linux_x64.tar.gz', '551f6fc83ea457d62a0d98237cbad105af8d557003051f41f3e7ca7b3f2470eb'],
      arm64: ['gitleaks_8.30.1_linux_arm64.tar.gz', 'e4a487ee7ccd7d3a7f7ec08657610aa3606637dab924210b3aee62570fb4b080'],
    },
  },
}

/**
 * gitleaks' rules: its defaults, one rule of ours and one allowlist.
 *
 * The first allowlist holds for `generic-api-key` alone, the rule that fires on
 * any high-entropy value under a key-like name: it skips lowercase UUIDs (ids
 * in tests and fixtures; the history scans found 17) and values that contain a
 * word saying they are not secrets. Every other rule keeps seeing those: Heroku,
 * Snyk and the other keys shaped like a UUID, and a private key whose PEM
 * happens to spell "fake". Uppercase UUIDs stay findings, and
 * `netbird-setup-key` finds a NetBird setup key in any case: those are UUIDs.
 *
 * The second holds for every rule, and only for a stand-in that spells itself
 * out: FAKE twice in a row (`sk_test_FAKEFAKEFAKE`), or fixture, placeholder,
 * notreal as a word of its own (a JWT signed `fixture-signature`). A random key holds
 * such a run by chance about once in 10^12.
 *
 * Nothing is scoped by path: a real key in a test file is still a real key. A
 * single false positive is silenced on its line (`gitleaks:allow`) or by its
 * fingerprint in .gitleaksignore, both reviewed like any other change.
 */
export const GITLEAKS_CONFIG = `[extend]
useDefault = true

[[rules]]
id = "netbird-setup-key"
description = "NetBird setup key"
regex = '''(?i)setup[_-]?key["']?\\s*(?:[:=]|\\s)\\s*["']?([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\\b'''
secretGroup = 1
keywords = ["setup_key", "setup-key", "setupkey"]

[[allowlists]]
description = "generic-api-key only: lowercase UUIDs, and values that say they are not secrets"
targetRules = ["generic-api-key"]
regexTarget = "secret"
regexes = ['''^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$''']
stopwords = ["fake", "dummy", "example", "placeholder", "sentinel", "fixture", "notreal", "not-a-real", "insecure"]

[[allowlists]]
description = "every rule: stand-ins that spell themselves out"
regexTarget = "secret"
regexes = ['''(?i)(?:fake){2,}''', '''(?i)(?:^|[^0-9a-z])(?:fixture|placeholder|notreal|not-a-real)(?:[^0-9a-z]|$)''']
`

/** Today as YYYY-MM-DD in UTC. SCANNING_TODAY overrides it, for the tests. */
export function today() {
  return process.env.SCANNING_TODAY || new Date().toISOString().slice(0, 10)
}

const isDate = (s) => typeof s === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(s) && new Date(`${s}T00:00:00Z`).toISOString().slice(0, 10) === s
const days = (from, to) => Math.round((Date.parse(`${to}T00:00:00Z`) - Date.parse(`${from}T00:00:00Z`)) / DAY)
const keyOf = (id, pkg, location = '') => `${id} ${pkg}${location ? ` ${location}` : ''}`

/**
 * Reads an allowlist document. Returns the entries by `id package [location]`
 * and every problem with the document itself (invalid, duplicate, expired).
 * `locations` allows an entry's `location`: image findings have paths, pnpm's
 * advisories do not.
 */
export function readAllowlist(doc, { now = today(), isPublic = false, locations = false } = {}) {
  const problems = []
  const entries = new Map()
  if (!doc || typeof doc !== 'object' || !Array.isArray(doc.advisories)) {
    return { entries, problems: ['invalid allowlist: no "advisories" array'] }
  }
  for (const [i, e] of doc.advisories.entries()) {
    const where = `entry ${i}${e && e.id ? ` (${e.id} ${e.package ?? '?'}${e.location ? ` ${e.location}` : ''})` : ''}`
    const bad = (why) => problems.push(`invalid ${where}: ${why}`)
    if (!e || typeof e !== 'object') { bad('not an object'); continue }
    if (typeof e.id !== 'string' || !/^(GHSA(-[23456789cfghjmpqrvwx]{4}){3}|CVE-\d{4}-\d{4,}|GO-\d{4}-\d{4,})$/.test(e.id)) bad('id is not a GHSA, CVE or GO id')
    if (typeof e.package !== 'string' || !e.package.trim()) bad('package is empty')
    if (typeof e.reachable !== 'boolean') bad('reachable is not true or false')
    if (typeof e.reason !== 'string' || !e.reason.trim()) bad('reason is empty')
    else if (/[\r\n]/.test(e.reason)) bad('reason is more than one line')
    else if (isPublic && e.reason.length > PUBLIC_REASON_MAX) bad(`reason is longer than ${PUBLIC_REASON_MAX} characters in a public repository`)
    if (e.location !== undefined) {
      if (!locations) bad('location applies to image findings only')
      else if (typeof e.location !== 'string' || !/^\/\S*$/.test(e.location)) bad('location is not an absolute path in the image')
    }
    if (!isDate(e.review_by)) bad('review_by is not a date (YYYY-MM-DD)')
    else {
      const ahead = days(now, e.review_by)
      const max = e.reachable === true ? MAX_DAYS_REACHABLE : MAX_DAYS
      if (ahead < 0) problems.push(`expired ${where}: review_by ${e.review_by} has passed`)
      else if (ahead > max) bad(`review_by ${e.review_by} is more than ${max} days ahead`)
    }
    if (typeof e.id === 'string' && typeof e.package === 'string') {
      const k = keyOf(e.id, e.package, typeof e.location === 'string' ? e.location : '')
      if (entries.has(k)) problems.push(`duplicate ${where}`)
      else entries.set(k, e)
    }
  }
  return { entries, problems }
}

/** Is a path the location itself or inside it: `/usr/lib` holds `/usr/lib/x`, never `/usr/lib64/x`. */
const under = (path, location) => path === location || path.startsWith(location.endsWith('/') ? location : `${location}/`)

/** Does an entry excuse a finding: same id and package, and every path under its location. */
const covers = (e, f) => e.id === f.id && e.package === f.package &&
  (typeof e.location !== 'string' || ((f.locations ?? []).length > 0 && f.locations.every((p) => under(p, e.location))))

/**
 * Holds findings ({ id, package, severity, title, locations? }) against an
 * allowlist. Returns { problems, warnings, accepted }.
 */
export function evaluate(findings, doc, { now = today(), isPublic = false, staleFails = true, locations = false } = {}) {
  const { entries, problems } = readAllowlist(doc, { now, isPublic, locations })
  const warnings = []
  const accepted = []
  const seen = new Set()
  const used = new Set()
  for (const f of findings) {
    const k = `${keyOf(f.id, f.package)} ${(f.locations ?? []).join(' ')}`
    if (seen.has(k)) continue
    seen.add(k)
    const hits = [...entries].filter(([, e]) => covers(e, f))
    for (const [ek] of hits) used.add(ek)
    if (hits.length) accepted.push(f)
    else problems.push(`unlisted ${f.id} ${f.package} (${f.severity}${f.title ? `: ${f.title}` : ''})${f.locations?.length ? ` at ${f.locations.join(', ')}` : ''}`)
  }
  for (const [k, e] of entries) {
    if (used.has(k)) continue
    const line = `stale ${e.id} ${e.package}${e.location ? ` ${e.location}` : ''}: listed, no longer reported; remove the entry`
    if (staleFails) problems.push(line)
    else warnings.push(line)
  }
  return { problems, warnings, accepted }
}

/** The advisories in `pnpm audit --json` output, one per advisory id and package. */
export function auditFindings(report) {
  if (!report || typeof report !== 'object' || typeof report.advisories !== 'object' || report.advisories === null) {
    throw new Error('not a pnpm audit report: no "advisories" object')
  }
  return Object.values(report.advisories).map((a) => ({
    id: a.github_advisory_id,
    package: a.module_name,
    severity: a.severity,
    title: a.title,
  }))
}

/**
 * Grype's matches, split: `gated` are High or Critical with a fix available;
 * `counts` tallies every match by severity and fix state.
 */
export function grypeFindings(report) {
  if (!report || typeof report !== 'object' || !Array.isArray(report.matches)) {
    throw new Error('not a Grype JSON report: no "matches" array')
  }
  const counts = {}
  const gated = []
  for (const m of report.matches) {
    const sev = m.vulnerability?.severity ?? 'Unknown'
    const fixed = m.vulnerability?.fix?.state === 'fixed'
    const c = (counts[sev] ??= { fixed: 0, other: 0 })
    if (fixed) c.fixed++
    else c.other++
    if (fixed && GATED_SEVERITIES.has(sev)) {
      gated.push({
        id: m.vulnerability.id,
        package: m.artifact?.name,
        severity: sev,
        title: `${m.artifact?.name} ${m.artifact?.version} (${m.artifact?.type}), fixed in ${(m.vulnerability.fix.versions ?? []).join(', ') || '?'}`,
        locations: [...new Set((m.artifact?.locations ?? []).map((l) => l?.path).filter((p) => typeof p === 'string'))].sort(),
      })
    }
  }
  return { gated, counts }
}

const PIN = /^([A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+)(\/[A-Za-z0-9_./-]+)?@([0-9a-f]{40})$/
const TAG = /^v\d+\.\d+\.\d+$/

/**
 * The `uses:` lines of one workflow's text: their problems, and the pins
 * ({ repo, sha, tag, where }) whose tag `pins` then resolves.
 */
export function readPins(text, file = 'workflow') {
  const problems = []
  const pins = []
  text.split('\n').forEach((line, i) => {
    const m = line.match(/^\s*(?:-\s+)?uses:\s*(.*)$/)
    if (!m) return
    const [, rest] = m
    const hash = rest.indexOf(' #')
    const ref = (hash === -1 ? rest : rest.slice(0, hash)).trim().replace(/^(['"])(.*)\1$/, '$2')
    const comment = hash === -1 ? '' : rest.slice(hash + 2).trim()
    const where = `${file}:${i + 1}`
    if (ref.startsWith('./')) return
    if (/^docker:\/\/[^@\s]+@sha256:[0-9a-f]{64}$/.test(ref)) return
    const pin = ref.match(PIN)
    if (!pin) problems.push(`${where}: ${ref} is not pinned by a commit SHA`)
    else if (!TAG.test(comment)) problems.push(`${where}: ${ref} has no "# vX.Y.Z" release tag beside it`)
    else pins.push({ repo: pin[1], sha: pin[3], tag: comment, where })
  })
  return { problems, pins }
}

/** Problems with the `uses:` lines of one workflow's text (form only). */
export function checkPins(text, file = 'workflow') {
  return readPins(text, file).problems
}

/**
 * Problems with pins whose tag names another commit (an "impostor" commit from
 * a fork, say, with a plausible comment). `resolveTag(repo, tag)` returns the
 * commit the tag names (an annotated tag peeled), or null when there is no
 * such tag; the tests pass a stand-in.
 */
export function checkPinTags(pins, resolveTag) {
  const problems = []
  const cache = new Map()
  for (const p of pins) {
    const k = `${p.repo}@${p.tag}`
    if (!cache.has(k)) cache.set(k, resolveTag(p.repo, p.tag))
    const sha = cache.get(k)
    if (!sha) problems.push(`${p.where}: ${p.repo} has no tag ${p.tag}`)
    else if (sha !== p.sha) problems.push(`${p.where}: ${p.repo}@${p.sha} is not ${p.tag}, which is ${sha}`)
  }
  return { problems, tags: cache.size }
}

/** The commit a tag of a GitHub repository names, by `git ls-remote` (no token). */
export function lsRemoteTag(repo, tag) {
  const r = spawnSync('git', ['ls-remote', `https://github.com/${repo}.git`, `refs/tags/${tag}`, `refs/tags/${tag}^{}`], {
    encoding: 'utf8',
    env: { ...process.env, GIT_TERMINAL_PROMPT: '0' },
    timeout: 60_000,
  })
  if (r.status !== 0) throw new Error(`git ls-remote ${repo} ${tag}: ${(r.stderr || r.error?.message || `exit ${r.status}`).trim()}`)
  const refs = new Map(r.stdout.trim().split('\n').filter(Boolean).map((l) => l.split('\t').reverse()))
  return refs.get(`refs/tags/${tag}^{}`) ?? refs.get(`refs/tags/${tag}`) ?? null
}

const ZERO = /^0{40}$/

/**
 * The commits a run brings, as `git log` arguments:
 *
 *   | event        | range                                                   |
 *   |--------------|---------------------------------------------------------|
 *   | pull_request | base..head, the pull request's commits; none is an error |
 *   | anything     | origin/main..head, every commit main lacks: a branch    |
 *   | else         | push, first or follow-up, a dispatch on a branch         |
 *   |              | then before..head, when that is empty (a push to main)  |
 *   |              | then head alone (a dispatch on main, a first push)      |
 *
 * A branch push reads every commit the branch adds, not only the newest push:
 * a clean commit on top of a leaky one leaves the branch red. A head that is not
 * a commit here, or a range git cannot count, is an error, never an empty pass.
 * `isCommit(sha)` and `count(range)` ask git (count throws when git fails); the
 * tests pass stand-ins.
 */
export function secretRange({ event, base, head, before }, { isCommit, count }) {
  if (!head || !isCommit(head)) throw new Error(`the head ${head || '(none)'} is not a commit in this checkout`)
  if (event === 'pull_request') {
    if (!base || !isCommit(base)) throw new Error(`the base ${base || '(none)'} is not in this checkout; check out with fetch-depth: 0`)
    if (count(`${base}..${head}`) < 1) throw new Error(`${base}..${head} holds no commit; a pull request brings at least one`)
    return `${base}..${head}`
  }
  if (isCommit('origin/main') && count(`origin/main..${head}`) > 0) return `origin/main..${head}`
  if (event === 'push' && before && !ZERO.test(before) && isCommit(before) && count(`${before}..${head}`) > 0) return `${before}..${head}`
  return `-1 ${head}`
}

/**
 * The `git log` options gitleaks reads a range with. `--remerge-diff` shows
 * what a merge commit itself changed beyond the automatic merge (a conflict
 * resolution, a file added in it): plain `git log -p` shows no diff for a merge.
 * `--text` shows every file as text: a path that `.gitattributes` marks
 * `-diff` or `binary`, or that git takes for binary, would otherwise reach
 * gitleaks as "Binary files differ" and nothing else.
 */
export const logOpts = (range) => `--text --remerge-diff ${range}`

/**
 * gitleaks' arguments for a range. Findings are always redacted and go to a
 * JSON report, never to the log: with `--verbose` gitleaks prints the line
 * around each match with only the matched value redacted.
 */
export function gitleaksArgs(root, range, config, reportPath) {
  return ['git', root, `--log-opts=${logOpts(range)}`, '--config', config, '--redact', '--no-banner', '--no-color', '--report-format', 'json', '--report-path', reportPath, '--exit-code', '1']
}

/** What the log may say of a finding: where it is, never what it is. */
export const findingLine = (f) => `${f.RuleID} ${f.File}:${f.StartLine} commit ${String(f.Commit ?? '').slice(0, 12)} fingerprint ${f.Fingerprint}`

/** The pinned archive for this machine, or a refusal. */
export function scannerFile(tool, arch = process.arch) {
  const s = SCANNERS[tool]
  if (!s) throw new Error(`unknown scanner ${tool}: grype or gitleaks`)
  const f = s.files[arch]
  if (!f) throw new Error(`no pinned ${tool} for ${arch}`)
  return { version: s.version, file: f[0], sha256: f[1], url: s.url(s.version, f[0]) }
}

/** Throws unless the bytes are the pinned archive. */
export function verifyArchive(bytes, sha256, name = 'archive') {
  const got = createHash('sha256').update(bytes).digest('hex')
  if (got !== sha256) throw new Error(`${name}: SHA-256 ${got}, pinned ${sha256}; refusing it`)
}

/** Downloads, checks and unpacks a pinned scanner into `dir`. Returns its path. */
export async function install(tool, dir) {
  const { version, file, sha256, url } = scannerFile(tool)
  const bin = join(dir, tool)
  let bytes
  for (let i = 1; ; i++) {
    try {
      const res = await fetch(url, { redirect: 'follow' })
      if (!res.ok) throw new Error(`HTTP ${res.status}`)
      bytes = Buffer.from(await res.arrayBuffer())
      break
    } catch (err) {
      if (i === 3) throw new Error(`${url}: ${err.message} after 3 tries`)
    }
  }
  verifyArchive(bytes, sha256, file)
  const work = mkdtempSync(join(tmpdir(), 'scanner-'))
  try {
    writeFileSync(join(work, file), bytes)
    const tar = spawnSync('tar', ['-xzf', join(work, file), '-C', work, tool], { encoding: 'utf8' })
    if (tar.status !== 0) throw new Error(`tar: ${tar.stderr.trim()}`)
    mkdirSync(dir, { recursive: true })
    copyFileSync(join(work, tool), bin)
    chmodSync(bin, 0o755)
  } finally {
    rmSync(work, { recursive: true, force: true })
  }
  console.error(`install: ${tool} ${version} (${process.arch}) in ${dir}`)
  return bin
}

function parseArgs(argv) {
  const out = { _: [] }
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === '--public' || a === '--offline' || a === '--image') out[a.slice(2)] = true
    else if (a.startsWith('--')) {
      const v = argv[++i]
      if (v === undefined) throw new Error(`${a} needs a value`)
      out[a.slice(2)] = v
    } else out._.push(a)
  }
  return out
}

function readJson(file, what) {
  if (!existsSync(file)) throw new Error(`${what} ${file} does not exist`)
  try {
    return JSON.parse(readFileSync(file, 'utf8'))
  } catch (err) {
    throw new Error(`${what} ${file} is not JSON: ${err.message}`)
  }
}

function summary(lines) {
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${lines.join('\n')}\n`)
}

/** `pnpm audit --prod --json`, up to `tries` times while pnpm prints no report. */
export function runPnpmAudit(dir, { tries = 3 } = {}) {
  let last = ''
  for (let i = 1; i <= tries; i++) {
    const r = spawnSync('pnpm', ['audit', '--prod', '--json'], { cwd: dir, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 })
    // pnpm exits 1 when it found something: the report is in stdout either way.
    try {
      const report = JSON.parse(r.stdout)
      auditFindings(report)
      return report
    } catch {
      last = `${r.error ? r.error.message : `exit ${r.status}`}: ${(r.stderr || r.stdout || '').trim().split('\n').slice(-3).join(' | ')}`
      console.error(`pnpm audit, try ${i} of ${tries}, printed no report (${last})`)
    }
  }
  throw new Error(`pnpm audit printed no report after ${tries} tries (${last})`)
}

/**
 * pnpm's `auditConfig.ignoreCves` / `ignoreGhsas` drop advisories before the
 * gate sees them, past every review_by: the allowlist is the only place an
 * advisory is excused. Returns the files that set one.
 */
export function auditIgnores(dirs) {
  const found = []
  for (const d of new Set(dirs)) {
    for (const f of ['package.json', 'pnpm-workspace.yaml', '.npmrc']) {
      const file = join(d, f)
      if (existsSync(file) && /ignore-?(cves|ghsas)/i.test(readFileSync(file, 'utf8'))) found.push(file)
    }
  }
  return found
}

function report(name, { problems, warnings, accepted }, extra = []) {
  for (const w of warnings) console.log(`::warning::${name}: ${w}`)
  for (const p of problems) console.log(`${name}: ${p}`)
  const verdict = problems.length ? `refused: ${problems.length} problem(s)` : 'passed'
  console.log(`${name} ${verdict}; ${accepted.length} allowlisted, ${warnings.length} warning(s)`)
  summary([`### ${name}: ${verdict}`, '', ...extra, ...problems.map((p) => `- ${p}`), ...warnings.map((w) => `- warning: ${w}`), `- allowlisted: ${accepted.length}`, ''])
  return problems.length ? 1 : 0
}

const scratch = () => process.env.RUNNER_TEMP || mkdtempSync(join(tmpdir(), 'scanning-'))

const git = (args, opts = {}) => spawnSync('git', args, { encoding: 'utf8', ...opts })

async function scanImage(ref, platform, source = 'registry') {
  const tmp = scratch()
  const grype = await install('grype', join(tmp, 'scanners'))
  const out = join(tmp, `grype-${`${ref}${platform ? `-${platform}` : ''}`.replace(/[^A-Za-z0-9._-]/g, '_')}.json`)
  const args = [`${source}:${ref}`, '-o', 'json', '--file', out, ...(platform ? ['--platform', platform] : [])]
  console.log(`image: ${ref}${platform ? ` (${platform})` : ''}`)
  // Grype refuses a vulnerability database older than five days (its default),
  // so a database that did not update fails the scan rather than passing it.
  const r = spawnSync(grype, args, { stdio: 'inherit', env: { ...process.env, GRYPE_DB_CACHE_DIR: join(tmp, 'grype-db'), GRYPE_CHECK_FOR_APP_UPDATE: 'false' } })
  if (r.status !== 0) throw new Error(`grype exited ${r.status ?? r.signal}`)
  return out
}

function gitIn(root) {
  return {
    isCommit: (sha) => git(['cat-file', '-e', `${sha}^{commit}`], { cwd: root }).status === 0,
    count: (r) => {
      const c = git(['rev-list', '--count', ...r.split(' ')], { cwd: root })
      const n = Number(c.stdout.trim())
      if (c.status !== 0 || !/^\d+$/.test(c.stdout.trim())) throw new Error(`git rev-list --count ${r}: ${(c.stderr || `exit ${c.status}`).trim()}`)
      return n
    },
  }
}

async function scanSecrets() {
  const root = git(['rev-parse', '--show-toplevel']).stdout.trim()
  if (!root) throw new Error('not inside a git checkout')
  const head = process.env.HEAD_SHA || git(['rev-parse', 'HEAD'], { cwd: root }).stdout.trim()
  const io = gitIn(root)
  const range = secretRange({ event: process.env.EVENT, base: process.env.BASE_SHA, head, before: process.env.BEFORE_SHA }, io)
  const commits = range.startsWith('-1 ') ? 1 : io.count(range)
  console.log(`leaks: ${process.env.EVENT || '(no event)'}, range ${range}, ${commits} commit(s)`)
  // gitleaks exits 0 ("no leaks found") when its git log fails, so the log it
  // will read is read here first: a range git cannot show is no pass.
  const probe = git(['log', '-p', '-U0', '--format=%H', ...logOpts(range).split(' ')], { cwd: root, stdio: ['ignore', 'ignore', 'pipe'] })
  if (probe.status !== 0) throw new Error(`git log ${logOpts(range)} failed (git 2.36 or newer needed): ${(probe.stderr || '').trim().split('\n').slice(-2).join(' | ')}`)
  const tmp = mkdtempSync(join(process.env.RUNNER_TEMP || tmpdir(), 'leaks-'))
  try {
    const gitleaks = await install('gitleaks', join(tmp, 'scanners'))
    const config = join(tmp, 'gitleaks.toml')
    const out = join(tmp, 'report.json')
    writeFileSync(config, GITLEAKS_CONFIG)
    const r = spawnSync(gitleaks, gitleaksArgs(root, range, config, out), { cwd: root, encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 })
    // Colour codes stripped, in case a gitleaks ignores --no-color: `\x1b[31mERR` has no word boundary.
    const log = `${r.stdout ?? ''}${r.stderr ?? ''}`.replace(/\x1b\[[0-9;]*m/g, '').trim()
    if (log) console.log(log)
    if (/\bERR\b/.test(log)) throw new Error('gitleaks reported an error; nothing it read counts as a pass')
    if (r.status !== 0 && r.status !== 1) throw new Error(`gitleaks exited ${r.status ?? r.signal}`)
    const found = existsSync(out) ? readJson(out, 'gitleaks report') : null
    if (!Array.isArray(found)) throw new Error('gitleaks wrote no report')
    if ((r.status === 1) !== (found.length > 0)) throw new Error(`gitleaks exited ${r.status} with ${found.length} finding(s) in its report`)
    if (r.status === 1) {
      for (const f of found) console.log(`leak: ${findingLine(f)}`)
      summary(['### leaks: refused', '', `- ${found.length} finding(s) in ${range}; the log names rule, file, line, commit and fingerprint (never the value)`, ''])
      return 1
    }
  } finally {
    rmSync(tmp, { recursive: true, force: true })
  }
  summary(['### leaks: passed', '', `- ${commits} commit(s), ${range}`, ''])
  return 0
}

export async function main(argv) {
  const args = parseArgs(argv)
  const [cmd] = args._
  const isPublic = Boolean(args.public)
  if (cmd === 'audit') {
    const dir = resolve(args.dir ?? '.')
    const doc = readJson(args.allowlist ?? 'audit-allowlist.json', 'allowlist')
    const top = git(['rev-parse', '--show-toplevel'], { cwd: dir }).stdout.trim()
    const ignores = auditIgnores([dir, ...(top ? [top] : [])])
    if (ignores.length) {
      for (const f of ignores) console.log(`audit: ${f} sets pnpm's auditConfig ignore list; excuse an advisory in the allowlist instead`)
      return report('audit', { problems: ignores.map((f) => `${f}: auditConfig ignores advisories before the gate sees them`), warnings: [], accepted: [] })
    }
    const findings = auditFindings(runPnpmAudit(dir))
    return report('audit', evaluate(findings, doc, { isPublic, staleFails: true }), [`- \`pnpm audit --prod\` in \`${args.dir ?? '.'}\`: ${findings.length} advisories`])
  }
  if (cmd === 'image') {
    if ([args.report, args.ref, args.local].filter(Boolean).length !== 1) throw new Error('image needs --ref <image@digest> or --report <grype.json>, or --local <image id>')
    if (args.ref && !/^[^@\s]+@sha256:[0-9a-f]{64}$/.test(args.ref)) throw new Error(`image --ref ${args.ref} is not <image>@sha256:<digest>: a tag can move between the scan and the deploy`)
    if (args.local && !/^sha256:[0-9a-f]{64}$/.test(args.local)) throw new Error(`image --local ${args.local} is not an image id (sha256:…): a tag can move between the scan and the push`)
    const doc = readJson(args.allowlist ?? 'image-scan-allowlist.json', 'allowlist')
    const file = args.report ?? (args.local ? await scanImage(args.local, undefined, 'docker') : await scanImage(args.ref, args.platform))
    const { gated, counts } = grypeFindings(readJson(file, 'report'))
    const tally = Object.entries(counts).map(([s, c]) => `${s} ${c.fixed + c.other} (${c.fixed} fixable)`).join(', ') || 'nothing'
    const unique = new Set(gated.map((g) => keyOf(g.id, g.package))).size
    const head = [...(args.local ? [`- local image \`${args.local}\``] : []), ...(args.ref ? [`- \`${args.ref}\`${args.platform ? ` (${args.platform})` : ''}`] : []), `- Grype: ${tally}`, `- gated (High or Critical, fixable): ${unique}`]
    return report('image scan', evaluate(gated, doc, { isPublic, staleFails: false, locations: true }), head)
  }
  if (cmd === 'leaks') return scanSecrets()
  if (cmd === 'pins') {
    const dir = args.dir ?? '.github/workflows'
    const files = readdirSync(dir).filter((f) => /\.ya?ml$/.test(f)).sort()
    const read = files.map((f) => readPins(readFileSync(join(dir, f), 'utf8'), join(dir, f)))
    const problems = read.flatMap((r) => r.problems)
    let tags = 'not checked against their tags (--offline)'
    if (!args.offline) {
      const t = checkPinTags(read.flatMap((r) => r.pins), lsRemoteTag)
      problems.push(...t.problems)
      tags = `${t.tags} tag(s) resolved`
    }
    for (const p of problems) console.log(p)
    console.log(`pins: ${files.length} workflow(s), ${tags}, ${problems.length ? `refused: ${problems.length} line(s)` : 'every action pinned to its tag\'s commit'}`)
    return problems.length ? 1 : 0
  }
  if (cmd === 'allowlist') {
    const [, file] = args._
    if (!file) throw new Error('allowlist needs <file>')
    const { entries, problems } = readAllowlist(readJson(file, 'allowlist'), { isPublic, locations: Boolean(args.image) })
    for (const p of problems) console.log(`allowlist ${file}: ${p}`)
    console.log(`allowlist ${file}: ${problems.length ? `refused: ${problems.length} problem(s)` : 'valid'}, ${entries.size} entr${entries.size === 1 ? 'y' : 'ies'}`)
    return problems.length ? 1 : 0
  }
  if (cmd === 'install') {
    const [, tool, dir] = args._
    if (!tool || !dir) throw new Error('install needs <grype|gitleaks> <dir>')
    console.log(await install(tool, resolve(dir)))
    return 0
  }
  throw new Error(`unknown command ${cmd ?? '(none)'}: audit, image, leaks, pins, allowlist or install`)
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main(process.argv.slice(2)).then(
    (code) => { process.exitCode = code },
    (err) => {
      console.error(`scanning: ${err.message}`)
      process.exitCode = 2
    },
  )
}
