#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// The bridge's release commit: the three places a version has to agree
// (test/test_packaging.py ties them together), written from one number.
// This file is the bridge's own; release.mjs beside it is the shared one.
//
//   bridge-version.mjs write --version X.Y.Z [--date "RFC 2822"]
//       __version__, package.xml, and a new top entry in debian/changelog.in
//       listing the commit subjects since the last release tag, or the
//       bullets of debian/release-notes when that file exists (the release
//       commit then deletes it)
//   bridge-version.mjs notes
//       the top debian/changelog.in entry, as a GitHub release's body
//
// Exit codes: 0 ok, 1 refused (the reason on stderr), 2 usage.

import { existsSync, readFileSync, realpathSync, unlinkSync, writeFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

import { ReleaseError, commitsSince, currentTag, parseVersion } from './release.mjs'

export function setInitVersion(text, version) {
  parseVersion(version)
  const pattern = /^__version__ = "[^"]*"$/m
  if (!pattern.test(text)) throw new ReleaseError('fleetless_bridge/__init__.py has no `__version__ = "…"` line')
  return text.replace(pattern, `__version__ = "${version}"`)
}

export function setPackageXml(text, version) {
  parseVersion(version)
  const pattern = /<version>[^<]*<\/version>/
  if (!pattern.test(text)) throw new ReleaseError('package.xml has no <version> element')
  return text.replace(pattern, `<version>${version}</version>`)
}

/** RFC 2822, which dpkg-parsechangelog requires: "Wed, 23 Sep 2026 17:00:00 +0000". */
export function debianDate(date) {
  return date.toUTCString().replace(/GMT$/, '+0000')
}

/**
 * Whether a commit subject is worth telling a robot owner about. These bullets
 * become the Debian changelog, the GitHub release notes and the apt changelog,
 * all read by people who install the package rather than by people who work on
 * it: the housekeeping types and anything scoped `release` describe the release
 * machinery, not the bridge. `chore(release): X.Y.Z`, the release's own commit,
 * is the case that made this rule; the rest are the same thing.
 */
export function isUserFacing(subject) {
  return !/^(chore|ci|build|test|style)(\([^)]*\))?!?:/.test(subject) && !/^[a-z]+\(release\)!?:/.test(subject)
}

/**
 * The repositories a release note may name. The notes land in the .deb's
 * changelog, on the GitHub release and in apt, and none of them can be taken
 * back: anything not on this list is treated as unreadable to the person who
 * installs the package, so a reference to it is cut or refused. A bare `#N`
 * points at the bridge's own pull requests and is always readable.
 */
export const PUBLIC_REPOSITORIES = [
  'fleetless/.github',
  'fleetless/app-starter',
  'fleetless/bridge',
  'fleetless/contracts',
  'fleetless/roscon26-be',
  'fleetless/sdk',
  'fleetless/turtle-sim',
]

// One reference: a GitHub URL, `owner/repo#N`, or `#N`. The lookbehinds keep a
// path such as `/fleetless/jobs` or `ghcr.io/fleetless/x` from reading as one.
const URL_REF = /https?:\/\/(?:www\.)?github\.com\/([\w.-]+)(?:\/([\w.-]+))?[^\s(),]*/gi
const REPO_REF = /(?<![\w./-])([\w.-]+)\/([\w.-]+)#\d+\b/g
const ORG_NAME = /(?<![\w./-])fleetless\/([\w.-]+)/gi
const BARE_REF = /^#\d+$/

const fullName = (owner, repo) => `${owner}/${repo.replace(/\.git$|\.+$/, '')}`.toLowerCase()

/**
 * Every reference in `text` to a repository not on `allowed`: GitHub URLs,
 * `owner/repo#N`, and `fleetless/<name>` without a number. A URL to the
 * organization alone names no repository and passes.
 */
export function privateReferences(text, allowed = PUBLIC_REPOSITORIES) {
  const open = new Set(allowed.map((r) => r.toLowerCase()))
  const found = []
  const urls = [...text.matchAll(URL_REF)]
  for (const [m, owner, repo] of urls) if (repo !== undefined && !open.has(fullName(owner, repo))) found.push(m)
  const rest = urls.reduce((t, [m]) => t.replace(m, ' '), text)
  for (const [m, owner, repo] of rest.matchAll(REPO_REF)) if (!open.has(fullName(owner, repo))) found.push(m)
  for (const [m, repo] of rest.replace(REPO_REF, ' ').matchAll(ORG_NAME)) if (!open.has(fullName('fleetless', repo))) found.push(m)
  return found
}

function isReference(part) {
  if (BARE_REF.test(part)) return true
  for (const re of [URL_REF, REPO_REF]) {
    const m = part.match(new RegExp(`^(?:${re.source})$`, 'i'))
    if (m) return true
  }
  return false
}

/**
 * A subject without the references a reader of the notes cannot open, where
 * that loses no words: only a group in brackets at the very end, made of
 * references alone, `(owner/repo#1, #2)`. Its public references stay; an
 * empty group goes. A reference anywhere else is left for the check to
 * refuse, because cutting it out of a sentence breaks the sentence.
 */
export function cleanSubject(subject, allowed = PUBLIC_REPOSITORIES) {
  const group = /\s*\(([^()]*)\)\s*$/.exec(subject)
  if (!group) return subject
  const parts = group[1].split(',').map((p) => p.trim())
  if (!parts.every(isReference)) return subject
  const kept = parts.filter((p) => privateReferences(p, allowed).length === 0)
  const head = subject.slice(0, group.index)
  return kept.length ? `${head} (${kept.join(', ')})` : head
}

/**
 * The bullets of a written debian/release-notes: `* text` starts one, a line
 * indented by two or more spaces continues it, blank lines are ignored.
 * Anything else is refused rather than guessed at.
 */
export function parseReleaseNotes(text) {
  const bullets = []
  for (const [i, line] of text.split('\n').entries()) {
    if (line.trim() === '') continue
    const start = /^\* (\S.*)$/.exec(line)
    if (start) bullets.push([start[1].trimEnd()])
    else if (/^ {2,}\S/.test(line) && bullets.length) bullets.at(-1).push(line.trim())
    else throw new ReleaseError(`debian/release-notes line ${i + 1} is neither "* text" nor an indented continuation`)
  }
  if (bullets.length === 0) throw new ReleaseError('debian/release-notes has no bullet: delete it to list the commit subjects')
  return bullets
}

/** Refuses bullets that name a repository the reader cannot open; `source` says what to change. */
function refusePrivate(bullets, source, allowed) {
  const bad = bullets.filter((b) => privateReferences(b.join(' '), allowed).length)
  if (bad.length === 0) return
  const named = bad.map((b) => `  ${b.join(' ')}`).join('\n')
  if (source === 'subjects')
    throw new ReleaseError(`these commit subjects name a repository the notes may not name, where cutting would break the sentence; this release needs written notes in debian/release-notes:\n${named}`)
  throw new ReleaseError(`debian/release-notes names a repository the notes may not name:\n${named}`)
}

/**
 * The bullets a release lists: the written notes when there are any,
 * otherwise each user-facing subject, cleaned. Either way nothing that names
 * a non-public repository gets through.
 */
export function releaseBullets({ subjects, notes = null, allowed = PUBLIC_REPOSITORIES }) {
  if (notes !== null) {
    const bullets = parseReleaseNotes(notes)
    refusePrivate(bullets, 'notes', allowed)
    return bullets
  }
  const bullets = subjects.filter(isUserFacing).map((s) => [cleanSubject(s, allowed)])
  if (bullets.length === 0) throw new ReleaseError('no user-facing commit since the last release: nothing for apt to announce')
  refusePrivate(bullets, 'subjects', allowed)
  return bullets
}

/**
 * What `write` tells the log when written notes replace the subjects: a commit
 * that landed after the notes were written would be missing from them, and the
 * person who pressed Release should see that. The log is public too, so the
 * subjects appear cleaned, or only counted when one of them would be refused.
 */
export function replacedSubjects(subjects, allowed = PUBLIC_REPOSITORIES) {
  const listed = subjects.filter(isUserFacing).map((s) => cleanSubject(s, allowed))
  const head = `debian/release-notes replaces ${listed.length} user-facing commit subject(s)`
  if (listed.some((s) => privateReferences(s, allowed).length)) return `${head}; one names a repository the notes may not name, so they are only counted`
  return [`${head}:`, ...listed.map((s) => `  ${s}`)].join('\n')
}

/**
 * A new top entry for `version`, in the shape of the ones before it: the same
 * package line, one bullet per user-facing commit subject in the range (or per
 * written note, `notes` being debian/release-notes' text), and the maintainer
 * line of the entry below it. The release writes subjects, not prose: a commit
 * subject is the release note, so it should read like one. A release whose
 * subjects do not gets written notes. A top entry already at `version` (a
 * re-run) returns the text unchanged.
 */
export function debianEntry(text, { version, subjects, date, notes = null, allowed = PUBLIC_REPOSITORIES }) {
  parseVersion(version)
  const lines = text.split('\n')
  const head = /^(\S+) \(([^)]+)\) (.*)$/.exec(lines[0])
  if (!head) throw new ReleaseError('debian/changelog.in does not start with an entry line')
  if (head[2].split('-')[0] === version) return text
  const maintainer = /^ -- (.+?>) {2}/m.exec(text)
  if (!maintainer) throw new ReleaseError('debian/changelog.in has no " -- Name <email>  date" line to copy')
  const bullets = releaseBullets({ subjects, notes, allowed })
  // The Debian revision is optional. Without a `-`, indexOf returns -1 and a
  // plain slice would cut the last character off the version instead.
  const dash = head[2].indexOf('-')
  const revision = dash === -1 ? '' : head[2].slice(dash)
  return [
    `${head[1]} (${version}${revision}) ${head[3]}`,
    '',
    ...bullets.flatMap(([first, ...more]) => [`  * ${first}`, ...more.map((l) => `    ${l}`)]),
    '',
    ` -- ${maintainer[1]}  ${date}`,
    '',
    text,
  ].join('\n')
}

/**
 * The top entry's bullets, placeholders named rather than filled: one release
 * carries every distribution. Refused, like `write`, when they name a
 * repository the notes may not name.
 */
export function releaseNotes(text, allowed = PUBLIC_REPOSITORIES) {
  const lines = text.split('\n')
  const end = lines.findIndex((l) => l.startsWith(' -- '))
  if (end === -1) throw new ReleaseError('debian/changelog.in has no complete top entry')
  const notes = lines
    .slice(1, end)
    .map((l) => l.replace(/^ {2}/, ''))
    .join('\n')
    .replace(/@ROS_DISTRO@/g, '<distro>')
    .replace(/@DEB_CODENAME@/g, '<codename>')
    .trim()
  const bad = privateReferences(notes, allowed)
  if (bad.length) throw new ReleaseError(`the top debian/changelog.in entry names a repository the notes may not name: ${bad.join(', ')}`)
  return notes
}

const NOTES = 'debian/release-notes'

function parseArgs(argv) {
  const [command, ...rest] = argv
  const flags = {}
  for (let i = 0; i < rest.length; i += 2) {
    if (!rest[i].startsWith('--') || rest[i + 1] === undefined) throw new ReleaseError(`unexpected argument '${rest[i]}'`, 2)
    flags[rest[i].slice(2)] = rest[i + 1]
  }
  return { command, flags }
}

export function main(argv) {
  const { command, flags } = parseArgs(argv)
  const changelog = 'debian/changelog.in'
  switch (command) {
    case 'write': {
      const version = flags.version
      if (!version) throw new ReleaseError('--version <X.Y.Z> is required', 2)
      // Oldest first, the order the changes were made in.
      const subjects = commitsSince(currentTag()).map((c) => c.subject).reverse()
      const date = flags.date ?? debianDate(new Date())
      const notes = existsSync(NOTES) ? readFileSync(NOTES, 'utf8') : null
      // Everything is computed before the first write, so a refusal leaves
      // the working tree as it was.
      const entry = debianEntry(readFileSync(changelog, 'utf8'), { version, subjects, date, notes })
      const init = setInitVersion(readFileSync('fleetless_bridge/__init__.py', 'utf8'), version)
      const xml = setPackageXml(readFileSync('package.xml', 'utf8'), version)
      writeFileSync('fleetless_bridge/__init__.py', init)
      writeFileSync('package.xml', xml)
      writeFileSync(changelog, entry)
      if (notes === null) return ''
      // The notes are for this release only; the release commit takes the
      // deletion with it (`git commit -a`).
      unlinkSync(NOTES)
      return replacedSubjects(subjects)
    }
    case 'notes':
      return releaseNotes(readFileSync(changelog, 'utf8'))
    default:
      throw new ReleaseError(`unknown command '${command ?? ''}'`, 2)
  }
}

const invokedDirectly = (() => {
  try {
    return process.argv[1] !== undefined && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url))
  } catch {
    return false
  }
})()
if (invokedDirectly) {
  try {
    const out = main(process.argv.slice(2))
    if (out) console.log(out)
  } catch (error) {
    if (error instanceof ReleaseError) {
      console.error(`bridge-version: ${error.message}`)
      process.exit(error.code)
    }
    throw error
  }
}
