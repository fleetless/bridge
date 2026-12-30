// SPDX-License-Identifier: Apache-2.0
// The bridge's own release commit. The shared cases are release.test.mjs's.
//
//   node --test '.github/release/*.test.mjs'

import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'

import {
  PUBLIC_REPOSITORIES,
  cleanSubject,
  debianDate,
  debianEntry,
  main,
  parseReleaseNotes,
  privateReferences,
  releaseNotes,
  replacedSubjects,
  setInitVersion,
  setPackageXml,
} from './bridge-version.mjs'

const CHANGELOG = [
  'ros-@ROS_DISTRO@-fleetless-bridge (4.0.0-0@DEB_CODENAME@) @DEB_CODENAME@; urgency=medium',
  '',
  '  * **Low-bandwidth mode.** Prose.',
  '',
  ' -- Maintainer Name <maintainer@example.org>  Mon, 21 Sep 2026 18:00:00 +0200',
  '',
  'ros-@ROS_DISTRO@-fleetless-bridge (3.1.0-0@DEB_CODENAME@) @DEB_CODENAME@; urgency=medium',
  '',
  '  * Older.',
  '',
  ' -- Maintainer Name <maintainer@example.org>  Tue, 08 Sep 2026 12:00:00 +0200',
  '',
].join('\n')
const DATE = 'Wed, 23 Sep 2026 17:00:00 +0000'

test('setInitVersion: the one __version__ line, nothing else', () => {
  const text = '"""Doc mentioning __version__."""\n\n__version__ = "4.0.0"\n'
  assert.equal(setInitVersion(text, '4.0.1'), '"""Doc mentioning __version__."""\n\n__version__ = "4.0.1"\n')
  assert.throws(() => setInitVersion('nothing\n', '4.0.1'), /no `__version__/)
})
test('setPackageXml: the package\'s <version>, not the XML declaration', () => {
  const text = '<?xml version="1.0"?>\n<package format="3">\n  <version>4.0.0</version>\n</package>\n'
  assert.equal(setPackageXml(text, '4.0.1'), '<?xml version="1.0"?>\n<package format="3">\n  <version>4.0.1</version>\n</package>\n')
})
test('debianDate: RFC 2822 in UTC', () => {
  assert.equal(debianDate(new Date(Date.UTC(2026, 8, 23, 17, 0, 0))), DATE)
})
test('debianEntry: a new top entry, one bullet per subject, the maintainer copied', () => {
  const out = debianEntry(CHANGELOG, { version: '4.0.1', subjects: ['fix(sampling): a non-finite float becomes null on the wire', 'feat: low-bandwidth mode'], date: DATE })
  assert.equal(
    out.split('\n').slice(0, 8).join('\n'),
    [
      'ros-@ROS_DISTRO@-fleetless-bridge (4.0.1-0@DEB_CODENAME@) @DEB_CODENAME@; urgency=medium',
      '',
      '  * fix(sampling): a non-finite float becomes null on the wire',
      '  * feat: low-bandwidth mode',
      '',
      ` -- Maintainer Name <maintainer@example.org>  ${DATE}`,
      '',
      'ros-@ROS_DISTRO@-fleetless-bridge (4.0.0-0@DEB_CODENAME@) @DEB_CODENAME@; urgency=medium',
    ].join('\n'),
  )
  assert.ok(out.endsWith(CHANGELOG))
})
test('debianEntry: a release commit in the range is not listed', () => {
  const out = debianEntry(CHANGELOG, { version: '4.0.1', subjects: ['chore(release): 4.0.0', 'fix: a'], date: DATE })
  assert.doesNotMatch(out.split(' -- ')[0], /chore\(release\)/)
})
test('debianEntry: already at the version (a re-run): unchanged', () => {
  const once = debianEntry(CHANGELOG, { version: '4.0.1', subjects: ['fix: a'], date: DATE })
  assert.equal(debianEntry(once, { version: '4.0.1', subjects: ['fix: a', 'fix: b'], date: DATE }), once)
})
test('debianEntry: every housekeeping type is left out, a fix is kept', () => {
  const subjects = [
    'chore: bump a dev dependency',
    'ci: run on ubuntu-latest',
    'build(deb): drop a stale dependency',
    'test(camera-sources): drop a bound',
    'style: reformat',
    'fix(sampling): a non-finite float becomes null on the wire',
  ]
  const bullets = debianEntry(CHANGELOG, { version: '4.0.1', subjects, date: DATE }).split(' -- ')[0]
  assert.match(bullets, /^ {2}\* fix\(sampling\): /m)
  for (const type of ['chore', 'ci', 'build', 'test', 'style']) assert.doesNotMatch(bullets, new RegExp(`\\* ${type}`))
})
test('debianEntry: the release scope is left out whatever its type', () => {
  const subjects = ['feat(release): a Release button', 'fix(release): the review\'s four minors', 'feat(assets): a per-robot store']
  const bullets = debianEntry(CHANGELOG, { version: '4.0.1', subjects, date: DATE }).split(' -- ')[0]
  assert.doesNotMatch(bullets, /\(release\)/)
  assert.match(bullets, /\* feat\(assets\): a per-robot store/)
})
test('debianEntry: nothing user-facing is refused', () => {
  assert.throws(
    () => debianEntry(CHANGELOG, { version: '4.0.1', subjects: ['chore(release): 4.0.0', 'ci: pin the runner'], date: DATE }),
    /nothing for apt to announce/,
  )
})
test('debianEntry: a version line without a Debian revision keeps the whole version', () => {
  const text = CHANGELOG.replace('(4.0.0-0@DEB_CODENAME@)', '(4.0.0)')
  const out = debianEntry(text, { version: '4.0.1', subjects: ['fix: a'], date: DATE })
  assert.equal(out.split('\n')[0], 'ros-@ROS_DISTRO@-fleetless-bridge (4.0.1) @DEB_CODENAME@; urgency=medium')
})
test('releaseNotes: the top entry\'s bullets, placeholders named', () => {
  const text = 'ros-@ROS_DISTRO@-fleetless-bridge (4.0.1-0@DEB_CODENAME@) x\n\n  * On @DEB_CODENAME@ for @ROS_DISTRO@,\n    wrapped.\n  * Two.\n\n -- M <m@example.org>  d\n\nolder\n'
  assert.equal(releaseNotes(text), '* On <codename> for <distro>,\n  wrapped.\n* Two.')
})

// The references below are invented: `example/open` stands for a public
// repository, everything else for one a reader of the notes cannot open.
const OPEN = ['example/open', 'fleetless/bridge']

test('privateReferences: owner/repo#N, URLs and fleetless/<name> off the list; #N, listed ones and paths pass', () => {
  assert.deepEqual(privateReferences('fix: a (acme/attic#7)', OPEN), ['acme/attic#7'])
  assert.deepEqual(privateReferences('fix: a (example/open#7, #12, fleetless/bridge#3)', OPEN), [])
  assert.deepEqual(privateReferences('docs: see https://github.com/acme/attic/issues/7 for it', OPEN), ['https://github.com/acme/attic/issues/7'])
  assert.deepEqual(privateReferences('docs: see https://github.com/example/open/pull/7.', OPEN), [])
  assert.deepEqual(privateReferences('docs: needs the release of fleetless/vault that has it', OPEN), ['fleetless/vault'])
  assert.deepEqual(privateReferences('docs: needs Fleetless/Vault', OPEN), ['Fleetless/Vault'])
  assert.deepEqual(privateReferences('fix: the topic /fleetless/jobs and ghcr.io/fleetless/vault are paths', OPEN), [])
  assert.deepEqual(privateReferences('docs: https://github.com/fleetless names no repository', OPEN), [])
})
test('PUBLIC_REPOSITORIES: names the bridge itself, owner and repository each time', () => {
  assert.ok(PUBLIC_REPOSITORIES.includes('fleetless/bridge'))
  for (const r of PUBLIC_REPOSITORIES) assert.match(r, /^fleetless\/[\w.-]+$/)
})
test('cleanSubject: a trailing group of references loses the ones off the list', () => {
  assert.equal(cleanSubject('fix(jobs): an end goes out again (acme/attic#7)', OPEN), 'fix(jobs): an end goes out again')
  assert.equal(cleanSubject('fix(jobs): an end goes out again (acme/attic#7, acme/vault#2)', OPEN), 'fix(jobs): an end goes out again')
  assert.equal(cleanSubject('fix: a (acme/attic#7, #12, example/open#3)', OPEN), 'fix: a (#12, example/open#3)')
  assert.equal(cleanSubject('fix: a (https://github.com/acme/attic/pull/7)', OPEN), 'fix: a')
  assert.equal(cleanSubject('fix: a (#12)', OPEN), 'fix: a (#12)')
})
test('cleanSubject: a reference anywhere but a trailing group of references is left for the check', () => {
  for (const s of [
    'docs: needs the release that contains acme/attic#7; older ones drop it',
    'docs: see https://github.com/acme/attic/issues/7',
    'fix: a (as acme/attic#7 asked)',
    'fix: a (acme/attic#7) and b',
  ]) assert.equal(cleanSubject(s, OPEN), s)
})
test('debianEntry: cleaned subjects, the references off the list gone', () => {
  const out = debianEntry(CHANGELOG, { version: '4.0.1', subjects: ['fix: a (acme/attic#7)', 'fix: b (#12)'], date: DATE, allowed: OPEN })
  assert.deepEqual(out.split('\n').slice(2, 4), ['  * fix: a', '  * fix: b (#12)'])
})
test('debianEntry: a reference in a sentence, a URL or a bare repository name is refused, naming the subject', () => {
  for (const s of [
    'docs: needs the release that contains acme/attic#7; older ones drop it',
    'docs: see https://github.com/acme/attic/issues/7',
    'docs: needs fleetless/vault first',
  ]) {
    assert.throws(
      () => debianEntry(CHANGELOG, { version: '4.0.1', subjects: ['fix: fine', s], date: DATE, allowed: OPEN }),
      (e) => e.message.includes(s) && /needs written notes in debian\/release-notes/.test(e.message) && !e.message.includes('fix: fine'),
    )
  }
})
test('parseReleaseNotes: bullets with continuations; blank lines ignored; anything else refused', () => {
  assert.deepEqual(parseReleaseNotes('* one\n\n* two,\n  wrapped\n'), [['one'], ['two,', 'wrapped']])
  assert.throws(() => parseReleaseNotes('one\n'), /line 1/)
  assert.throws(() => parseReleaseNotes('  wrapped first\n'), /line 1/)
  assert.throws(() => parseReleaseNotes('\n\n'), /no bullet/)
})
test('debianEntry: written notes replace the subjects, continuations kept', () => {
  const out = debianEntry(CHANGELOG, { version: '4.0.1', subjects: ['chore: x', 'fix: a (acme/attic#7)'], notes: '* docs: needs cloud 2.0\n* fix: a,\n  wrapped\n', date: DATE, allowed: OPEN })
  assert.deepEqual(out.split('\n').slice(0, 7), [
    'ros-@ROS_DISTRO@-fleetless-bridge (4.0.1-0@DEB_CODENAME@) @DEB_CODENAME@; urgency=medium',
    '',
    '  * docs: needs cloud 2.0',
    '  * fix: a,',
    '    wrapped',
    '',
    ` -- Maintainer Name <maintainer@example.org>  ${DATE}`,
  ])
})
test('debianEntry: written notes that name a repository off the list are refused; subjects that would be are not read', () => {
  const subjects = ['docs: needs acme/attic#7 first']
  assert.throws(() => debianEntry(CHANGELOG, { version: '4.0.1', subjects, notes: '* fix: a, as acme/attic#7 asked\n', date: DATE, allowed: OPEN }), /debian\/release-notes names/)
  assert.throws(() => debianEntry(CHANGELOG, { version: '4.0.1', subjects, notes: '* fix: a\n  https://github.com/acme/attic\n', date: DATE, allowed: OPEN }), /debian\/release-notes names/)
  assert.doesNotThrow(() => debianEntry(CHANGELOG, { version: '4.0.1', subjects, notes: '* fix: a\n', date: DATE, allowed: OPEN }))
})
test('replacedSubjects: the user-facing subjects cleaned, or only counted when one would be refused', () => {
  assert.equal(replacedSubjects(['chore: x', 'fix: a (acme/attic#7)', 'fix: b'], OPEN), 'debian/release-notes replaces 2 user-facing commit subject(s):\n  fix: a\n  fix: b')
  const counted = replacedSubjects(['fix: a', 'docs: needs acme/attic#7 first'], OPEN)
  assert.match(counted, /replaces 2 user-facing commit subject\(s\); one names a repository/)
  assert.doesNotMatch(counted, /attic|fix: a/)
})
test('releaseNotes: a top entry that names a repository off the list is refused', () => {
  const text = 'p (4.0.1-0x) x\n\n  * fix: a (acme/attic#7)\n\n -- M <m@example.org>  d\n'
  assert.throws(() => releaseNotes(text, OPEN), /names a repository/)
  assert.equal(releaseNotes(text.replace(' (acme/attic#7)', ''), OPEN), '* fix: a')
})

// `write` end to end, in a repository of its own: written notes are used and
// deleted, and a refusal writes nothing at all.
function scratchRepo(subjects, notes) {
  const dir = mkdtempSync(join(tmpdir(), 'bridge-version-'))
  const env = { ...process.env, GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.invalid', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.invalid', GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' }
  const g = (...a) => execFileSync('git', a, { cwd: dir, encoding: 'utf8', env }).trim()
  mkdirSync(join(dir, 'fleetless_bridge'))
  mkdirSync(join(dir, 'debian'))
  writeFileSync(join(dir, 'fleetless_bridge/__init__.py'), '__version__ = "4.0.0"\n')
  writeFileSync(join(dir, 'package.xml'), '<package>\n  <version>4.0.0</version>\n</package>\n')
  writeFileSync(join(dir, 'debian/changelog.in'), CHANGELOG)
  g('init', '-q', '-b', 'main')
  g('add', '-A')
  g('commit', '-qm', 'chore(release): 4.0.0')
  g('tag', 'v4.0.0')
  for (const s of subjects) g('commit', '-q', '--allow-empty', '-m', s)
  if (notes !== null) writeFileSync(join(dir, 'debian/release-notes'), notes)
  return dir
}
function inRepo(dir, fn) {
  const here = process.cwd()
  process.chdir(dir)
  try {
    return fn()
  } finally {
    process.chdir(here)
  }
}
const tree = (dir) => ['fleetless_bridge/__init__.py', 'package.xml', 'debian/changelog.in', 'debian/release-notes'].map((f) => (existsSync(join(dir, f)) ? readFileSync(join(dir, f), 'utf8') : null))

test('main write: written notes become the entry, the file is deleted, the replaced subjects are printed', () => {
  const dir = scratchRepo(['fix: a', 'fix: b'], '* fix: both, said once\n')
  try {
    const out = inRepo(dir, () => main(['write', '--version', '4.0.1', '--date', DATE]))
    assert.equal(out, 'debian/release-notes replaces 2 user-facing commit subject(s):\n  fix: a\n  fix: b')
    const [init, xml, changelog, notes] = tree(dir)
    assert.equal(init, '__version__ = "4.0.1"\n')
    assert.match(xml, /<version>4\.0\.1<\/version>/)
    assert.equal(changelog.split('\n')[2], '  * fix: both, said once')
    assert.equal(notes, null)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
test('main write: a refused subject or a refused note leaves the working tree untouched', () => {
  for (const [subjects, notes] of [
    [['docs: needs the release that contains fleetless/vault#7; older ones drop it'], null],
    [['fix: a'], '* fix: a, as fleetless/vault#7 asked\n'],
  ]) {
    const dir = scratchRepo(subjects, notes)
    try {
      const before = tree(dir)
      assert.throws(() => inRepo(dir, () => main(['write', '--version', '4.0.1', '--date', DATE])), /names a repository|needs written notes/)
      assert.deepEqual(tree(dir), before)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  }
})
