"""No absolute user or site paths in tracked text files.

ALLOWED maps a file to why it may keep a hit. A listed file must still have a hit,
so the list only shrinks. Failure messages give file:line and pattern kind only,
because the matched text holds other people's usernames.
Patterns are built from pieces so this file does not match itself.
"""
import re
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
_S = '/'
_B = '\\'
PATTERNS = {
    'unix-home': re.compile(_S + 'Users' + _S + r'[^/\s]+' + _S + '|' + _S + 'home' + _S + r'[^/\s]+' + _S),
    'windows-users': re.compile(r'[A-Za-z]:[/\\]{1,2}' + 'Users' + r'[/\\]'),
    'onedrive': re.compile('One' + 'Drive'),
    'box': re.compile('Box' + '-Box|Box' + ' Sync'),
    'cloudstorage': re.compile('Library' + _S + 'CloudStorage'),
    'volumes': re.compile(_S + 'Volumes' + _S),
}
ALLOWED = {
    'dev/sofa2/sofa2_devrun.py': "Whiskey's; hardcoded site path at line 37, listed for him",
    'tests/utils/med_unit_converter/test_docs_drift.py': 'deliberate user-path fixtures for the docs-drift check',
}


def scan_text(text):
    """Return [(line_number, kind)] for each pattern hit."""
    return [(n, kind) for n, line in enumerate(text.splitlines(), 1)
            for kind, rx in PATTERNS.items() if rx.search(line)]


def scan_repo():
    files = subprocess.run(['git', 'ls-files', '-z'], cwd=REPO, capture_output=True, check=True).stdout
    hits = {}
    for rel in filter(None, files.decode().split('\0')):
        if rel.endswith('uv.lock') or not (REPO / rel).is_file():
            continue
        raw = (REPO / rel).read_bytes()
        if b'\0' in raw:
            continue
        try:
            text = raw.decode('utf-8')
        except UnicodeDecodeError:
            continue
        if found := scan_text(text):
            hits[rel] = found
    return hits


def test_no_site_paths():
    hits = scan_repo()
    bad = [f'{f}:{n} ({k})' for f, h in sorted(hits.items()) if f not in ALLOWED for n, k in h]
    stale = [f for f in ALLOWED if f not in hits]
    assert not bad, 'absolute user/site path in tracked files:\n' + '\n'.join(bad)
    assert not stale, f'allowlisted files with no hit left, remove from ALLOWED: {stale}'


def test_scanner_flags_each_kind_and_not_urls():
    planted = {
        'unix-home': _S + 'Users' + _S + 'someone' + _S + 'data',
        'windows-users': 'D:' + _S + 'Users' + _S + 'x',
        'onedrive': 'C:' + _B + 'a' + _B + 'One' + 'Drive - Site',
        'box': 'Box' + '-Box/clif',
        'cloudstorage': 'Library' + _S + 'CloudStorage' + _S + 'x',
        'volumes': _S + 'Volumes' + _S + 'disk',
    }
    planted['unix-home-linux'] = _S + 'home' + _S + 'someone' + _S + 'data'
    for kind, text in planted.items():
        assert kind.split('-linux')[0] in {k for _, k in scan_text(f'x = "{text}"')}, kind
    assert scan_text('see https://example.com/Users/guide and data/clif_demo/x.parquet') == []
