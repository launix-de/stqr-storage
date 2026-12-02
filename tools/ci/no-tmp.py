#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Reject system-temporary payload staging in tracked code.

Explicit nonempty directories allow adjacent atomic replacements and owned
build workspaces. Tests may use environment-based temporary helpers because
CI relocates TMPDIR. No code, including tests and this checker, may hardcode
the system's conventional temporary path. This is a conservative static guard,
not a proof about runtime directory values or dynamically constructed calls.
"""
import ast
import re
import subprocess
import sys
from pathlib import Path

LITERAL_TMP = re.compile(r'(?<![\w./~-])/' + r'tmp(?![\w-])')
TEST = re.compile(r'(_test\.go$|[._]test\.m?js$|(^|/)tests?/|(^|/)(test[-_][^/]*|[^/]*[-_]test)\.py$|(^|/)test[-_][^/]*$)')
PY_HELPERS = {'mkstemp', 'mkdtemp', 'NamedTemporaryFile', 'TemporaryFile',
              'TemporaryDirectory', 'SpooledTemporaryFile'}


def kind(path, first):
    for suffixes, language in [(('.go',), 'go'), (('.c', '.h', '.cc', '.cpp', '.hpp'), 'c'),
                                (('.js', '.mjs', '.cjs', '.ts', '.tsx'), 'js'),
                                (('.rs',), 'rust'), (('.py',), 'py'), (('.sh', '.bash'), 'sh')]:
        if path.endswith(suffixes):
            return language
    if first.startswith('#!'):
        if 'python' in first:
            return 'py'
        if re.search(r'\b(?:ba|da|z)?sh\b', first):
            return 'sh'
    return None


def python_calls(text):
    """Resolve ordinary import aliases; AST handles multiline and nested args."""
    try:
        tree = ast.parse(text)
    except SyntaxError as error:
        return [(error.lineno or 1, 'cannot parse Python source for temporary helpers')]
    modules, names = {'tempfile'}, {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(a.asname or a.name for a in node.names if a.name == 'tempfile')
        elif isinstance(node, ast.ImportFrom) and node.module == 'tempfile':
            names.update({a.asname or a.name: a.name for a in node.names})
            if any(a.name == '*' for a in node.names):
                names.update({n: n for n in PY_HELPERS | {'gettempdir', 'gettempdirb'}})
    out = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        fn = node.func
        name = names.get(fn.id) if isinstance(fn, ast.Name) else None
        if isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name) and fn.value.id in modules:
            name = fn.attr
        if name in {'gettempdir', 'gettempdirb'}:
            out.append((node.lineno, 'tempfile system-directory lookup'))
        elif name in PY_HELPERS:
            directory = next((kw.value for kw in node.keywords if kw.arg == 'dir'), None)
            # Python tempfile positional signatures differ by helper.
            position = {'mkstemp': 2, 'mkdtemp': 2, 'TemporaryDirectory': 2,
                        'TemporaryFile': 6, 'NamedTemporaryFile': 6,
                        'SpooledTemporaryFile': 7}[name]
            if directory is None and len(node.args) > position:
                directory = node.args[position]
            if directory is None or isinstance(directory, ast.Constant) and directory.value in (None, '', b''):
                out.append((node.lineno, 'tempfile without a nonempty explicit directory'))
    return out


def matching(text, pattern, why):
    rule = re.compile(pattern, re.MULTILINE) if isinstance(pattern, str) else pattern
    return [(text.count('\n', 0, m.start()) + 1, why) for m in rule.finditer(text)]


def scan_source(path, text):
    language = kind(path, text.split('\n', 1)[0])
    if language is None:
        return []
    out = matching(text, LITERAL_TMP, 'literal system temporary path')
    if TEST.search(path):
        return sorted(set(out))
    if language == 'py':
        out += python_calls(text)
    elif language == 'go':
        aliases = {'os', 'ioutil'}
        aliases.update(re.findall(r'\b(\w+)\s+"(?:os|io/ioutil)"', text))
        names = '|'.join(re.escape(a) for a in aliases)
        out += matching(text, rf'\b(?:{names})\s*\.\s*(?:CreateTemp|MkdirTemp|TempFile|TempDir)\s*\(\s*(?:""|``)', 'Go temporary helper defaults to system directory')
        out += matching(text, rf'\b(?:{names})\s*\.\s*TempDir\s*\(\s*\)', 'Go system-directory lookup')
        if re.search(r'\.\s+"(?:os|io/ioutil)"', text):
            out += matching(text, r'(?<![\w.])(?:CreateTemp|MkdirTemp|TempFile|TempDir)\s*\(\s*(?:""|``|\))', 'dot-imported Go temporary helper')
    elif language == 'c':
        out += matching(text, r'\b(?:tmpfile|tmpfile64|tmpnam|tmpnam_r|tempnam)\s*\(|\bP_tmpdir\b', 'C system temporary helper')
    elif language == 'js':
        out += matching(text, r'\b(?:\w+\s*\.\s*)?tmpdir\s*\(', 'JavaScript system-directory lookup')
        aliases = re.findall(r'\btmpdir\s+as\s+(\w+)', text) + re.findall(r'\btmpdir\s*:\s*(\w+)', text)
        for alias in aliases:
            out += matching(text, rf'\b{re.escape(alias)}\s*\(', 'aliased JavaScript system-directory lookup')
        out += matching(text, r'\b(?:tmp|temp)\s*\.\s*(?:file|dir|tmpName)(?:Sync)?\s*\(', 'JavaScript temporary helper requires explicit owned-directory review')
    elif language == 'rust':
        out += matching(text, r'\btemp_dir\s*\(|\b(?:tempfile|tempdir)\s*\(|\b(?:NamedTempFile|TempDir)\s*::\s*new\s*\(', 'Rust system temporary helper')
        aliases = re.findall(r'\b(?:temp_dir|tempfile|tempdir)\s+as\s+(\w+)', text)
        types = re.findall(r'\b(?:NamedTempFile|TempDir)\s+as\s+(\w+)', text)
        for alias in types:
            out += matching(text, rf'\b{re.escape(alias)}\s*::\s*new\s*\(', 'aliased Rust temporary type')
        for alias in aliases:
            out += matching(text, rf'\b{re.escape(alias)}\s*\(', 'aliased Rust system temporary helper')
    elif language == 'sh':
        # Join continuations without changing line count for diagnostics.
        joined = re.sub(r'\\\n', '  ', text)
        for m in re.finditer(r'(?<![\w/-])mktemp\b([^\n;|]*)', joined):
            args = m.group(1).split(')', 1)[0]
            explicit = re.search(r'''(?:^|\s)(?:-p\s+|--tmpdir(?:=|\s+))(["'][^"']*["']|[^\s]+)''', args)
            if explicit and explicit.group(1).strip("\"'") == '':
                explicit = None
            template = re.search(r'(?:^|\s)[\'\"]?[^\s]*[/$][^\s]*X{3}', args)
            if not explicit and not template:
                line = text.count('\n', 0, m.start()) + 1
                out.append((line, 'mktemp without explicit owned directory/template'))
    return sorted(set(out))


def main():
    paths = subprocess.check_output(['git', 'ls-files', '-z']).decode().split('\0')
    violations = []
    for path in filter(None, paths):
        try:
            text = Path(path).read_text(encoding='utf-8')
        except (UnicodeDecodeError, FileNotFoundError, IsADirectoryError):
            continue
        for number, why in scan_source(path, text):
            violations.append(f'{path}:{number}: {why}')
    if violations:
        print('\n'.join(violations), file=sys.stderr)
        print(f'\n{len(violations)} forbidden temporary uses; replace payload staging with accounted storage.', file=sys.stderr)
        return 1
    print('No forbidden temporary staging found in tracked code.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
