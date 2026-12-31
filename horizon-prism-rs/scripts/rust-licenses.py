"""Write the licences of the libraries the server links, for the image.

Run in the workspace's folder: python3 scripts/rust-licenses.py <output file>.
cargo-about finds the libraries and their licence texts, and fails on a licence
about.toml does not accept. Where it has only a licence's blank template, the
library's own files are written instead, or its authors (else its repository's
owner) when it ships none.
NOTICE files are written at the end.
"""

import json
import pathlib
import re
import subprocess
import sys

BLANK = re.compile(r"<(year|owner|copyright holders?)>|\[(year|fullname)\]", re.I)
LICENCE = re.compile(r"^(licen[cs]e|copying|copyright|unlicense)", re.I)
NOTICE = re.compile(r"^notice", re.I)
RULE = "-" * 80


def run(*args):
    return json.loads(subprocess.run(args, check=True, stdout=subprocess.PIPE).stdout)


def main(out):
    about = run("cargo", "about", "generate", "--locked", "--fail", "-c", "about.toml", "--format", "json")
    packages = {(p["name"], p["version"]): p for p in run("cargo", "metadata", "--locked", "--format-version", "1")["packages"]}

    def files(key, pattern):
        folder = pathlib.Path(packages[key]["manifest_path"]).parent
        return [f for f in sorted(folder.iterdir()) if f.is_file() and pattern.match(f.name)]

    def line(key):
        return f"- {key[0]} {key[1]}: {packages[key]['repository'] or 'https://crates.io/crates/' + key[0]}"

    def authors(key):
        owner = re.match(r"https?://[^/]+/([^/]+)/", packages[key]["repository"] or "")
        return ", ".join(packages[key]["authors"]) or (owner[1] if owner else "see its source")

    parts, linked, own = [], set(), {}
    for licence in about["licenses"]:
        users = [(u["crate"]["name"], u["crate"]["version"]) for u in licence["used_by"]]
        linked.update(users)
        title = f"{licence['name']} ({licence['id']})"
        if BLANK.search(licence["text"]):
            for key in [k for k in users if files(k, LICENCE)]:
                own.setdefault(key, []).append(title)
            users = [k for k in users if not files(k, LICENCE)]
            if not users:
                continue
            title += ", for libraries that ship no licence file"
            lines = [f"{line(k)}\n  Copyright its authors: {authors(k)}" for k in users]
        else:
            lines = [line(k) for k in users]
        parts.append(f"{title}\n\nUsed by:\n" + "\n".join(lines) + f"\n\n{licence['text'].strip()}")
    for key, titles in sorted(own.items()):
        texts = [f"{f.name}:\n\n{f.read_text(errors='replace').strip()}" for f in files(key, LICENCE)]
        parts.append(f"{'; '.join(titles)}\n\nUsed by:\n{line(key)}\n\n" + "\n\n".join(texts))
    for key in sorted(linked):
        for f in files(key, NOTICE):
            parts.append(f"{f.name} of:\n{line(key)}\n\n{f.read_text(errors='replace').strip()}")

    if not linked:
        sys.exit("rust-licenses: cargo-about named no library")
    head = "Licences of the Rust libraries in Horizon-Prism\n\nEach library's source is at the address beside its name."
    pathlib.Path(out).write_text(f"\n\n{RULE}\n".join([head, *parts]) + "\n")
    print(f"rust-licenses: {len(linked)} libraries, {len(parts)} texts")


if __name__ == "__main__":
    main(sys.argv[1])
