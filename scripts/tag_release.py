"""Create a local version tag on the commit shared by both release branches."""

import argparse
import json
import re
import subprocess
from urllib.error import URLError
from urllib.request import urlopen

RELEASE_VERSION = re.compile(r"(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}")
MAIN_REF = "refs/heads/main"
TAG_PREFIX = "refs/tags/"


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], text=True).strip()


def remote_refs(remote: str) -> dict[str, str]:
    output = git("ls-remote", "--", remote, MAIN_REF, f"{TAG_PREFIX}*")
    return {ref: oid for oid, ref in (line.split() for line in output.splitlines())}


def release_tags(refs: dict[str, str]) -> set[str]:
    names = (ref.removeprefix(TAG_PREFIX) for ref in refs if ref.startswith(TAG_PREFIX))
    return {name for name in names if RELEASE_VERSION.fullmatch(name)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-remote", default="origin")
    parser.add_argument("--github-remote", default="github")
    parser.add_argument("--bump", choices=("major", "minor", "patch"), default="patch")
    parser.add_argument("--dry-run", action="store_true", help="Print the proposed tag")
    args = parser.parse_args()

    try:
        commit = git("rev-parse", "HEAD")
        source_refs = remote_refs(args.source_remote)
        github_refs = remote_refs(args.github_remote)
        if commit != source_refs.get(MAIN_REF) or commit != github_refs.get(MAIN_REF):
            parser.exit(1, "HEAD must match main on both remotes before tagging.\n")

        current_tags = set(git("tag", "--points-at", "HEAD").splitlines())
        for refs in (source_refs, github_refs):
            for tag in release_tags(refs):
                ref = f"{TAG_PREFIX}{tag}"
                if refs.get(f"{ref}^{{}}", refs[ref]) == commit:
                    current_tags.add(tag)
        for tag in sorted(current_tags):
            if RELEASE_VERSION.fullmatch(tag):
                parser.exit(1, f"HEAD already has release tag {tag}. Use that tag.\n")

        local_tags = git("tag", "--list").splitlines()
        with urlopen("https://pypi.org/pypi/data-check/json", timeout=15) as response:
            published = json.load(response)["releases"]
        versions = release_tags(source_refs) | release_tags(github_refs)
        versions.update(
            tag for tag in (*local_tags, *published) if RELEASE_VERSION.fullmatch(tag)
        )
        if not versions:
            parser.exit(1, "No existing stable version found.\n")

        latest = max(tuple(map(int, tag.split("."))) for tag in versions)
        major, minor, patch = latest
        bumped = {
            "major": (major + 1, 0, 0),
            "minor": (major, minor + 1, 0),
            "patch": (major, minor, patch + 1),
        }[args.bump]
        tag = ".".join(map(str, bumped))
        if not args.dry_run:
            git("tag", "-a", tag, commit, "-m", f"Release {tag}")
    except (subprocess.CalledProcessError, URLError) as exc:
        parser.exit(1, f"Could not prepare release tag: {exc}\n")

    print(tag)


if __name__ == "__main__":
    main()
