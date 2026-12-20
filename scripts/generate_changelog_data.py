#!/usr/bin/env python3
"""
Collect commit data between two refs and output structured JSON for changelog generation.

Usage:
    python3 scripts/generate_changelog_data.py <current_ref> <previous_ref>

If <current_ref> tag doesn't exist, HEAD is used instead.
"""

import argparse
import json
import re
import subprocess
import sys
from datetime import date


# Upper bound on one git command; a log over a release range takes seconds.
GIT_TIMEOUT_SECONDS = 120


def run_command(args, cwd=None):
    """Run a command given as an argument list and return its stdout.

    Returns an empty string on failure. No shell is involved, so a ref name is
    only ever an argument to git.
    """
    try:
        result = subprocess.run(
            args,
            cwd=cwd,
            capture_output=True,
            text=True,
            check=True,
            timeout=GIT_TIMEOUT_SECONDS,
        )
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        print(f"Command failed: {' '.join(args)}", file=sys.stderr)
        if e.stderr:
            print(f"  stderr: {e.stderr.strip()}", file=sys.stderr)
        return ""
    except subprocess.TimeoutExpired:
        print(
            f"Command timed out after {GIT_TIMEOUT_SECONDS}s: {' '.join(args)}",
            file=sys.stderr,
        )
        return ""


def get_repo_root():
    root = run_command(["git", "rev-parse", "--show-toplevel"])
    if not root:
        print("Error: not inside a git repository", file=sys.stderr)
        sys.exit(1)
    return root


def ref_exists(ref, cwd):
    """Check whether a git ref (tag, branch, commit) exists."""
    try:
        subprocess.run(
            ["git", "rev-parse", "--verify", "--end-of-options", ref],
            cwd=cwd,
            capture_output=True,
            text=True,
            check=True,
            timeout=GIT_TIMEOUT_SECONDS,
        )
        return True
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        return False


def resolve_ref(ref, cwd, allow_head_fallback=False):
    """Resolve a git ref.

    The ref for the version being released does not exist yet at this point, so
    HEAD is the right stand-in for it. Every other ref must resolve: silently
    falling back to HEAD there yields an empty HEAD..HEAD range and a changelog
    that looks like "no changes".
    """
    if ref_exists(ref, cwd):
        return ref
    if allow_head_fallback:
        print(f"Ref '{ref}' not found, using HEAD instead", file=sys.stderr)
        return "HEAD"
    print(
        f"Error: ref '{ref}' does not exist. Expected a tag or commit to "
        f"compare against; refusing to fall back to HEAD.",
        file=sys.stderr,
    )
    sys.exit(1)


# ---------------------------------------------------------------------------
# Category detection (tuned for waldur-site-agent commit style)
# ---------------------------------------------------------------------------

CATEGORY_RULES = [
    (
        "features",
        re.compile(
            r"^(Add |Implement |Support |Introduce |Create )", re.IGNORECASE
        ),
    ),
    (
        "fixes",
        re.compile(
            r"^(Fix |fix:|Correct |Handle .*(error|fail|invalid|missing|broken))",
            re.IGNORECASE,
        ),
    ),
    (
        "refactor",
        re.compile(
            r"^(Move |Refactor |Migrate |Remove |Clean )", re.IGNORECASE
        ),
    ),
    (
        "chore",
        re.compile(
            r"^(Bump |Release )|version.bump|dependency.update",
            re.IGNORECASE,
        ),
    ),
    (
        "docs",
        re.compile(r"^docs:", re.IGNORECASE),
    ),
]


def categorize_commit(subject, changed_files):
    """Return a category string for a commit."""
    for category, pattern in CATEGORY_RULES:
        if pattern.search(subject):
            return category

    # Docs heuristic: if all changed files are docs/ or README
    if changed_files and all(
        f.startswith("docs/") or f.upper().startswith("README") for f in changed_files
    ):
        return "docs"

    return "other"


# ---------------------------------------------------------------------------
# Commit collection
# ---------------------------------------------------------------------------


def collect_commits(prev_ref, current_ref, cwd):
    """Return list of commit dicts between prev_ref..current_ref."""
    fmt = "%h|%s|%an|%ad|%b%x00"
    output = run_command(
        [
            "git",
            "log",
            f"--pretty=format:{fmt}",
            "--date=short",
            "--no-merges",
            "--end-of-options",
            f"{prev_ref}..{current_ref}",
        ],
        cwd=cwd,
    )
    if not output:
        return []

    commits = []
    entries = [e.strip() for e in output.split("\x00") if e.strip()]
    for entry in entries:
        parts = entry.split("|", 4)
        if len(parts) < 4:
            continue
        commit_hash = parts[0]
        changed_files = get_commit_files(commit_hash, cwd)
        subject = parts[1]
        category = categorize_commit(subject, changed_files)

        commits.append(
            {
                "hash": commit_hash,
                "subject": subject,
                "author": parts[2],
                "date": parts[3],
                "body": (parts[4].strip()[:500] if len(parts) > 4 else ""),
                "changed_files": changed_files,
                "category": category,
            }
        )
    return commits


def get_commit_files(commit_hash, cwd):
    """Return list of files changed in a single commit."""
    output = run_command(
        ["git", "diff-tree", "--no-commit-id", "--name-only", "-r", "--end-of-options", commit_hash],
        cwd=cwd,
    )
    if not output:
        return []
    return [f for f in output.split("\n") if f.strip()]


# ---------------------------------------------------------------------------
# Aggregate stats
# ---------------------------------------------------------------------------


def aggregate_stats(prev_ref, current_ref, cwd):
    """Return dict with files_changed, lines_added, lines_removed."""
    numstat = run_command(
        ["git", "diff", "--numstat", "--end-of-options", f"{prev_ref}..{current_ref}"], cwd=cwd
    )
    files_changed = 0
    lines_added = 0
    lines_removed = 0

    for line in numstat.split("\n"):
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) >= 3:
            files_changed += 1
            try:
                lines_added += int(parts[0]) if parts[0] != "-" else 0
                lines_removed += int(parts[1]) if parts[1] != "-" else 0
            except ValueError:
                pass

    return {
        "files_changed": files_changed,
        "lines_added": lines_added,
        "lines_removed": lines_removed,
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def build_categories(commits):
    """Group commits by category, returning {category: [commit, ...]}."""
    cats = {}
    for c in commits:
        cats.setdefault(c["category"], []).append(c)
    return cats


def main():
    parser = argparse.ArgumentParser(
        description="Collect commit data as structured JSON for changelog generation."
    )
    parser.add_argument("current_ref", help="Current version ref (tag or branch)")
    parser.add_argument("previous_ref", help="Previous version ref (tag or branch)")
    args = parser.parse_args()

    repo_root = get_repo_root()

    current = resolve_ref(args.current_ref, repo_root, allow_head_fallback=True)
    previous = resolve_ref(args.previous_ref, repo_root)

    print(
        f"Collecting commits {previous}..{current} in {repo_root}",
        file=sys.stderr,
    )

    commits = collect_commits(previous, current, repo_root)
    stats = aggregate_stats(previous, current, repo_root)

    output = {
        "version": args.current_ref,
        "previous_version": args.previous_ref,
        "date": date.today().isoformat(),
        "summary_stats": {
            "total_commits": len(commits),
            **stats,
        },
        "commits": commits,
        "categories": build_categories(commits),
    }

    json.dump(output, sys.stdout, indent=2)
    print()  # trailing newline


if __name__ == "__main__":
    main()
