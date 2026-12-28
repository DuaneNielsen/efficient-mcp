"""Split the workspace by test binary so each runner only links its own tests."""
import json
import os
import subprocess
import sys


def targets(packages, shard, count):
    if not 1 <= shard <= count:
        raise ValueError("invalid shard number")
    # Cargo's --workspace --test NAME selects every package with that target.
    names = set()
    for package in packages:
        for target in package["targets"]:
            if not target["test"]:
                continue
            kind, = target["kind"]
            if kind == "test":
                names.add(target["name"])
            elif kind not in ("lib", "bin"):
                raise ValueError(f"unhandled test target: {target['name']} ({kind})")
    args = ["--lib", "--bins"] if shard == 1 else []
    for name in sorted(names)[shard - 1::count]:
        args.extend(["--test", name])
    if not args:
        raise ValueError("empty test shard")
    return args


if __name__ == "__main__":
    metadata = subprocess.check_output(
        ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"]
    )
    selection = targets(json.loads(metadata)["packages"], int(sys.argv[1]), int(sys.argv[2]))
    os.execvp("cargo", ["cargo", "nextest", "run", "--workspace", "--locked",
                        "--profile", "ci", "--test-threads", "6", *selection])
