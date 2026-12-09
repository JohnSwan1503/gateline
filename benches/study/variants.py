#!/usr/bin/env python3
"""Build one tree several ways, by `--cfg` switches, and run the workloads bench of each
alternately.

    benches/study/variants.py [--runs N] [--features F] name[=cfg,cfg] ... [-- words]
    benches/study/variants.py --runs 5 base@/tmp/base plain off=x_no_attempt -- "=enter" 16/4
    benches/study/variants.py --runs 7 --features tokio,tower baselines=gateline_baselines \
        -- crate acquire

For breaking a difference down by switching parts off: put the part behind `cfg!(not(x_...))`
for the length of the measurement, name the switch in `Cargo.toml`'s `check-cfg`, and compare
the variants. A variant builds this tree, or the one named after `@`, with a `--cfg` for each
switch, in a target directory of its own under `target/variants`. The executables are run
round the variants in order, as `ab.py` runs trees, and each row gives the median over runs
with the least and the most.
"""
import json, os, platform, re, statistics, subprocess, sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

FEATURES = "tokio"

def build(tree, name, cfgs):
    env = dict(os.environ)
    # RUSTFLAGS replaces the flags .cargo/config.toml sets, so say them again.
    flags = ["-C target-feature=+lse"] if platform.machine() in ("aarch64", "arm64") else []
    env["RUSTFLAGS"] = " ".join(flags + [f"--cfg {cfg}" for cfg in cfgs])
    env["CARGO_TARGET_DIR"] = os.path.join(ROOT, "target", "variants", name)
    out = subprocess.run(["cargo", "bench", "--bench", "workloads", "--features", FEATURES, "--no-run",
                          "--message-format=json"], cwd=tree, env=env, capture_output=True, text=True)
    if out.returncode != 0:
        sys.exit(f"{name}: build failed\n{out.stderr[-3000:]}")
    exe = None
    for line in out.stdout.splitlines():
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if (message.get("reason") == "compiler-artifact"
                and message.get("target", {}).get("name") == "workloads" and message.get("executable")):
            exe = message["executable"]
    if not exe:
        sys.exit(f"{name}: no executable")
    return exe

def main():
    args, rest = sys.argv[1:], []
    if "--" in args:
        at = args.index("--")
        args, rest = args[:at], args[at + 1:]
    global FEATURES
    runs = 3
    while args and args[0] in ("--runs", "--features"):
        if args[0] == "--runs":
            runs = int(args[1])
        else:
            FEATURES = args[1]
        args = args[2:]
    if not args:
        sys.exit(__doc__)
    variants = []
    for spec in args:
        name, _, cfgs = spec.partition("=")
        name, _, tree = name.partition("@")
        variants.append((name, tree or ROOT, build(tree or ROOT, name, [c for c in cfgs.split(",") if c])))
    rows, order = {}, []
    for run in range(runs):
        for name, tree, exe in variants:
            out = subprocess.run([exe] + rest + ["--bench"], cwd=tree, capture_output=True, text=True)
            if out.returncode != 0:
                sys.exit(f"{name}: run failed\n{out.stderr[-2000:]}")
            for line in out.stdout.splitlines():
                m = re.match(r"^(.{30}) +(\d+) +(\d+) +([\d.]+) +([\d.]+) +([\d.]+)", line)
                if not m:
                    continue
                key = f"{m.group(1).strip()} {m.group(2)}/{m.group(3)}"
                if key not in rows:
                    rows[key] = {}; order.append(key)
                rows[key].setdefault(name, []).append(float(m.group(4)))
        print(f"run {run + 1}/{runs} done", file=sys.stderr, flush=True)
    names = [name for name, _, _ in variants]
    width = max(len(key) for key in order) + 2
    print(f"{'row':<{width}}" + "".join(f"{name:>24}" for name in names))
    for key in order:
        line = f"{key:<{width}}"
        for name in names:
            v = rows[key].get(name, [])
            line += f"{f'{statistics.median(v):.0f} ({min(v):.0f}-{max(v):.0f})':>24}" if v else f"{'-':>24}"
        print(line)

if __name__ == "__main__":
    main()
