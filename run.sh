#!/usr/bin/env bash
# Build the image, run the pipeline, then run the three scoring queries.
#
# Mirrors what the Otinga scoring system does:
#   1. clones the repo
#   2. builds the Docker image (no internet, base image extension)
#   3. runs `docker run -v <data>:/data -m 2g --cpus=2 <image>`
#   4. inspects /data/output/ (Delta Parquet) and the DQ report
#
# Cross-platform:
#   * macOS / Linux : run directly:  ./run.sh --data /path/to/your/data
#   * Windows       : use Git Bash or WSL2; Docker Desktop must be running.

set -euo pipefail

# Sanity: must run from the repo root (next to Dockerfile + infra/Dockerfile.base)
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
if [ ! -f "$SCRIPT_DIR/Dockerfile" ] || [ ! -f "$SCRIPT_DIR/infra/Dockerfile.base" ]; then
    echo "✗ run.sh must be next to the submission Dockerfile and infra/Dockerfile.base."
    echo "  You appear to be running it from the wrong folder."
    echo "  Expected layout: Dockerfile  infra/Dockerfile.base  pipeline/  config/  run.sh"
    exit 1
fi

# ── Defaults ─────────────────────────────────────────────────────────────
PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"
# By default we keep both input AND output inside the submission folder so
# nothing leaks to the user's home directory. Override with --data <path>
# if you'd rather store data elsewhere.
DATA_ROOT="${DATA_ROOT:-$PROJECT_DIR/data_run}"
IMAGE="${IMAGE:-mphakaj-submission:latest}"
BASE_IMAGE_TAG="${BASE_IMAGE_TAG:-nedbank-de-challenge/base:1.0}"
SKIP_VALIDATE=0
STAGE_NAME=""

usage() {
    cat <<EOF
Usage:  ./run.sh [options]

Where the data goes
  Input  : data_run/input/customers.csv, accounts.csv, transactions.jsonl
           (or a subfolder selected with --stage; see below)
  Output : data_run/output/{bronze,silver,gold}/  +  dq_report.json
  These paths live inside the repo so nothing leaks to your home directory.

How to provide input
  Two ways. Pick one:
    1. Drop the three files directly in data_run/input/ and run ./run.sh
    2. Use --stage <source> to point at a sub-folder or any path on disk;
       the script will copy the three files into data_run/input/ for you.

Options:
  --stage <source>       Copy customers.csv / accounts.csv / transactions.jsonl
                         from <source> into data_run/input/ before running.
                         <source> can be one of:
                           stage1, stage2, stage3   (resolves to
                                                     data_run/input/<stage>/
                                                     if that subfolder exists)
                           /absolute/path/to/dir    (any folder on disk
                                                     containing the 3 files;
                                                     may also have a stream/
                                                     subfolder for Stage 3)
  --data <path>          Where data_run/ lives. Default: ./data_run/ next to
                         this script. The container reads <path>/input/ and
                         writes <path>/output/ inside it.
  --image <tag>          Submission image tag. Default: $IMAGE
  --base-image <tag>     Base image tag. Default: $BASE_IMAGE_TAG
  --skip-validate        Don't run the scoring-query check after the pipeline
  -h, --help             Show this message

Behavior:
  * If the base image isn't built, the script tells you and builds it from
    infra/Dockerfile.base.
  * If the submission image isn't built, the script tells you and builds it
    from this repo's Dockerfile.
  * If anything is already built, it is reused (Docker layer cache).

Examples:
  ./run.sh                                         # uses files already in data_run/input/
  ./run.sh --stage stage1                          # data_run/input/stage1/  -> data_run/input/
  ./run.sh --stage stage2                          # data_run/input/stage2_delta/ -> data_run/input/
  ./run.sh --stage /path/to/your/data              # copy your own data from anywhere on disk
  ./run.sh --stage stage3 --skip-validate          # skip post-run scoring queries
EOF
}

# ── Parse flags ──────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
    case "$1" in
        --stage)
            STAGE_NAME="$2"; shift 2 ;;
        --stage=*)
            STAGE_NAME="${1#*=}"; shift ;;
        --data)
            DATA_ROOT="$2"; shift 2 ;;
        --data=*)
            DATA_ROOT="${1#*=}"; shift ;;
        --image)
            IMAGE="$2"; shift 2 ;;
        --image=*)
            IMAGE="${1#*=}"; shift ;;
        --base-image)
            BASE_IMAGE_TAG="$2"; shift 2 ;;
        --base-image=*)
            BASE_IMAGE_TAG="${1#*=}"; shift ;;
        --skip-validate)
            SKIP_VALIDATE=1; shift ;;
        -h|--help)
            usage; exit 0 ;;
        *)
            echo "Unknown option: $1"; echo; usage; exit 2 ;;
    esac
done

# ── Resolve --stage to a source directory on disk (no copy) ──────────────
# `--stage stage1`            → data_run/input/stage1/
# `--stage stage2`            → data_run/input/stage2_delta/
# `--stage stage3`            → data_run/input/stage3_delta/
# `--stage /any/path`         → that path
# When --stage is given, that folder is mounted as /data/input inside the
# container (read-only). When --stage is NOT given, data_run/input/ is
# mounted (so anyone who drops the three files directly there is fine).
INPUT_DIR=""
STREAM_DIR=""

resolve_stage_dir() {
    case "$1" in
        stage1)              echo "$DATA_ROOT/input/stage1" ;;
        stage2|stage2_delta) echo "$DATA_ROOT/input/stage2_delta" ;;
        stage3|stage3_delta) echo "$DATA_ROOT/input/stage3_delta" ;;
        *)                   echo "$1" ;;        # treat as filesystem path
    esac
}

if [ -n "$STAGE_NAME" ]; then
    INPUT_DIR="$(resolve_stage_dir "$STAGE_NAME")"

    # Stage 3 quirk: per the spec it's a *delta* on top of Stage 2 — it ships
    # only the stream/ folder. So when --stage stage3 is given we mount
    # Stage 2's batch files as /data/input and Stage 3's stream/ folder
    # as /data/stream.
    case "$STAGE_NAME" in
        stage3|stage3_delta)
            STAGE3_DIR="$INPUT_DIR"
            INPUT_DIR="$DATA_ROOT/input/stage2_delta"
            if [ ! -d "$INPUT_DIR" ]; then
                echo "✗ Stage 3 needs Stage 2's batch files at:"
                echo "    $INPUT_DIR"
                echo "  Place stage2_delta/{customers.csv,accounts.csv,transactions.jsonl}"
                echo "  in that folder and rerun. Stage 3 only ships the stream/ folder;"
                echo "  the batch data is the Stage 2 dataset."
                exit 1
            fi
            if [ -d "$STAGE3_DIR/stream" ]; then
                STREAM_DIR="$STAGE3_DIR/stream"
            else
                echo "✗ Stage 3 stream files not found at:"
                echo "    $STAGE3_DIR/stream/"
                exit 1
            fi
            ;;
        *)
            if [ ! -d "$INPUT_DIR" ]; then
                echo "✗ Cannot find stage source: $INPUT_DIR"
                echo
                if [[ "$STAGE_NAME" =~ ^stage[12] ]]; then
                    echo "  Expected the folder $INPUT_DIR to exist."
                    echo "  Options:"
                    echo "    a) Place a folder of the three files under that path and rerun"
                    echo "       ./run.sh --stage $STAGE_NAME"
                    echo "    b) Drop the three files directly in data_run/input/ and run"
                    echo "       ./run.sh   (no --stage needed)"
                    echo "    c) Point --stage at any folder on disk:"
                    echo "       ./run.sh --stage /path/to/your/data"
                else
                    echo "  '$STAGE_NAME' is not a known stage (stage1/stage2/stage3)"
                    echo "  and is not an existing directory."
                fi
                exit 1
            fi
            # If the source has a stream/ subfolder (custom stage3-style),
            # mount that too.
            [ -d "$INPUT_DIR/stream" ] && STREAM_DIR="$INPUT_DIR/stream"
            ;;
    esac
else
    INPUT_DIR="$DATA_ROOT/input"
    [ -d "$DATA_ROOT/stream" ] && STREAM_DIR="$DATA_ROOT/stream"
fi

# Resolve to absolute path so docker -v gets a real host path
DATA_ROOT="$(cd "$(dirname "$DATA_ROOT")" 2>/dev/null && pwd)/$(basename "$DATA_ROOT")" \
    || DATA_ROOT="$DATA_ROOT"

echo "============================================================"
echo "Configuration"
echo "============================================================"
echo "  Project dir : $PROJECT_DIR"
echo "  Data root   : $DATA_ROOT"
echo "  Image       : $IMAGE"
echo "  Base image  : $BASE_IMAGE_TAG"
echo

# ── 1. Ensure Docker is reachable ────────────────────────────────────────
echo ">>> Checking Docker daemon..."
if ! docker info > /dev/null 2>&1; then
    echo "    ✗ Docker daemon is not reachable."
    echo "      Start it first (e.g. \`colima start\`) and rerun."
    exit 1
fi
echo "    ✓ Docker daemon reachable."

# ── 2. Base image: build if missing ──────────────────────────────────────
echo
echo ">>> Checking base image $BASE_IMAGE_TAG ..."
if docker image inspect "$BASE_IMAGE_TAG" > /dev/null 2>&1; then
    echo "    ✓ Base image already built. Skipping."
else
    echo "    ✗ Base image NOT built yet. Building from infra/Dockerfile.base ..."
    BASE_DOCKERFILE="$PROJECT_DIR/infra/Dockerfile.base"
    if [ ! -f "$BASE_DOCKERFILE" ]; then
        echo "      Cannot find infra/Dockerfile.base — repo is missing the base Dockerfile."
        exit 1
    fi
    docker build -f "$BASE_DOCKERFILE" -t "$BASE_IMAGE_TAG" "$PROJECT_DIR/infra"
    echo "    ✓ Base image built."
fi

# ── 3. Submission image: build if missing OR if any source file is newer ─
echo
echo ">>> Checking submission image $IMAGE ..."
need_build=0
if ! docker image inspect "$IMAGE" > /dev/null 2>&1; then
    echo "    ✗ Submission image NOT built yet."
    need_build=1
else
    echo "    ✓ Submission image already built. Rebuilding to pick up any code changes..."
    need_build=1
fi
if [ "$need_build" = "1" ]; then
    cd "$PROJECT_DIR"
    docker build -t "$IMAGE" . | tail -5
    echo "    ✓ Submission image ready."
fi

# ── 4. Validate input data is present at INPUT_DIR ───────────────────────
echo
echo ">>> Checking input data at $INPUT_DIR/ ..."
mkdir -p "$DATA_ROOT/output"
required=(customers.csv accounts.csv transactions.jsonl)
missing=()
for f in "${required[@]}"; do
    [ -f "$INPUT_DIR/$f" ] || missing+=("$f")
done
if [ ${#missing[@]} -gt 0 ]; then
    echo "    ✗ Input files missing in $INPUT_DIR/:"
    for f in "${missing[@]}"; do echo "        - $f"; done
    echo
    echo "      To run the pipeline you have three options:"
    echo
    echo "        1. Drop the three files directly into data_run/input/ and run"
    echo "           ./run.sh   (no --stage needed)."
    echo
    echo "        2. Place a folder of the three files at"
    echo "             $DATA_ROOT/input/<name>/"
    echo "           and reference it by name:"
    echo "             ./run.sh --stage <name>"
    echo "           (built-in names: stage1, stage2, stage3)"
    echo
    echo "        3. Point --stage at any folder on disk:"
    echo "             ./run.sh --stage /path/to/your/data"
    exit 1
fi
echo "    ✓ All three input files present:"
for f in "${required[@]}"; do
    size=$(ls -lh "$INPUT_DIR/$f" | awk '{print $5}')
    printf "        %-25s %s\n" "$f" "$size"
done
[ -n "$STREAM_DIR" ] && {
    n=$(find "$STREAM_DIR" -name '*.jsonl' 2>/dev/null | wc -l | tr -d ' ')
    echo "    + stream/ has $n micro-batch file(s)"
}

# ── 5. Clear previous output ─────────────────────────────────────────────
echo
echo ">>> Clearing previous output at $DATA_ROOT/output/ ..."
rm -rf "$DATA_ROOT/output"
mkdir -p "$DATA_ROOT/output"
echo "    ✓ Cleared."

# ── 6. Run the pipeline with the exact challenge invocation ──────────────
# Two volume mounts so the source data stays where it is:
#   - INPUT_DIR  → /data/input   (read-only; either data_run/input or a stage subfolder)
#   - output    → /data/output  (read-write; always under DATA_ROOT)
# Plus optional /data/stream for Stage 3 micro-batches and /data/config for
# runtime config overrides.
DOCKER_MOUNTS=(
    -v "$INPUT_DIR:/data/input:ro"
    -v "$DATA_ROOT/output:/data/output"
)
[ -n "$STREAM_DIR" ] && DOCKER_MOUNTS+=( -v "$STREAM_DIR:/data/stream:ro" )
[ -d "$DATA_ROOT/config" ] && DOCKER_MOUNTS+=( -v "$DATA_ROOT/config:/data/config:ro" )

echo
echo "============================================================"
echo "RUNNING $IMAGE"
echo "  /data/input  ← $INPUT_DIR  (read-only)"
echo "  /data/output → $DATA_ROOT/output"
[ -n "$STREAM_DIR" ] && echo "  /data/stream ← $STREAM_DIR  (read-only)"
echo "  -m 2g  --cpus=2  --network=none"
echo "============================================================"
START=$(date +%s)
docker run --rm \
    "${DOCKER_MOUNTS[@]}" \
    -m 2g --cpus="2" \
    --network=none \
    "$IMAGE"
ELAPSED=$(($(date +%s) - START))
echo
echo "    ✓ Pipeline completed in ${ELAPSED}s."

# ── 7. Show output structure + Delta metadata ────────────────────────────
echo
echo "============================================================"
echo "OUTPUT @ $DATA_ROOT/output/"
echo "============================================================"
for layer in bronze silver gold; do
    if [ -d "$DATA_ROOT/output/$layer" ]; then
        echo "$layer:"
        ls -1 "$DATA_ROOT/output/$layer/" | sed 's/^/  /'
    fi
done
echo
echo "Delta metadata check:"
all_ok=1
for layer in bronze silver gold; do
    for tbl in "$DATA_ROOT/output/$layer"/*/; do
        if [ -d "${tbl}_delta_log" ]; then
            echo "  ✓ ${tbl}_delta_log"
        else
            echo "  ✗ MISSING _delta_log in $tbl"
            all_ok=0
        fi
    done
done
[ "$all_ok" -eq 1 ] || exit 1

# ── 8. Run the three scoring queries against Gold output ─────────────────
if [ "$SKIP_VALIDATE" = "1" ]; then
    echo
    echo "Skipping scoring-query check (--skip-validate)."
    exit 0
fi

echo
echo "============================================================"
echo "SCORING QUERIES"
echo "============================================================"

# pyarrow only ships wheels for Python 3.9–3.13 today, so we explicitly
# pick the highest such interpreter we can find. Python 3.14 forces a
# source build and fails. The override env var $PYTHON wins if set.
pick_validator_python() {
    if [ -n "${PYTHON:-}" ] && [ -x "$PYTHON" ]; then
        echo "$PYTHON"; return
    fi
    for candidate in python3.13 python3.12 python3.11 python3.10 python3.9; do
        if command -v "$candidate" >/dev/null 2>&1; then
            echo "$(command -v "$candidate")"; return
        fi
    done
    # Last resort: plain `python3`, but only if it's < 3.14
    if command -v python3 >/dev/null 2>&1; then
        ver=$(python3 -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")' 2>/dev/null)
        major=${ver%.*}; minor=${ver#*.}
        if [ "$major" = "3" ] && [ "$minor" -lt 14 ]; then
            echo "$(command -v python3)"; return
        fi
    fi
    echo ""
}

PYTHON_BIN="$(pick_validator_python)"
if [ -z "$PYTHON_BIN" ]; then
    echo "    No Python 3.9–3.13 found on PATH (Python 3.14 doesn't have pyarrow wheels yet)."
    echo "    Skipping scoring-query check. Output is still at $DATA_ROOT/output/."
    echo "    To run the check manually:  PYTHON=/path/to/python3.12 ./run.sh"
    exit 0
fi

VENV="$PROJECT_DIR/.run_validate_venv"
# Recreate the venv if it was built with a different (now-broken) Python
if [ -x "$VENV/bin/python" ]; then
    venv_ver=$("$VENV/bin/python" -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")' 2>/dev/null)
    target_ver=$("$PYTHON_BIN" -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")' 2>/dev/null)
    if [ "$venv_ver" != "$target_ver" ]; then
        echo ">>> Existing venv uses Python $venv_ver, validator wants $target_ver — rebuilding."
        rm -rf "$VENV"
    fi
fi

if [ ! -x "$VENV/bin/python" ]; then
    echo ">>> Creating throwaway venv with $PYTHON_BIN ..."
    "$PYTHON_BIN" -m venv "$VENV" > /dev/null
    # Don't pin pyarrow — let deltalake pull whatever version has wheels
    # for this Python. Newer Pythons (3.13) need pyarrow >= 18; older ones
    # are happy with 14. The validator only does read-side work, so any
    # pyarrow that satisfies deltalake is fine.
    if ! "$VENV/bin/pip" install --quiet --disable-pip-version-check \
            "deltalake>=0.15" "pandas>=2.0" "pyarrow"; then
        echo "    ✗ Failed to install validator dependencies."
        echo "      Output is still at $DATA_ROOT/output/ — run your own scoring queries."
        rm -rf "$VENV"
        exit 0
    fi
    echo "    ✓ Validator venv ready (Python $("$VENV/bin/python" -c 'import sys; print(sys.version.split()[0])'))."
fi

"$VENV/bin/python" - <<EOF
from pathlib import Path
import json
from deltalake import DeltaTable

gold = Path("$DATA_ROOT/output/gold")

fact = DeltaTable(str(gold / "fact_transactions")).to_pandas()
da = DeltaTable(str(gold / "dim_accounts")).to_pandas()
dc = DeltaTable(str(gold / "dim_customers")).to_pandas()

print("Q1: Transaction Volume by Type")
print(fact.groupby("transaction_type").size().to_string())

print("\nQ2: Zero Unlinked Accounts")
unlinked = (~da["customer_id"].isin(set(dc["customer_id"]))).sum()
print(f"  unlinked = {unlinked}    {'PASS' if unlinked == 0 else 'FAIL'}")

print("\nQ3: Province Distribution")
joined = da.merge(dc[['customer_id','province']], on='customer_id')
print(joined.groupby("province")["account_id"].nunique().to_string())

print("\nSchema:")
print(f"  fact_transactions {len(fact.columns)} cols  {'PASS' if len(fact.columns) == 15 else 'FAIL'}")
print(f"  dim_accounts      {len(da.columns)} cols  {'PASS' if len(da.columns) == 11 else 'FAIL'}")
print(f"  dim_customers     {len(dc.columns)} cols  {'PASS' if len(dc.columns) == 9 else 'FAIL'}")

report = Path("$DATA_ROOT/output/dq_report.json")
if report.exists():
    r = json.loads(report.read_text())
    print(f"\nDQ report: stage={r['stage']}  issues={len(r['dq_issues'])}")
    for issue in r["dq_issues"]:
        print(f"  {issue['issue_code']:18s} {issue['records_affected']:>10,}  {issue['handling_action']}")
EOF

echo
echo "============================================================"
echo "Done. Pipeline finished in ${ELAPSED}s."
echo "Output:    $DATA_ROOT/output/"
echo "DQ report: $DATA_ROOT/output/dq_report.json"
echo "============================================================"
