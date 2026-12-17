"""Pack M6's model-run logs for publishing, scrubbed (M6 step 7).

    uv run python eval/publish_m6.py            # AWS (read-only): asks STS for the account
    uv run python eval/publish_m6.py --account 123456789012

Every number M6 reports from a model run is scored from these files: the
certificate readings (`eval/certificates.py --run sonnet-image|sonnet-document`)
from the readings and the logs of each call, and the trace and hold
questions (`eval/trace_questions.py score --run m6`) from each session's log,
the canaries included. Step 5's one manual hold session is in it too. The
rest reproduces from the seed (the backfill, its answer key, the
certificates themselves), so only what a model wrote is published. Scrubbed
as M4's and M5's are (`publish_sessions.scrub`): the account ID becomes
`123456789012` and the gateway's ID `xxxxxxxxxx`; nothing else is edited.

Out: `out-m6/release/crestline-m6-logs.tar.gz`, its paths relative to
`out-m6/`, so `tar -xzf crestline-m6-logs.tar.gz -C out-m6` puts each file
where the scores read it.
"""

import argparse
from pathlib import Path

import boto3

import publish_sessions

OUT = Path("out-m6")
TARGET = OUT / "release" / "crestline-m6-logs.tar.gz"


def files(out: Path = OUT) -> list[Path]:
    certificates = out / "certificates"
    sessions = out / "agent" / "sessions"
    return sorted(
        list((certificates / "extracted").rglob("*.json"))
        + list((certificates / "logs").glob("*.jsonl"))
        + list((sessions / "trace").rglob("*.jsonl"))
        + list((sessions / "manual").glob("*.jsonl"))
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--account", help="the account ID to replace (default: STS)")
    args = parser.parse_args()
    account = args.account or boto3.client("sts").get_caller_identity()["Account"]
    count, size = publish_sessions.pack(account, files(), root=OUT, target=TARGET)
    print(f"{count} files, {size / 1e6:.1f} MB: {TARGET}")


if __name__ == "__main__":
    main()
