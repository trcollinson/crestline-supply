"""M6's published logs: what goes in, named so they unpack where the scores read them."""

import tarfile

import publish_m6
import publish_sessions


def test_the_archive_holds_readings_calls_and_sessions_scrubbed(tmp_path):
    out = tmp_path / "out-m6"
    readings = out / "certificates" / "extracted" / "sonnet-image" / "pinyon-metals"
    readings.mkdir(parents=True)
    (readings / "PO071948_certs.json").write_text('{"heat_number": "26H1153"}')
    logs = out / "certificates" / "logs"
    logs.mkdir()
    (logs / "20261210T200000Z-sonnet-image.jsonl").write_text("{}\n")
    inbound = out / "certificates" / "inbound" / "pinyon-metals"
    inbound.mkdir(parents=True)
    (inbound / "PO071948_certs.pdf").write_text("%PDF")  # reproduces from the seed
    trace = out / "agent" / "sessions" / "trace" / "m6"
    trace.mkdir(parents=True)
    (trace / "s.jsonl").write_text('{"arn": "arn:aws:sts::444455556666:x"}\n')
    manual = out / "agent" / "sessions" / "manual"
    manual.mkdir(parents=True)
    (manual / "m.jsonl").write_text("{}\n")

    target = tmp_path / "release.tar.gz"
    publish_sessions.pack(
        "444455556666", publish_m6.files(out), root=out, target=target
    )

    with tarfile.open(target) as tar:
        names = sorted(tar.getnames())
        session = tar.extractfile("agent/sessions/trace/m6/s.jsonl").read()
    assert names == [
        "agent/sessions/manual/m.jsonl",
        "agent/sessions/trace/m6/s.jsonl",
        "certificates/extracted/sonnet-image/pinyon-metals/PO071948_certs.json",
        "certificates/logs/20261210T200000Z-sonnet-image.jsonl",
    ]
    assert b"444455556666" not in session and b"123456789012" in session
