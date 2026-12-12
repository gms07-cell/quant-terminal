"""Explicit local stop requests; recorded collector state is never fabricated."""
from pathlib import Path


def request_stop(study):
    study = Path(study)
    marker = study / "STOP"
    if marker.is_symlink() or (marker.exists() and not marker.is_file()):
        raise ValueError("Unsafe weather collector stop marker")
    try:
        with marker.open("x", encoding="utf-8") as output:
            output.write("Explicit stop requested through the Quant Terminal CLI.\n")
    except FileExistsError:
        # A repeated request must preserve the first request and every status file.
        if marker.is_symlink() or not marker.is_file():
            raise ValueError("Unsafe weather collector stop marker")
    return {"status": "stop_requested", "study_path": str(study),
            "message": "The collector must acknowledge this request in its recorded status.",
            "no_orders": True}
