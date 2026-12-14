"""Generate synthetic archive layouts using the producer's own signing code."""

from pathlib import Path
import sys

sys.path.insert(0, sys.argv[1])
import security

output = Path("dist/signed")
layout = sys.argv[2]
files = security.payload(output, security.PROGRAMS[:3] if layout == "legacy3" else security.PROGRAMS)
for file in files:
    file.parent.mkdir(parents=True, exist_ok=True)
    with file.open("xb") as stream:
        stream.write(b"synthetic archive fixture " + str(file).encode())
if layout == "v2":
    files.append(output / "layout")
    files[-1].write_text(security.LAYOUT)
security.sign(files, output / "SHA256SUMS", Path(sys.argv[3]), Path(sys.argv[4]))
