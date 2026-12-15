"""Publish only selected source files, after scanning and archive readback."""
import datetime
import hashlib
import io
import os
from pathlib import Path
import re
import tarfile
import tempfile

NAME = 'eventrelay-go'
ROOT = Path(__file__).resolve().parents[1]
REQUIRED = set("""README.md LICENSE Makefile .env.example .gitignore .dockerignore
docker-compose.yml .github/workflows/ci.yml scripts/package.sh scripts/package.py
Dockerfile .env.integration.example go.mod go.sum migrations/001_init.sql docker-compose.demo.yml docker-compose.shared.yml""".split())
ALLOWED = {"cmd": {".go"}, "internal": {".go", ".css", ".js", ".html"}}
ALLOWED.update({"scripts": {".sh", ".php", ".py"}, "docs": {".md", ".png", ".yaml"}})
SECRET = re.compile(rb"-----BEGIN (?:RSA |EC |OPENSSH |ENCRYPTED )?PRIVATE KEY-----|"
                    rb"(?:sk_live_|sk_test_|whsec_|github_pat_|ghp_|sk-)[a-zA-Z0-9_-]{24,}|"
                    rb"AKIA[A-Z0-9]{16}|eyJ[\w-]{15,}\.[\w-]{15,}\.[\w-]{15,}")


def selected(path):
    name = path.as_posix()
    if name in REQUIRED:
        return True
    if any(s.startswith((".env", "._")) or s in {
        ".git", "node_modules", "vendor", "backups", "dist", ".idea", ".vscode", "__pycache__"
    } for s in path.parts):
        return False
    if path.parts[0] == "storage" or path.parts[:2] == ("bootstrap", "cache"):
        return path.name == ".gitignore"
    return path.suffix in ALLOWED.get(path.parts[0], ())


def credentials():
    for file in ROOT.glob(".env*"):
        if file.name in REQUIRED or not file.is_file() or file.is_symlink():
            continue
        for line in file.read_text().splitlines():
            key, sep, raw = line.partition("=")
            value = raw.strip().strip("\"'")
            if sep and re.search("PASSWORD|SECRET|TOKEN|KEY|CLIENT_ID|DSN", key) and len(value) >= 8:
                if value in {
                    "replace-with-demo-secret", "replace-with-stripe-secret", "replace-with-admin-token",
                    "replace-with-audit-fingerprint-secret", "replace-with-eventrelay-database-password",
                    "replace-with-the-shared-redis-password", "replace-with-application-password",
                    "replace-with-shared-redis-password",
                }:
                    continue
                yield value.encode()
                if value.startswith("base64:") and len(value) > 7:
                    yield value[7:].encode()


def main():
    data = {}
    secrets = set(credentials())
    for directory, children, files in os.walk(ROOT, followlinks=False):
        relative = Path(directory).relative_to(ROOT)
        if relative == Path("."):
            roots = set(ALLOWED) | {Path(x).parts[0] for x in REQUIRED} | {"storage"}
            children[:] = [d for d in children if d in roots]
        for file in files:
            path = relative / file
            source = ROOT / path
            if not selected(path) or source.is_symlink() or not source.is_file():
                continue
            body = source.read_bytes()
            if SECRET.search(body) or any(s in body for s in secrets):
                raise SystemExit(f"Possible credential in {path}. Value withheld.")
            data[path.as_posix()] = body
    missing = REQUIRED - data.keys()
    if missing:
        raise SystemExit(f"Missing required files: {sorted(missing)}")
    out = Path(os.environ.get("OUTPUT_DIR", ROOT / "dist"))
    out.mkdir(parents=True, exist_ok=True)
    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    final = out / f"{NAME}-public-{stamp}.tar.gz"
    with tempfile.TemporaryDirectory(dir=out) as stage:
        package = Path(stage) / final.name
        with tarfile.open(package, "w:gz") as archive:
            for name, body in sorted(data.items()):
                info = tarfile.TarInfo(f"{NAME}/{name}")
                info.size = len(body)
                info.mode = 0o755 if name == "artisan" or name.endswith(".sh") else 0o644
                archive.addfile(info, io.BytesIO(body))
        with tarfile.open(package, "r:gz") as archive:
            if archive.getnames() != [f"{NAME}/{n}" for n in sorted(data)]:
                raise SystemExit("Inventory mismatch")
            for entry in archive:
                path = Path(entry.name).relative_to(NAME)
                if not entry.isfile() or not selected(path) or archive.extractfile(entry).read() != data[str(path)]:
                    raise SystemExit(f"Unsafe or changed file: {path}")
        checksum = hashlib.sha256(package.read_bytes()).hexdigest()
        package.replace(final)
        final.with_name(final.name + ".sha256").write_text(f"{checksum}  {final.name}\n")
    print(f"PASS scan and readback · {len(data)} files · {checksum} · {final}")


if __name__ == "__main__":
    main()
