"""Run documentation examples with the CLI, Python package and Go SDK built in binding CI."""

import re
import socket
import subprocess
import sys
import tempfile
import textwrap
import time
from contextlib import contextmanager
from pathlib import Path

root = Path(__file__).resolve().parents[1]
cli = root / "target/debug/xconn"


def examples(page, language, title):
    markdown = (root / "docs" / page).read_text()
    pattern = rf'^( *)```{language} title="{re.escape(title)}"\n(.*?)^\1```$'
    return [textwrap.dedent(code) for _, code in re.findall(pattern, markdown, re.MULTILINE | re.DOTALL)]


@contextmanager
def router(directory):
    with subprocess.Popen([cli, "serve"], cwd=directory) as process:
        try:
            for _ in range(100):
                if process.poll() is not None:
                    raise RuntimeError("Router failed to start")
                try:
                    with socket.create_connection(("127.0.0.1", 8080), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.05)
            else:
                raise TimeoutError("Router did not start")
            yield
        finally:
            process.terminate()


with tempfile.TemporaryDirectory() as directory:
    work = Path(directory)
    for page, name in [
        ("configuration.md", "local"),
        ("event-history.md", "history"),
        ("permissions.md", "permissions"),
        ("services.md", "target"),
    ]:
        (config,) = examples(page, "yaml", f"{name}.yaml")
        path = work / f"{name}.yaml"
        path.write_text(config)
        subprocess.run([cli, "validate", "-c", path], check=True)

    subprocess.run([cli, "init", "router"], cwd=work, check=True)
    (upload,) = examples("byte-streams.md", "go", "upload/main.go")
    source = work / "upload.go"
    source.write_text(upload)
    subprocess.run(["go", "build", "-o", work / "upload", source], cwd=root / "bindings/go", check=True)
    (work / "report.txt").write_bytes(b"hello")
    with router(work):
        subprocess.run([work / "upload"], cwd=work, check=True, timeout=15)
    (received,) = work.glob("received-*")
    assert received.read_bytes() == b"hello"

    # Substitute a disposable key pair for the Cryptosign placeholders.
    keys = subprocess.check_output([cli, "keygen"], text=True).splitlines()
    public, private = (line.split()[-1] for line in keys)
    config_path = work / "xconn/xconn.yaml"
    listeners = config_path.read_text().split("realms:")[0]
    for method, user in [("ticket", "alice"), ("wampcra", "bob"), ("cryptosign", "carol")]:
        page = f"authentication/{method}.md"
        (realm,) = examples(page, "yaml", "xconn/xconn.yaml")
        config_path.write_text(listeners + realm.replace("<public key>", public))
        asynchronous, blocking = examples(page, "python", f"{method}.py")
        with router(work):
            for program in (asynchronous, blocking):
                script = work / f"{method}.py"
                script.write_text(program.replace("<private key>", private))
                output = subprocess.check_output([sys.executable, script], text=True, timeout=10)
                assert output.strip() == f"Logged in as {user}", output
