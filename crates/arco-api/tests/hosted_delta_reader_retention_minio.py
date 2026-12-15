"""Run the R2 reader-retention router case through the S3 adapter on loopback MinIO."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import os
import select
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import URLError
from urllib.request import HTTPSHandler, ProxyHandler, build_opener
from uuid import uuid4


HOST = "0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"
USER = "arco-retention-fixture"
PASSWORD = "arco-retention-fixture-password"
TEST = "worker_pull_freezes_the_exact_managed_delta_snapshot_on_r2_profile_minio"


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def run(test_executable):
    executable = str(Path(test_executable).resolve())
    inventory = subprocess.run(
        [executable, "--list", "--exact", TEST], check=True, capture_output=True, text=True,
    )
    if f"{TEST}: test" not in inventory.stdout.splitlines():
        raise ValueError(f"{executable} does not contain {TEST}")
    env = {"PATH": os.environ["PATH"], "AWS_CONFIG_FILE": os.devnull,
           "AWS_SHARED_CREDENTIALS_FILE": os.devnull, "AWS_EC2_METADATA_DISABLED": "true",
           "AWS_ACCESS_KEY_ID": USER, "AWS_SECRET_ACCESS_KEY": PASSWORD, "AWS_REGION": "auto"}
    bucket = f"arco-snapshot-retention-{uuid4().hex}"
    with tempfile.TemporaryDirectory(prefix="arco-reader-retention-") as temporary:
        root = Path(temporary)
        cert, key = root / "public.crt", root / "private.key"
        openssl = root / "openssl.cnf"
        openssl.write_text(
            "[req]\ndistinguished_name=dn\nx509_extensions=san\nprompt=no\n[dn]\n"
            f"CN={HOST}\n[san]\nsubjectAltName=DNS:{HOST},IP:127.0.0.1\n"
        )
        subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-config", str(openssl), "-keyout", str(key), "-out", str(cert)],
            check=True, capture_output=True,
        )
        address = ("127.0.0.1", free_port())
        console = ("127.0.0.1", 0)
        endpoint = f"https://{address[0]}:{address[1]}"

        class Tunnel(BaseHTTPRequestHandler):
            def log_request(self, code="-", size="-"):
                if code != 200:
                    super().log_request(code, size)

            def do_CONNECT(self):
                if self.path != f"{HOST}:443":
                    self.send_error(403)
                    return
                with socket.create_connection(address, timeout=10) as upstream:
                    upstream.settimeout(None)
                    self.send_response(200)
                    self.end_headers()
                    try:
                        while ready := select.select([self.connection, upstream], [], [], 30)[0]:
                            for source in ready:
                                chunk = source.recv(65536)
                                if not chunk:
                                    return
                                (upstream if source is self.connection else self.connection).sendall(chunk)
                    except (BrokenPipeError, ConnectionResetError):
                        return

        with ThreadingHTTPServer(("127.0.0.1", 0), Tunnel) as proxy, (root / "minio.log").open("w+") as log:
            threading.Thread(target=proxy.serve_forever, daemon=True).start()
            with subprocess.Popen(
                ["minio", "server", "--address", f"{address[0]}:{address[1]}",
                 "--console-address", f"{console[0]}:{console[1]}",
                 "--certs-dir", str(root), str(root / "data")],
                env={"PATH": env["PATH"], "MINIO_ROOT_USER": USER, "MINIO_ROOT_PASSWORD": PASSWORD,
                     "MINIO_UPDATE": "off", "MINIO_BROWSER": "off", "MINIO_SITE_REGION": "auto"},
                stdout=log, stderr=subprocess.STDOUT,
            ) as minio:
                try:
                    context = ssl.create_default_context(cafile=str(cert))
                    opener = build_opener(ProxyHandler({}), HTTPSHandler(context=context))
                    for _ in range(100):
                        if minio.poll() is not None:
                            break
                        try:
                            with opener.open(f"{endpoint}/minio/health/ready", timeout=0.5):
                                break
                        except (OSError, URLError):
                            time.sleep(0.05)
                    else:
                        raise RuntimeError("loopback MinIO readiness timed out")
                    if minio.poll() is not None:
                        log.seek(0)
                        raise RuntimeError(log.read())
                    subprocess.run(
                        ["aws", "--endpoint-url", endpoint, "--ca-bundle", str(cert), "--no-cli-pager",
                         "s3api", "create-bucket", "--bucket", bucket,
                         "--create-bucket-configuration", "LocationConstraint=auto"],
                        env=env, check=True, timeout=20,
                    )
                    subprocess.run(
                        [executable, "--ignored", "--exact", TEST],
                        env=dict(env, AWS_ENDPOINT=f"https://{HOST}",
                                 AWS_PROXY_URL=f"http://127.0.0.1:{proxy.server_port}",
                                 AWS_PROXY_CA_CERTIFICATE=cert.read_text(),
                                 ARCO_SNAPSHOT_RETENTION_MINIO_BUCKET=f"s3://{bucket}"),
                        check=True, timeout=120,
                    )
                finally:
                    if minio.poll() is None:
                        minio.terminate()
                    minio.wait(timeout=10)
                    proxy.shutdown()


if __name__ == "__main__":
    run(sys.argv[1])
