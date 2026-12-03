from __future__ import annotations

import fnmatch
import io
import os
import stat
from datetime import datetime, timezone

from .base import Adapter, ExtractResult


class SftpAdapter(Adapter):
    """Copy new files byte-for-byte from an SFTP server into the landing Volume.

    Secrets under the connection name: host, username, and one of password / private_key (PEM).
    Optional: port (default 22).

    Files land flat under landing.path with their original names, so a re-run skips files that
    are already there (idempotent) and Auto Loader never sees a duplicate path. Files are copied
    to a hidden .part name first so Auto Loader never reads a half-written file.
    Decryption (e.g. PGP) is a separate step if a source needs it; always keep the raw file.
    """

    def extract(self, since: str | None, batch_id: str) -> ExtractResult:
        import paramiko  # optional dependency: pip install lacoe-ingest[sftp]

        ext = self.cfg.extract
        assert ext.connection and ext.remote_path
        host = self.secrets.get(ext.connection, "host")
        port = int(self.secrets.get(ext.connection, "port", "22"))
        username = self.secrets.get(ext.connection, "username")
        password = self.secrets.get(ext.connection, "password", "") or None
        private_key = self.secrets.get(ext.connection, "private_key", "") or None

        since_epoch = datetime.fromisoformat(since).replace(tzinfo=timezone.utc).timestamp() if since else 0.0

        transport = paramiko.Transport((host, port))
        try:
            pkey = paramiko.RSAKey.from_private_key(io.StringIO(private_key)) if private_key else None
            transport.connect(username=username, password=password, pkey=pkey)
            client = paramiko.SFTPClient.from_transport(transport)
            os.makedirs(self.cfg.landing.path, exist_ok=True)

            copied = 0
            newest = since_epoch
            for entry in client.listdir_attr(ext.remote_path):
                if not stat.S_ISREG(entry.st_mode or 0):
                    continue
                if not fnmatch.fnmatch(entry.filename.lower(), ext.file_glob.lower()):
                    continue
                mtime = float(entry.st_mtime or 0)
                if mtime <= since_epoch:
                    continue
                dest = os.path.join(self.cfg.landing.path, entry.filename)
                if os.path.exists(dest):
                    newest = max(newest, mtime)
                    continue
                part = os.path.join(self.cfg.landing.path, f".{entry.filename}.part")
                with open(part, "wb") as handle:
                    client.getfo(f"{ext.remote_path.rstrip('/')}/{entry.filename}", handle)
                os.replace(part, dest)
                copied += 1
                newest = max(newest, mtime)
        finally:
            transport.close()

        new_watermark = None
        if newest > since_epoch:
            new_watermark = datetime.fromtimestamp(newest, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        return ExtractResult(batch_id=batch_id, files_written=copied, new_watermark=new_watermark)
