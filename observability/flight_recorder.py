"""
Flight recorder: uploads job artifacts (logs, metadata, workspace) to S3.
Returns a pre-signed URL valid for 24 hours for post-mortem access.
"""
import json, io, tarfile, asyncio
from datetime import datetime, timezone
from typing import Optional


class FlightRecorder:
    def __init__(self, s3_client, bucket: str):
        self.s3_client = s3_client
        self.bucket = bucket

    async def record(
        self,
        job_id: str,
        user_id: str,
        stdout_lines: list[str],
        stderr_lines: list[str],
        exit_code: int,
        started_at: Optional[datetime],
        completed_at: Optional[datetime],
        resource_limits: dict,
        workspace_path: Optional[str] = None,
    ) -> str:
        """Upload flight artifacts to S3. Returns pre-signed URL for metadata.json."""
        prefix = f"flights/{job_id}"

        metadata = {
            "job_id": job_id,
            "user_id": user_id,
            "exit_code": exit_code,
            "started_at": started_at.isoformat() if started_at else None,
            "completed_at": completed_at.isoformat() if completed_at else None,
            "duration_seconds": (
                (completed_at - started_at).total_seconds()
                if started_at and completed_at else None
            ),
            "resource_limits": resource_limits,
            "stdout_lines": len(stdout_lines),
            "stderr_lines": len(stderr_lines),
        }

        loop = asyncio.get_event_loop()

        # Upload stdout.log
        await loop.run_in_executor(None, lambda: self.s3_client.put_object(
            Bucket=self.bucket,
            Key=f"{prefix}/stdout.log",
            Body="\n".join(stdout_lines).encode(),
            ContentType="text/plain",
        ))

        # Upload stderr.log
        await loop.run_in_executor(None, lambda: self.s3_client.put_object(
            Bucket=self.bucket,
            Key=f"{prefix}/stderr.log",
            Body="\n".join(stderr_lines).encode(),
            ContentType="text/plain",
        ))

        # Upload metadata.json
        await loop.run_in_executor(None, lambda: self.s3_client.put_object(
            Bucket=self.bucket,
            Key=f"{prefix}/metadata.json",
            Body=json.dumps(metadata, indent=2).encode(),
            ContentType="application/json",
        ))

        # Upload workspace tarball if path provided
        if workspace_path:
            await self._upload_workspace(prefix, workspace_path)

        # Generate pre-signed URL for metadata.json (24h)
        url = await loop.run_in_executor(None, lambda: self.s3_client.generate_presigned_url(
            "get_object",
            Params={"Bucket": self.bucket, "Key": f"{prefix}/metadata.json"},
            ExpiresIn=86400,
        ))
        return url

    async def _upload_workspace(self, prefix: str, workspace_path: str):
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tar:
            tar.add(workspace_path, arcname="workspace")
        buf.seek(0)
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, lambda: self.s3_client.put_object(
            Bucket=self.bucket,
            Key=f"{prefix}/workspace.tar.gz",
            Body=buf.read(),
            ContentType="application/gzip",
        ))
