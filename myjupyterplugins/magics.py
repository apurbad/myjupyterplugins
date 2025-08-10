"""Collection of IPython cell magics for remote job execution.

These magics are intentionally lightweight examples that illustrate how a
notebook can submit work to remote services such as AWS EMR, Athena or
Redshift.  Each magic accepts a set of command line style arguments and
uses the body of the cell as the code or query to execute.

All magics optionally take a ``--var`` argument.  When supplied the magic
stores the resulting S3 dataset path in the provided Python variable in
the user's notebook namespace.
"""
from __future__ import annotations

import argparse
import shlex
import time
from typing import Any, Dict

import requests
import boto3
from IPython.core.magic import Magics, magics_class, cell_magic


@magics_class
class RemoteMagics(Magics):
    """Magics for interacting with remote data processing services."""

    def _store_result(self, var: str | None, value: Any) -> Any:
        """Store *value* in the user's namespace if ``var`` is provided."""
        if var:
            self.shell.user_ns[var] = value
        return value

    # ------------------------------------------------------------------
    @cell_magic
    def depcheck(self, line: str, cell: str) -> Any:
        """Poll an HTTP endpoint until it reports a desired value.

        Parameters
        ----------
        --url : str
            Endpoint that returns JSON.
        --expected : str
            Desired value for the given key.
        --key : str, default "status"
            Key within the JSON response to check.  Dotted notation is
            supported for nested objects.
        --interval : float, default 5.0
            Seconds between polls.
        --timeout : float, default 300.0
            Abort if the condition is not met within this many seconds.
        --var : str
            Name of the variable that should receive the resulting value.
        """
        parser = argparse.ArgumentParser(prog="%%depcheck", add_help=False)
        parser.add_argument("--url", required=True)
        parser.add_argument("--expected", required=True)
        parser.add_argument("--key", default="status")
        parser.add_argument("--interval", type=float, default=5.0)
        parser.add_argument("--timeout", type=float, default=300.0)
        parser.add_argument("--var")
        args = parser.parse_args(shlex.split(line))

        end = time.time() + args.timeout
        while time.time() < end:
            resp = requests.get(args.url)
            resp.raise_for_status()
            data: Dict[str, Any] = resp.json()
            value: Any = data
            for part in args.key.split("."):
                if isinstance(value, dict):
                    value = value.get(part)
                else:
                    value = None
                    break
            if value == args.expected:
                return self._store_result(args.var, value)
            time.sleep(args.interval)
        raise TimeoutError(f"depcheck timeout waiting for {args.expected!r}")

    # ------------------------------------------------------------------
    @cell_magic
    def emrpy(self, line: str, cell: str) -> Any:
        """Submit a PySpark step to an EMR cluster."""
        parser = argparse.ArgumentParser(prog="%%emrpy", add_help=False)
        parser.add_argument("--cluster-id", required=True)
        parser.add_argument("--s3-output", required=True)
        parser.add_argument("--region")
        parser.add_argument("--name", default="EMR PySpark Step")
        parser.add_argument("--var")
        args = parser.parse_args(shlex.split(line))

        client = boto3.client("emr", region_name=args.region)
        step = {
            "Name": args.name,
            "ActionOnFailure": "CONTINUE",
            "HadoopJarStep": {
                "Jar": "command-runner.jar",
                "Args": ["spark-submit", "-e", cell],
            },
        }
        client.add_job_flow_steps(JobFlowId=args.cluster_id, Steps=[step])
        return self._store_result(args.var, args.s3_output)

    # ------------------------------------------------------------------
    @cell_magic
    def emrscala(self, line: str, cell: str) -> Any:
        """Submit a Scala Spark script to an EMR cluster."""
        parser = argparse.ArgumentParser(prog="%%emrscala", add_help=False)
        parser.add_argument("--cluster-id", required=True)
        parser.add_argument("--s3-output", required=True)
        parser.add_argument("--region")
        parser.add_argument("--name", default="EMR Scala Step")
        parser.add_argument("--class-name", default="Main")
        parser.add_argument("--var")
        args = parser.parse_args(shlex.split(line))

        client = boto3.client("emr", region_name=args.region)
        step = {
            "Name": args.name,
            "ActionOnFailure": "CONTINUE",
            "HadoopJarStep": {
                "Jar": "command-runner.jar",
                "Args": ["spark-submit", "--class", args.class_name, "-e", cell],
            },
        }
        client.add_job_flow_steps(JobFlowId=args.cluster_id, Steps=[step])
        return self._store_result(args.var, args.s3_output)

    # ------------------------------------------------------------------
    @cell_magic
    def emrr(self, line: str, cell: str) -> Any:
        """Submit an R Spark step to an EMR cluster."""
        parser = argparse.ArgumentParser(prog="%%emrr", add_help=False)
        parser.add_argument("--cluster-id", required=True)
        parser.add_argument("--s3-output", required=True)
        parser.add_argument("--region")
        parser.add_argument("--name", default="EMR R Step")
        parser.add_argument("--var")
        args = parser.parse_args(shlex.split(line))

        client = boto3.client("emr", region_name=args.region)
        step = {
            "Name": args.name,
            "ActionOnFailure": "CONTINUE",
            "HadoopJarStep": {
                "Jar": "command-runner.jar",
                "Args": ["spark-submit", "--r", "-e", cell],
            },
        }
        client.add_job_flow_steps(JobFlowId=args.cluster_id, Steps=[step])
        return self._store_result(args.var, args.s3_output)

    # ------------------------------------------------------------------
    @cell_magic
    def athena(self, line: str, cell: str) -> Any:
        """Execute an Athena query."""
        parser = argparse.ArgumentParser(prog="%%athena", add_help=False)
        parser.add_argument("--database", required=True)
        parser.add_argument("--s3-output", required=True)
        parser.add_argument("--region")
        parser.add_argument("--var")
        args = parser.parse_args(shlex.split(line))

        client = boto3.client("athena", region_name=args.region)
        response = client.start_query_execution(
            QueryString=cell,
            QueryExecutionContext={"Database": args.database},
            ResultConfiguration={"OutputLocation": args.s3_output},
        )
        query_id = response["QueryExecutionId"]
        dataset = f"{args.s3_output.rstrip('/')}/{query_id}.parquet"
        return self._store_result(args.var, dataset)

    # ------------------------------------------------------------------
    @cell_magic
    def redshift(self, line: str, cell: str) -> Any:
        """Execute a Redshift query using the Data API."""
        parser = argparse.ArgumentParser(prog="%%redshift", add_help=False)
        parser.add_argument("--cluster-id", required=True)
        parser.add_argument("--database", required=True)
        parser.add_argument("--db-user", required=True)
        parser.add_argument("--s3-output", required=True)
        parser.add_argument("--region")
        parser.add_argument("--var")
        args = parser.parse_args(shlex.split(line))

        client = boto3.client("redshift-data", region_name=args.region)
        client.execute_statement(
            ClusterIdentifier=args.cluster_id,
            Database=args.database,
            DbUser=args.db_user,
            Sql=cell,
        )
        return self._store_result(args.var, args.s3_output)


def load_ipython_extension(ipython: Any) -> None:
    """Register the magics when the extension is loaded."""
    ipython.register_magics(RemoteMagics)
