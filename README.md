# My Jupyter Plugins

This repository contains a small Python package that exposes a collection
of IPython cell magics for executing code against remote services such as
Amazon EMR, Athena and Redshift.  The goal is to allow a notebook running
locally to orchestrate data processing tasks in external environments.

## Installation

```bash
pip install -e .
```

## Usage

Load the extension in a notebook:

```python
%load_ext myjupyterplugins
```

Example invocations:

```python
%%depcheck --url https://example.com/status --expected READY --var status
```

```python
%%emrpy --cluster-id j-123456 --s3-output s3://bucket/output --var ds
spark.range(10).write.parquet(ds)
```

Each magic accepts additional parameters specific to the target service
and stores the resulting S3 dataset path in the variable specified by
``--var``.

These magics are lightweight examples and require ``boto3`` along with
valid AWS credentials to interact with the cloud services.
