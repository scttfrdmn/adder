# Installation

## Requirements

| Requirement | Detail |
| --- | --- |
| Python | 3.10 or later (`requires-python = ">=3.10"`). CI runs the unit tests on 3.11, 3.12 and 3.13. |
| AWS credentials | Any credentials boto3 can find, for example from `aws configure`. |
| `burst-core` CLI | On `PATH`. adder runs `burst-core image build` to build the worker image. |
| Docker | Used by `burst-core image build` the first time an environment runs. |
| AWS resources | Provisioned once by `burst-core setup`, recorded in `~/.burst/config.json`. |
| Default VPC | adder launches workers in the region's default VPC, using all of its subnets and its `default` security group. |

These Python dependencies install with adder: boto3 >= 1.34,
cloudpickle >= 3.0, rich >= 13.0, click >= 8.0 and joblib >= 1.3. There are
no optional runtime extras; the `dev` extra holds the test and lint tools.

## Install adder

!!! note "PyPI name"
    The name `adder` on PyPI belongs to an unrelated project, so
    `pip install adder` installs the wrong package. A PyPI name for this
    project is pending in
    [scttfrdmn/adder#20](https://github.com/scttfrdmn/adder/issues/20).
    Until then, install from GitHub.

=== "pip"

    ```bash
    pip install git+https://github.com/scttfrdmn/adder
    ```

=== "uv"

    ```bash
    uv add git+https://github.com/scttfrdmn/adder
    ```

This installs the `adder` Python package and an `adder` command. Check it
with:

```bash
adder version
```

which prints `adder 0.1.0`, followed by the burst-core version when the
`burst-core` binary is found.

!!! warning "Worker image builds and non-PyPI packages"
    The worker image is built from a snapshot of every distribution installed
    in the local environment, each pinned as `name==version` and installed
    with `pip` inside the image (see
    [Architecture](architecture.md#worker-image)). A distribution that pip
    can't download from PyPI at that exact version makes the image build
    fail. That includes adder itself when it is installed from GitHub: the
    snapshot contains `adder==0.1.0`, and PyPI's unrelated `adder` project
    has no 0.1.0 release.

### From a clone

The repository uses uv:

```bash
git clone https://github.com/scttfrdmn/adder
cd adder
uv sync --dev
uv run pytest tests/unit
```

## burst-core CLI

adder needs the `burst-core` CLI. Install it as described on
[burst-core.dev/installation](https://burst-core.dev/installation/).

The library calls `burst-core` from `PATH`. The `adder` command also accepts
a binary at `~/.burst/bin/burst-core`.

## AWS setup

Provision the AWS resources once per account and region as described on
[burst-core.dev/setup](https://burst-core.dev/setup/).
`adder setup [--region REGION] [--profile PROFILE]` runs `burst-core setup`
with the same flags.

Setup writes `~/.burst/config.json`. Before launching anything, adder checks
that `s3_bucket`, `ecs_cluster`, `ecr_base_uri`, `execution_role_arn` and
`task_role_arn` are set in it, and raises `BurstSetupError` if any is
missing.
