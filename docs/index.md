# adder

Cloud bursting for Python: a parallel map that runs on AWS ECS Fargate.

adder runs a Python function over a list of inputs on ECS Fargate workers in
your AWS account and returns the results in input order. It does the job of
`concurrent.futures.ProcessPoolExecutor.map` with cloud workers in place of
local processes: `adder.map()` for a single call, `CloudExecutor` for the
`concurrent.futures.Executor` interface, and a joblib backend named `adder`
for scikit-learn and other joblib users. The function and its inputs are
serialized with cloudpickle, the inputs are split into one chunk per worker,
and each worker runs the function over its chunk.

## Install

```bash
pip install git+https://github.com/scttfrdmn/adder
```

adder isn't on PyPI yet, and `pip install adder` installs an unrelated
package. [Installation](installation.md) covers uv, the requirements, and the
burst-core CLI and AWS setup that adder needs.

## Quick example

```python
import adder

def double(x):
    return x * 2

results = adder.map(list(range(100)), double, workers=10)
# [0, 2, 4, ..., 198]
```

`adder.map()` takes the items first and the function second, the reverse of
the built-in `map()`. It blocks until every worker has finished. The
[Quickstart](quickstart.md) goes further: cost output, partial failures, the
executor, the joblib backend and detached sessions.

## How it fits

adder is the Python client of [burst-core](https://burst-core.dev/). The
`burst-core` CLI provisions the shared AWS resources (S3 bucket, ECS cluster,
IAM roles, ECR repository) and builds the worker image. adder writes tasks to
S3, launches workers on ECS Fargate in your AWS account, and reads their
results back from S3, using the S3 key schema and session manifest that every
burst library shares. [Architecture](architecture.md) has the details.

Part of the [burst family](https://burst-core.dev/).
