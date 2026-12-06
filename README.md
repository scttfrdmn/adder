# adder

Cloud bursting for Python — AWS parallel map.

`adder` is a drop-in replacement for `ProcessPoolExecutor` that runs your workloads
on AWS ECS Fargate workers. It also provides a joblib backend, making scikit-learn
and other parallel libraries transparently burst to the cloud.

## Installation

```bash
pip install adder
```

Also requires [`burst-core`](https://burst-core.dev/install) in your PATH:

```bash
curl -fsSL https://burst-core.dev/install | sh
```

## Quick start

### One-line cloud map

```python
import adder

# Runs fn on each item using 50 cloud workers
results = adder.map(items, fn, workers=50)
```

### Drop-in for ProcessPoolExecutor

```python
from adder import CloudExecutor

with CloudExecutor(workers=50) as executor:
    results = list(executor.map(fn, items))
```

### scikit-learn / joblib

```python
from joblib import parallel_backend
import adder  # registers 'adder' backend

with parallel_backend('adder', workers=50, cpu=4):
    grid_search = GridSearchCV(model, param_grid, n_jobs=-1)
    grid_search.fit(X, y)
```

## Setup

```bash
adder setup
```

This provisions the required AWS resources (S3 bucket, ECS cluster, IAM roles, ECR repository)
in your account. Takes about 30 seconds. Idempotent — safe to run multiple times.

The AWS identity that runs `adder.map()` also needs `ecs:ListTasks` and `ecs:DescribeTasks`:
adder uses them to notice a worker whose ECS task stopped without finishing and fail its
chunk. Without them it warns once and waits on the workers' status files (and `timeout`).

## API

### `adder.map()`

```python
adder.map(
    items,          # Iterable of inputs
    fn,             # Function to apply to each item
    workers=10,     # Number of parallel ECS workers
    cpu=2,          # Whole vCPUs per worker: 1, 2, 4, 8 or 16
    memory="4GB",   # Memory per worker
    backend="fargate",  # "fargate" or "ec2"
    spot=False,     # Use Fargate Spot (~70% cheaper, may be interrupted)
    max_cost=None,  # Refuse to start if the estimated cost per hour exceeds this USD amount
    cost_alert=None, # Warn if the estimated cost per hour exceeds this USD amount
    timeout=None,   # Maximum seconds to wait
    region=None,    # AWS region (default: ~/.burst/config.json)
    arch="amd64",   # Worker CPU architecture: "amd64" or "arm64" (Graviton)
)
```

Options you leave out come from `~/.burst/config.json` (`default_workers`, `default_cpu`,
`default_memory_gb`, `backend`, `spot`, `max_cost_per_job`, `cost_alert_threshold`), and
otherwise default to the values shown. If the Fargate vCPU quota fits fewer workers than
you ask for, adder warns and uses fewer; if it fits none, it raises `BurstQuotaError`.

### `adder.map_tolerant()`

Same options as `map()`, but returns `(results, errors)` instead of raising
`BurstPartialError`: `results[i]` is `None` where item `i` failed, and `errors[i]` is
`None` where it succeeded.

```python
results, errors = adder.map_tolerant(items, fn, workers=50)
```

### Detached sessions

For long-running jobs where you want the process to be able to exit:

```python
import adder

# Start a detached session
session = adder.session(workers=100)
session_id = session.submit(items, fn)
# Process can exit — workers continue running

# Later (or in a different process):
session = adder.attach(session_id)
status = session.status()
print(f"{status.tasks_complete}/{status.tasks_total} tasks complete")
results = session.collect()  # Blocks until done
session.cleanup()
```

`adder.session()` takes the same options as `map()` (`workers`, `cpu`, `memory`,
`backend`, `spot`, `region`, `arch`, `max_cost`, `cost_alert`; unset ones come from
`~/.burst/config.json`) plus `timeout`, the default for `collect()`. `submit()` builds
or reuses the image, writes the tasks, launches the workers and returns. `status()`
counts the tasks whose workers have written `done` or `failed`; a task is one chunk of
the input, one per worker. `collect()` marks the session complete and `cleanup()`
deletes its S3 objects and deregisters its task definition.

### Pool

Share options across several map operations:

```python
from adder import Pool

pool = Pool(workers=20, cpu=4)
results1 = pool.map(items1, fn1)
results2 = pool.map(items2, fn2)
pool.shutdown()
```

`Pool` takes `workers`, `cpu`, `memory`, `backend`, `spot`, `region` and `arch`. It reads
the config and looks up the worker image once; each `pool.map()` still runs its own
session with new ECS workers, as `adder.map()` does. Workers aren't kept between calls.

## Error handling

```python
from adder import BurstPartialError, BurstCostLimitError

try:
    results = adder.map(items, fn, workers=50, max_cost=5.00)
except BurstPartialError as e:
    print(f"{e.failed_count} of {len(items)} items failed")
    # e.results and e.errors have one entry per item, in input order:
    # e.results[i] is None where item i failed, e.errors[i] is None where it succeeded.
    # A worker that fails fails its whole chunk, so each item in that chunk gets its error.
except BurstCostLimitError as e:
    print(f"Cost limit ${e.limit:.2f} exceeded")
```

## Cost

adder prints estimated and actual cost for every run, to stderr, in the format every
burst library uses. A Progress line is printed each time another task finishes:

```
🚀 Starting burst cluster with 50 workers
💰 Estimated cost: ~$2.80/hour
📊 Processing 1000 items with 50 workers
📦 Created 50 chunks (avg 20 items per chunk)
🚀 Submitting tasks...
✓ Submitted 50 tasks
⏳ Progress: 0/50 tasks (2.0s elapsed)
⏳ Progress: 35/50 tasks (12.3s elapsed)
⏳ Progress: 50/50 tasks (18.4s elapsed)

✓ Completed in 18.4s
💰 Actual cost: $0.14
```

## Worker image

The first run in an environment builds a worker image with `burst-core image build`
and pushes it to ECR; later runs reuse it. The image has your Python version and
every installed package, each installed from where you installed it:

- from PyPI (or another index): the same version, from PyPI
- from git (`pip install git+https://...`): the same commit; the image gets `git`
- from a local directory (`pip install -e .` or `pip install ./path`): a copy of
  the directory, without `.git`, virtualenvs, caches, `build/` and `dist/`
- from a wheel or sdist file: a copy of that file

The image tag is a hash of the Python version, architecture (`arch`), the package
list and the content of any copied directory or file, so changing any of them
builds a new image. A source the image build can't reach (a deleted directory, an
`ssh://` or `file://` git URL) is installed from PyPI instead, with a warning.

## Requirements

- Python 3.10+
- AWS credentials configured (`aws configure`)
- `burst-core` 0.4.2 or later in PATH
- Docker (for the first run — builds your environment image)

## License

Apache-2.0
