# Quickstart

This walk-through assumes adder is [installed](installation.md), `burst-core`
is on `PATH`, Docker is running, and `burst-core setup` (or `adder setup`) has
written `~/.burst/config.json`.

## Map a function

```python
import adder

def double(x):
    return x * 2

items = list(range(100))
results = adder.map(items, double, workers=10)

assert results == [x * 2 for x in items]
```

The arguments are items first, function second. `adder.map()`:

1. Builds the worker image the first time the local environment is seen.
   Later runs with the same installed packages reuse it. The build installs
   every local package from PyPI; see
   [Worker image](architecture.md#worker-image) for what that rules out.
2. Splits `items` into `min(workers, len(items))` chunks of nearly equal size
   and uploads each chunk, with the function, to S3.
3. Launches one ECS Fargate task per chunk.
4. Polls S3 every 2 seconds until every chunk has reported `done` or
   `failed`, then downloads the results and returns them in input order.

The function can be a lambda, a closure or a function defined in a notebook;
cloudpickle serializes it. The worker image contains only the packages
installed locally and the worker entrypoint, so any module the function
imports must be one of those installed packages.

## Size the workers

```python
results = adder.map(
    items,
    double,
    workers=50,
    cpu=4,
    memory="8GB",
    timeout=1800,
)
```

`cpu` is vCPUs per worker and `memory` is a string such as `"8GB"` or
`"512MB"`; MB values are rounded down to whole GB, with a minimum of 1 GB.
Set `timeout` (seconds): a chunk counts as finished only when its worker
writes `done` or `failed`, so without a timeout `map()` waits indefinitely
for a worker that never starts or is stopped before it writes either.
[API reference](api.md) lists every option.

## Cost output

adder prints progress and cost lines to stderr. For 100 items on 10 workers at
the defaults (2 vCPU, 4 GB), with a run that takes 60 seconds, the output is
(each line starts with an emoji in the terminal, left out here):

```text
Starting burst cluster with 10 workers
Estimated cost: ~$0.99/hour
Processing 100 items with 10 workers
Created 10 chunks (avg 10 items per chunk)
Submitting tasks...
Submitted 10 tasks
Completed in 60.0s
Actual cost: $0.02
```

Between "Submitted" and "Completed", a progress bar labelled
"Collecting results" counts finished chunks.

Both figures are estimates from fixed rates in `adder/cost.py`:
`workers * (cpu * 0.04048 + memory_gb * 0.004445)` USD per hour. The rates
don't change with region, Spot or `arch`. "Actual cost" is that hourly rate
times the wall-clock time from session start to the end of collection, not a
figure from AWS billing.

`max_cost` and `cost_alert` are compared with the estimated hourly rate
before any worker launches:

```python
from adder import BurstCostLimitError

try:
    results = adder.map(items, double, workers=50, max_cost=5.00)
except BurstCostLimitError as e:
    print(f"Cost limit ${e.limit:.2f} exceeded (estimated ${e.estimated_cost:.2f}/hour)")
```

`cost_alert` prints a warning instead of raising.

## Handle partial failures

A worker runs the function over its chunk item by item. The first exception
fails the whole chunk: the worker writes the traceback to S3 and marks the
chunk `failed`. When any chunk fails, `adder.map()` raises
`BurstPartialError`:

```python
import adder
from adder import BurstPartialError

def parse(s):
    return int(s)

try:
    results = adder.map(["1", "2", "x", "4"], parse, workers=10)
except BurstPartialError as e:
    print(e)          # 1 of 4 tasks failed
    print(e.results)  # [1, 2, None, 4]
    print(e.errors[2])  # traceback ending in ValueError
```

Here there are fewer items than workers, so each chunk holds one item and the
lists line up with the input. `e.results` and `e.errors` always line up with
each other: a successful chunk contributes one entry per item (the result in
`results`, `None` in `errors`), and a failed chunk contributes a single entry
(`None` in `results`, the traceback in `errors`), not one per item. When
chunks hold more than one item, the lists are shorter than the input and
entries after a failed chunk no longer match input positions. For per-item
results, catch exceptions inside the function and return them as values, or
use at least as many workers as items.

When `map()` raises, it skips its cleanup step, so the session's task files
stay in S3. `adder session list` and `adder session cleanup SESSION_ID`
(which call burst-core) find and remove them.

`adder.map_tolerant()` takes the same arguments, never raises
`BurstPartialError`, and returns both lists:

```python
results, errors = adder.map_tolerant(["1", "2", "x", "4"], parse, workers=10)
# results == [1, 2, None, 4]; errors[2] holds the traceback
```

The lists have the same layout as `e.results` and `e.errors` above.
`map_tolerant()` still raises `BurstCostLimitError`, `BurstTimeoutError` and
`BurstSetupError`.

## Use the executor interface

`CloudExecutor` implements `concurrent.futures.Executor`:

```python
from adder import CloudExecutor

with CloudExecutor(workers=50) as executor:
    results = list(executor.map(double, items))
```

It differs from `ProcessPoolExecutor` in a few ways: `map()` runs the whole
batch before it returns the iterator, `chunksize` is ignored, and each
`submit()` call runs as its own session with one worker.

## Use the joblib backend

`import adder` registers a joblib backend named `adder`. Options passed to
`parallel_backend` go to the backend:

```python
from joblib import parallel_backend
from sklearn.model_selection import GridSearchCV
import adder  # registers the 'adder' backend

with parallel_backend("adder", workers=50, cpu=4):
    grid_search = GridSearchCV(model, param_grid, n_jobs=-1)
    grid_search.fit(X, y)
```

`n_jobs=-1` resolves to `workers`. Each batch joblib dispatches becomes one
`CloudExecutor.submit()` call, so each batch is a separate session with one
Fargate task.

## Reuse settings with a pool

```python
from adder import Pool

pool = Pool(workers=20, cpu=4)
results1 = pool.map(items1, fn1)
results2 = pool.map(items2, fn2)
pool.shutdown()
```

A `Pool` loads the config and resolves the worker image once, on the first
`map()`, and reuses them. Each `map()` call still launches a new set of ECS
tasks; workers aren't kept running between calls.

## Detached sessions

A detached session starts the workers and returns a session ID, so the
calling process can exit while the workers run. Start one with
`submit_detached`:

```python
from adder.config import load
from adder.session import submit_detached

session_id = submit_detached(items, double, load(), workers=20)
print(session_id)  # for example py-20261206-1a2b3c4d
```

Reattach later, from the same process or another one:

```python
import adder

session = adder.attach(session_id)
results = session.collect(timeout=3600)
session.cleanup()
```

`collect()` blocks until every chunk reports `done` or `failed`, then returns
results the same way `map()` does (`collect(tolerant=True)` returns
`(results, errors)`). `cleanup()` deletes every S3 object under the session,
including the manifest.

!!! note
    `adder.session()` returns a `DetachedSession` with an empty session ID,
    and `DetachedSession` has no `submit()` method, so start detached
    sessions with `submit_detached`. `session.status()` reads the session
    manifest, which adder writes once at submission and doesn't update, so
    its task counts stay at their initial values.
