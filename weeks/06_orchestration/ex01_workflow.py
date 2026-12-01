"""Exercise: a tiny workflow runner. Run:  pytest tests/test_w06_orchestration.py

A workflow is a dict {task_name: [names it depends on]}.
"""

# The real task graph for this repo.
PIPELINE = {
    "ingest": [],
    "transform": ["ingest"],
    "quality": ["transform"],
    "aggregate": ["quality"],
}


def topological_order(deps):
    """Return task names so every task appears after all of its dependencies.

    Raise ValueError if the graph has a cycle or depends on an unknown task.
    """
    results = []
    while len(results) != len(deps):
        task_tracker = len(results)
        for task in deps:
            if task not in results and all(d in results for d in deps[task]):
                results.append(task)
        if task_tracker == len(results):
            raise ValueError("Graph has a cycle or an unknown task")
    return results


def run_with_retries(fn, retries):
    """Call fn(). If it raises, call it again, up to `retries` extra times.

    Return True if any attempt succeeds, False if all attempts fail.
    """
    for attempt in range(retries + 1):
        try:
            fn()
            return True
        except Exception:
            pass
    return False


def run_workflow(tasks, deps, retries=0):
    """Run tasks (dict name -> callable) in dependency order.

    Return {name: "success" | "failed" | "skipped"}.
    A task is "skipped" (never called) if any dependency did not succeed.
    """
    status = {}
    for task in topological_order(deps):
        deps_ok = all(status[d] == "success" for d in deps[task])

        if deps_ok:
            ok = run_with_retries(tasks[task], retries)
            status[task] = "success" if ok else "failed"
        else:
            status[task] = "skipped"
    return status

