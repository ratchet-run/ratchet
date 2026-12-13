"""Partition selected Actions jobs without changing the planner's public matrices."""

import json
import shlex


def partitions(groups, plugin="surefire", omit=()):
    """Opt expensive tests into dedicated jobs. The remainder keeps Maven discovery."""
    excludes = ["**/*$*", *omit]
    for name, patterns in groups.items():
        yield name, [f"-D{plugin}.includes=" + ",".join(patterns)]
        excludes.extend(patterns)
    yield "remaining", [f"-D{plugin}.excludes=" + ",".join(excludes)]


def managed_parts(coverage):
    # Keep both conformance reports together. The remaining WildFly job also
    # runs the upstream store tests that contribute aggregate coverage.
    groups = {"core": ("core", "resource"), "contracts": ("tck", "batch")}
    patterns = {name: [f"run/ratchet/testsuite/{package}/**/{pattern}.java"
                       for package in packages for pattern in ("IT*", "*IT", "*ITCase")]
                for name, packages in groups.items()}
    return partitions(patterns, "failsafe", () if coverage else ("run/ratchet/store/**",))


def consumer_parts(lane):
    # The Oracle timings on #785 put most of the cost in transactions, schema
    # setup and API contracts. Only the remainder runs the packaged ITs.
    groups = {
        "transactions": ("TransactionalCheckpointTest", "TransactionalJobTest", "SqlTransactionsTest"),
        "schema": ("SqlSchemaLifecycleTest", "SqlPrerequisitesTest", "SqlLifecycleTest"),
    }
    if lane == "micronaut_consumer":
        groups["transactions"] += ("TransactionalJobRollbackTest", "MicronautOverridesTest")
        groups["contracts"] = ("SqlApiContractTest", "SqlStoreContractTest")
    else:
        groups["contracts"] = ("SqlApiContractTest", "SqlStoreContractTest", "CallerPrincipalBridgeTest",
                               "CheckpointTransactionTest", "CircuitBreakerBeanTest")
    patterns = {name: [f"**/{test}.java" for test in tests] for name, tests in groups.items()}
    for name, args in partitions(patterns):
        yield name, args if name == "remaining" else [*args, "-DskipITs=true"]


def parts(lane, row):
    if lane == "integration":
        yield from managed_parts(row["coverage"])
    elif lane in ("spring_consumer", "micronaut_consumer") and row["store"] in ("mysql", "sqlserver", "oracle"):
        yield from consumer_parts(lane)
    elif lane == "spring_native":
        yield "aot", []
        yield "native", []
    elif lane == "quarkus_jvm" and row["db"] in ("mysql", "sqlserver", "oracle"):
        # Quarkus deployment tests use Surefire. Keep upstream Failsafe
        # executions with the rest of the reactor.
        for name, args in partitions({"extension": ["run/ratchet/quarkus/it/**/*Test.java"]}):
            yield name, args if name == "remaining" else [*args, "-DskipITs=true"]
    else:
        yield "all", []


def unit_groups(scope, modules, active, stores):
    if scope == "none":
        return []
    selected = set(active if scope == "all" else modules.split(","))
    rows = []
    for name, dbs in (("mysql", ("mysql", "postgresql")), ("oracle", ("oracle", "mongodb")),
                      ("sqlserver", ("sqlserver",))):
        group = selected.intersection(stores[db] for db in dbs)
        if group:
            rows.append(dict(part=name, scope="modules", modules=",".join(sorted(group))))
            selected -= group
    if selected:
        rows.append(dict(part="other", scope="modules", modules=",".join(sorted(selected))))
    return rows


def expand(plan, graph, stores, event):
    for prefix, profiles in (("unit", set()), ("ee11", {"jakarta-ee11-verify"})):
        scope, modules = plan[prefix + "_scope"], plan[prefix + "_modules"]
        rows = [dict(part="all", scope=scope, modules=modules)]
        if event in ("pull_request", "merge_group"):
            rows = unit_groups(scope, modules, graph.active_modules(profiles), stores)
        plan[prefix + "_groups"] = json.dumps(rows)

    if event != "pull_request":
        return
    for lane in ("integration", "spring_consumer", "micronaut_consumer", "spring_native", "quarkus_jvm"):
        rows = json.loads(plan[lane])
        plan[lane] = json.dumps([dict(row, part=name, options=shlex.join(args))
                                 for row in rows for name, args in parts(lane, row)])
