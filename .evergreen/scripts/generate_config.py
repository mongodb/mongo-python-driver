# Note: See CONTRIBUTING.md for how to update/run this file.
from __future__ import annotations

import sys
from itertools import product
from typing import TYPE_CHECKING

from generate_config_utils import (
    ALL_PYTHONS,
    ALL_VERSIONS,
    BATCHTIME_DAY,
    BATCHTIME_WEEK,
    C_EXTS,
    CPYTHONS,
    DEFAULT_HOST,
    HOSTS,
    MAX_PYTHON,
    MAX_VERSION,
    MIN_MAX_PYTHON,
    MIN_PYTHON,
    MIN_VERSION,
    OTHER_HOSTS,
    SYNCS,
    TOPOLOGIES,
    create_variant,
    get_assume_role,
    get_s3_put,
    get_standard_auth_ssl,
    get_subprocess_exec,
    get_task_name,
    get_variant_name,
    get_versions_from,
    handle_c_ext,
    write_functions_to_file,
    write_tasks_to_file,
    write_variants_to_file,
    zip_cycle,
)
from shrub.v3.evg_command import (
    FunctionCall,
    archive_targz_pack,
    attach_results,
    attach_xunit_results,
    ec2_assume_role,
    expansions_update,
    git_get_project,
)
from shrub.v3.evg_task import EvgTask, EvgTaskDependency, EvgTaskRef

# Re-exported so the writer scans and the tests discover the per-suite
# family creators alongside this module's own creators.
from task_suite_families import (  # noqa: F401
    create_standard_tasks,
    create_test_compression_tasks,
    create_test_disable_test_commands_tasks,
    create_test_doctest_tasks,
    create_test_encryption_pyopenssl_tasks,
    create_test_encryption_tasks,
    create_test_gevent_tasks,
    create_test_load_balancer_tasks,
    create_test_no_c_ext_tasks,
    create_test_pyopenssl_tasks,
    create_test_stable_api_tasks,
    create_test_storage_inmemory_tasks,
)
from utils import PERF_PYTHON_VERSION

if TYPE_CHECKING:
    from shrub.v3.evg_build_variant import BuildVariant

##############
# Variants
##############


def create_ocsp_variants() -> list[BuildVariant]:
    variants = []
    # OCSP tests on default host with all servers v4.4+.
    # MongoDB servers on Windows and MacOS do not staple OCSP responses and only support RSA.
    # Only test with MongoDB 4.4 and latest.
    # The stapled OCSP tasks (tagged "pr") run in the rhel8 variant on every PR
    # so cryptography-backend regressions, like the min-deps ML-KEM breakage in
    # PYTHON-6032, are caught before merge instead of on the next weekly batch run.
    for host_name in ["rhel8", "win64", "macos"]:
        host = HOSTS[host_name]
        if host == DEFAULT_HOST:
            tasks = [".ocsp"]
        else:
            tasks = [".ocsp-rsa !.ocsp-staple .latest", ".ocsp-rsa !.ocsp-staple .4.4"]
        variant = create_variant(
            tasks,
            get_variant_name("OCSP", host),
            host=host,
            batchtime=BATCHTIME_WEEK,
        )
        variants.append(variant)
    return variants


def create_server_version_variants() -> list[BuildVariant]:
    variants = []
    for version in ALL_VERSIONS:
        display_name = get_variant_name("* MongoDB", version=version)
        # Each version-boundary variant selects only the pr tasks pinned to its version.
        if version in SERVER_VERSION_PR_PYTHONS:
            tasks = [".server-version !.pr", f".server-version .{version}"]
        else:
            tasks = [".server-version !.pr"]
        variant = create_variant(
            tasks,
            display_name,
            version=version,
            host=DEFAULT_HOST,
            tags=["coverage_tag"],
        )
        variants.append(variant)
    return variants


def create_standard_nonlinux_variants() -> list[BuildVariant]:
    variants = []
    base_display_name = "* Test"

    # The platform tags restrict the cells: macOS arm64 starts at 6.0, and
    # win32 has no free-threaded CPython.
    for host_name in ("macos", "macos-arm64", "win64", "win32"):
        host = HOSTS[host_name]
        display_name = get_variant_name(base_display_name, host)
        tasks = [f".test-standard .{host_name}"]
        expansions = dict()
        if host_name == "win32":
            # IS_WIN32 makes setup-uv-python.sh use the 32-bit toolchain.
            expansions["IS_WIN32"] = "1"
        elif host_name == "win64":
            tasks.append(".test-no-orchestration")
        tags = ["standard-non-linux"]
        variants.append(
            create_variant(tasks, display_name, host=host, tags=tags, expansions=expansions)
        )

    return variants


def create_encryption_variants() -> list[BuildVariant]:
    variants = []
    tags = ["encryption_tag"]
    batchtime = BATCHTIME_DAY

    # Each variant picks its distro group(s).
    for host in ["rhel8", "macos", "win64"]:
        tasks = [f".test-encryption .{host}"]
        if host == "rhel8":
            tasks.append(".test-encryption-pyopenssl .rhel8")
        display_name = get_variant_name("Encryption", host)
        variants.append(
            create_variant(tasks, display_name, host=host, batchtime=batchtime, tags=tags)
        )
    return variants


def create_load_balancer_variants():
    return [
        create_variant(
            [".test-load-balancer"],
            "Load Balancer",
            host=DEFAULT_HOST,
            batchtime=BATCHTIME_DAY,
        )
    ]


def create_compression_variants():
    # Compression tests - the tasks carry their compressor.
    return [
        create_variant(
            [".test-compression"],
            get_variant_name("Compression", DEFAULT_HOST),
        )
    ]


def create_enterprise_auth_variants():
    variants = []
    for host in ["rhel8", "macos", "win64"]:
        expansions = dict(TEST_NAME="enterprise_auth", AUTH="auth")
        display_name = get_variant_name("Auth Enterprise", host)
        tasks = [".test-standard-auth .auth !.free-threaded"]
        # https://jira.mongodb.org/browse/PYTHON-5586
        if host == "macos":
            tasks = [".test-standard-auth .auth !.free-threaded"]
        if host == "win64":
            # https://jira.mongodb.org/browse/PYTHON-5704
            tasks = [".test-standard-auth .auth !.free-threaded"]
        variant = create_variant(tasks, display_name, host=host, expansions=expansions)
        variants.append(variant)
    return variants


def create_pyopenssl_variants():
    variants = []
    for host in ["rhel8", "macos", "win64"]:
        display_name = get_variant_name("PyOpenSSL", host)
        variants.append(
            create_variant(
                [f".test-pyopenssl .{host}"],
                display_name,
                host=host,
                batchtime=BATCHTIME_DAY,
            )
        )

    return variants


def create_storage_engine_variants():
    host = DEFAULT_HOST
    return [
        create_variant(
            [".test-storage-inmemory"],
            get_variant_name("Storage InMemory", host),
            host=host,
        )
    ]


def create_stable_api_variants():
    host = DEFAULT_HOST
    return [
        create_variant(
            [".test-stable-api"],
            get_variant_name("Stable API", host),
            host=host,
            tags=["versionedApi_tag"],
        )
    ]


def create_green_framework_variants():
    host = DEFAULT_HOST
    return [
        create_variant(
            [".test-gevent"],
            get_variant_name("Green Gevent", host),
            host=host,
        )
    ]


def create_no_c_ext_variants():
    host = DEFAULT_HOST
    return [
        create_variant(
            [".test-no-c-ext"],
            get_variant_name("No C Ext", host),
            host=host,
        )
    ]


def create_disable_test_commands_variants():
    host = DEFAULT_HOST
    return [
        create_variant(
            [".test-disable-test-commands"],
            get_variant_name("Disable test commands", host),
            host=host,
        )
    ]


def create_test_numpy_tasks():
    tasks = []
    for python in MIN_MAX_PYTHON:
        for win32 in (False, True):
            tags = ["binary", "vector", f"python-{python}"]
            vars = dict(UV_PYTHON=python)
            name_base = "test-numpy"
            if win32:
                # Only the windows variant selects these; IS_WIN32 selects the 32-bit toolchain.
                tags.append("test-numpy-win32")
                vars["IS_WIN32"] = "1"
                name_base += "-win32"
            else:
                tags.append("test-numpy")
                if python == MIN_MAX_PYTHON[-1]:
                    # PRs run numpy on Linux only.
                    tags.extend(["pr", "rhel8"])
                    vars["COVERAGE"] = "1"
            task_name = get_task_name(name_base, python=python, **vars)
            test_func = FunctionCall(func="test numpy", vars=vars)
            tasks.append(EvgTask(name=task_name, tags=tags, commands=[test_func]))
    return tasks


def create_test_numpy_variants() -> list[BuildVariant]:
    variants = []
    base_display_name = "Test Numpy"

    # The custom win64 display name avoids create_variant's "Win64" redirect;
    # the Intel macOS host is untested.
    for host_name, display_name in (
        ("rhel8", None),
        ("win64", f"{base_display_name} Windows"),
        ("macos-arm64", None),
    ):
        # The pr-pinned numpy task runs on Linux only.
        tasks = [".test-numpy !.rhel8"]
        if host_name == "win64":
            tasks.append(".test-numpy-win32")
        host = HOSTS[host_name]
        tags = ["binary", "vector"]
        if host_name == "rhel8":
            tasks = [".test-numpy"]
            tags.append("pr")
        if display_name is None:
            display_name = get_variant_name(base_display_name, host)  # noqa: PLW2901
        variant = create_variant(tasks, display_name, host=host, tags=tags)
        variants.append(variant)

    return variants


def create_oidc_auth_variants():
    variants = []
    for host_name in ["ubuntu22", "macos", "win64"]:
        if host_name == "ubuntu22":
            tasks = [".auth_oidc_remote"]
        else:
            tasks = ["!.auth_oidc_remote .auth_oidc"]
        host = HOSTS[host_name]
        variants.append(
            create_variant(
                tasks,
                get_variant_name("Auth OIDC", host),
                host=host,
                batchtime=BATCHTIME_DAY,
            )
        )
        # Add a specific local test to run on PRs.
        if host_name == "ubuntu22":
            tasks = ["!.auth_oidc_remote .auth_oidc"]
            variants.append(
                create_variant(
                    tasks,
                    get_variant_name("Auth OIDC Local", host),
                    tags=["pr"],
                    host=host,
                    batchtime=BATCHTIME_DAY,
                    expansions=dict(COVERAGE="1"),
                )
            )
    return variants


def create_search_index_variants():
    host = DEFAULT_HOST
    return [
        create_variant(
            [".search_index"],
            get_variant_name("Search Index Helpers", host),
            host=host,
        )
    ]


def create_mockupdb_variants():
    host = DEFAULT_HOST
    expansions = dict(TEST_NAME="mockupdb")
    return [
        create_variant(
            [".test-no-orchestration"],
            get_variant_name("MockupDB", host),
            host=host,
            tags=["pr"],
            expansions=expansions,
        )
    ]


def create_doctests_variants():
    host = DEFAULT_HOST
    return [
        create_variant(
            [".test-doctest"],
            get_variant_name("Doctests", host),
            host=host,
        )
    ]


def create_fuzz_variants():
    # Three variants for the three fuzz flows: the regression reproducers run
    # on every PR, the time-boxed fuzzing for crash discovery runs nightly,
    # and the weekly variant also captures the corpus (opens the automated
    # [Fuzz Corpus] PR). The non-pr variants carry no "pr" tag, so PR patch
    # builds never select them, while their default patchability keeps them
    # manually runnable (`evergreen patch --variant fuzz-rhel8 --task fuzz`).
    # The host needs CPython, which the rhel8 toolchain provides.
    host = HOSTS["rhel8"]
    return [
        create_variant(
            [".fuzz-regression"], get_variant_name("Fuzz Regression", host), host=host, tags=["pr"]
        ),
        create_variant(
            [".fuzz-nightly"], get_variant_name("Fuzz", host), host=host, batchtime=BATCHTIME_DAY
        ),
        create_variant(
            [".fuzz-weekly"],
            get_variant_name("Fuzz Capture", host),
            host=host,
            batchtime=BATCHTIME_WEEK,
        ),
    ]


def create_sanitizer_variants() -> list[BuildVariant]:
    # ASan/UBSan checks on every PR (PYTHON-6048).  The rhel8 toolchain
    # provides the instrumented CPython (utils.SANITIZER_PYTHON), and the
    # large distro gives ASan's shadow memory and redzones room for the
    # ~6GiB test_encode_size_limit allocation, so no test is skipped.
    host = DEFAULT_HOST
    return [
        create_variant(
            [".sanitizer"],
            get_variant_name("Sanitizer", host),
            host=host,
            run_on="rhel8.10-large",
            version=MAX_VERSION,
            tags=["pr"],
        )
    ]


def create_atlas_connect_variants():
    host = DEFAULT_HOST
    return [
        create_variant(
            [".test-no-orchestration"],
            get_variant_name("Atlas connect", host),
            tags=["pr"],
            host=DEFAULT_HOST,
            expansions=dict(TEST_NAME="atlas_connect"),
        )
    ]


def create_sfp_variants():
    host = DEFAULT_HOST
    return [
        create_variant(
            [".test-no-orchestration"],
            get_variant_name("SFP", host),
            tags=["pr"],
            host=host,
            expansions=dict(TEST_NAME="sfp"),
        )
    ]


def create_coverage_report_variants():
    return [create_variant(["coverage-report"], "Coverage Report", host=DEFAULT_HOST)]


def create_kms_variants():
    tasks = []
    tasks.append(EvgTaskRef(name="test-gcpkms", batchtime=BATCHTIME_DAY))
    tasks.append("test-gcpkms-fail")
    tasks.append(EvgTaskRef(name="test-azurekms", batchtime=BATCHTIME_DAY))
    tasks.append("test-azurekms-fail")
    return [create_variant(tasks, "KMS", host=HOSTS["debian11"])]


def create_import_time_variants():
    return [create_variant(["check-import-time"], "Import Time", host=DEFAULT_HOST)]


def create_backport_pr_variants():
    return [create_variant(["backport-pr"], "Backport PR", host=DEFAULT_HOST)]


def create_perf_variants():
    host = HOSTS["perf"]
    return [create_variant([".perf"], "Performance Benchmarks", host=host, batchtime=BATCHTIME_DAY)]


def create_bson_codec_compare_variants():
    # Patch-only variant (no batchtime): compares the C and Rust-backed
    # BSON codecs. It is a self-contained C-vs-Rust comparison, so it does
    # not need the perf host's historical comparability — unlike the .perf
    # suite, whose shared HOSTS["perf"] assignment must not move. Ubuntu is
    # selected here for the profiling runs: the image ships valgrind, and
    # perf installs there (the perf host can do neither).
    host = HOSTS["ubuntu22"]
    return [
        create_variant(["bson-codec-compare"], "BSON Codec Compare", host=host, patch_only=True)
    ]


def create_native_stack_variants():
    # Patch-only variant (no batchtime): exercises the PYTHON-6314 native
    # Rust stack — builds _rdriver (the PyO3 bindings) and _rbson (the
    # Rust BSON codec), runs the functional tests on a replica set, and
    # FASTBENCH-smokes both performance suites in both arms. Not a perf
    # measurement (FASTBENCH is 2 iterations), so the perf host's
    # comparability does not matter; ubuntu22 keeps parity with the codec
    # compare task, which needs the same Rust toolchain setup.
    host = HOSTS["ubuntu22"]
    return [create_variant(["native-stack-test"], "Native Rust Stack", host=host, patch_only=True)]


def create_native_stack_profile_variants():
    # Patch-only variant on the perf host: py-spy profiles of the
    # PYTHON-6314 native stack's hot sync benchmarks in both arms, for
    # attributing small per-operation deltas (the FindOneByID question) to
    # the bridge handoff vs the Rust core. Same build path as the smoke
    # task; profiles upload as a tarball. The interpreter expansions must
    # be defined here (same empty-expansion hazard as the perf variants:
    # the new Evergreen agent exports whitelisted-but-undefined expansions
    # as empty env vars, and the unoptimized toolchain fallback would
    # poison comparability with the perf tasks' numbers, PYTHON-6135).
    host = HOSTS["perf"]
    return [
        create_variant(
            ["native-stack-profile"],
            "Native Rust Stack Profile",
            host=host,
            patch_only=True,
            expansions={
                "UV_PYTHON": PERF_PYTHON_VERSION,
                "UV_PYTHON_PREFERENCE": "only-managed",
            },
        )
    ]


def create_native_stack_profile_314t_variants():
    # Free-threaded (Python 3.14t) arm of the profile task (the pattern is
    # PYTHON-6301's rerun): the 3.14t-specific attributions — the 8-thread
    # cursor row (the sharded key cache's confirmation on the real host)
    # and LargeDocInsertOne (the one unattributed sub-parity row) — need
    # profiles from the free-threaded interpreter; a GIL-build profile
    # cannot see them. Same script; UV_PYTHON="3.14t" resolves via uv to
    # the managed free-threaded build.
    host = HOSTS["perf"]
    return [
        create_variant(
            ["native-stack-profile-314t"],
            "Native Rust Stack Profile 314t",
            host=host,
            patch_only=True,
            expansions={
                "UV_PYTHON": "3.14t",
                "UV_PYTHON_PREFERENCE": "only-managed",
            },
        )
    ]


def create_native_stack_perf_variants():
    # Patch-only variants on the perf host: the full-length
    # (NUM_ITERATIONS=100) benchmark runs for the PYTHON-6301 native Rust
    # stack — one variant per suite, running in parallel on separate hosts
    # from the perf pool. Each variant carries SUITE as an expansion (the
    # task script and artifact upload read it); shrub's EvgTask model has
    # no task-level expansions, so the suite cannot live on the task.
    # Each suite's comparison stays on one host; patch-only keeps the
    # variants off mainline builds and leaves the .perf suite's own
    # assignment untouched.
    host = HOSTS["perf"]
    return [
        create_variant(
            ["native-stack-perf-sync"],
            "Native Rust Stack Perf Sync",
            host=host,
            patch_only=True,
            # UV_PYTHON rides in the variant expansions: the perf script's
            # include_expansions_in_env reads it there (the server function
            # vars only reach orchestration). Explicit beats the fallback.
            # UV_PYTHON_PREFERENCE must be defined here too: the newer
            # Evergreen agent exports whitelisted-but-undefined expansions
            # as EMPTY env vars, and uv maps an empty UV_PYTHON_PREFERENCE
            # to a valueless --python-preference flag and aborts every
            # `uv python find/install` (seen 2026-12-09, agent 2026-12-07,
            # PYTHON-6301).
            expansions={
                "SUITE": "sync",
                "UV_PYTHON": PERF_PYTHON_VERSION,
                "UV_PYTHON_PREFERENCE": "only-managed",
            },
        ),
        create_variant(
            ["native-stack-perf-async"],
            "Native Rust Stack Perf Async",
            host=host,
            patch_only=True,
            expansions={
                "SUITE": "async",
                "UV_PYTHON": PERF_PYTHON_VERSION,
                "UV_PYTHON_PREFERENCE": "only-managed",
            },
        ),
    ]


def create_native_stack_perf_314t_variants():
    # Free-threaded (Python 3.14t) arm of the sync full-length run, on
    # the perf host: PYTHON-6209's audit showed the native stack's
    # threaded advantage amplifies on free-threaded CPython, a dimension
    # the GIL-build variants cannot see. Same SUITE expansion and script
    # as the GIL sync variant; UV_PYTHON rides in the variant expansions
    # (include_expansions_in_env) — "3.14t" resolves via uv to the
    # managed free-threaded build.
    host = HOSTS["perf"]
    return [
        create_variant(
            ["native-stack-perf-sync-314t"],
            "Native Rust Stack Perf Sync 314t",
            host=host,
            patch_only=True,
            expansions={
                "SUITE": "sync",
                "UV_PYTHON": "3.14t",
                "UV_PYTHON_PREFERENCE": "only-managed",
            },
        )
    ]


def create_aws_auth_variants():
    variants = []

    for host_name in ["rhel8", "win64", "macos"]:
        expansions = dict()
        # The pr-pinned auth-aws tasks run on Linux only.
        tasks = [".auth-aws !.rhel8"]
        if host_name == "macos":
            tasks = [".auth-aws !.auth-aws-web-identity !.auth-aws-ec2 !.rhel8"]
        elif host_name == "rhel8":
            tasks = [".auth-aws"]
        host = HOSTS[host_name]
        variant = create_variant(
            tasks,
            get_variant_name("Auth AWS", host),
            host=host,
            expansions=expansions,
        )
        variants.append(variant)

    # The ECS test must be run on Ubuntu 24 to match the Fargate Config.
    # Fresh tags and expansions: the loop's macOS values must not leak here.
    variant = create_variant(
        [".auth-aws-ecs"],
        get_variant_name("Auth AWS ECS", HOSTS["ubuntu24"]),
        host=HOSTS["ubuntu24"],
        tags=[],
        expansions=dict(),
    )
    variants.append(variant)
    return variants


def create_min_support_variants():
    host = HOSTS["rhel8"]
    name = get_variant_name("Min Support", host=host)
    return [create_variant([".test-min-support"], name, host=host)]


def create_no_server_variants():
    host = HOSTS["rhel8"]
    name = get_variant_name("No server", host=host)
    return [create_variant([".test-no-orchestration"], name, host=host, tags=["pr"])]


def create_alternative_hosts_variants():
    batchtime = BATCHTIME_DAY
    variants = []

    version = "latest"
    for host_name in OTHER_HOSTS:
        expansions = dict(VERSION="latest")
        handle_c_ext(C_EXTS[0], expansions)
        host = HOSTS[host_name]
        tags = []
        if "fips" in host_name.lower():
            expansions["REQUIRE_FIPS"] = "1"
            # Use explicit Python 3.11 binary on the host since the default python3 is 3.9.
            expansions["UV_PYTHON"] = "/usr/bin/python3.11"
        if "amazon" in host_name.lower():
            tags.append("pr")
        variants.append(
            create_variant(
                [".test-no-toolchain"],
                display_name=get_variant_name("Other hosts", host, version=version),
                batchtime=batchtime,
                host=host,
                tags=tags,
                expansions=expansions,
            )
        )
    return variants


def create_aws_lambda_variants():
    host = HOSTS["rhel8"]
    return [create_variant([".aws_lambda"], display_name="FaaS Lambda", host=host)]


##############
# Tasks
##############


# The server-version pr tasks: the Python boundaries pinned per server version.
SERVER_VERSION_PR_PYTHONS = {
    MIN_VERSION: {("standalone", "noauth", "nossl"): MIN_PYTHON},
    MAX_VERSION: {
        ("standalone", "noauth", "nossl"): MIN_PYTHON,
        ("replica_set", "noauth", "nossl"): MAX_PYTHON,
        ("sharded_cluster", "auth", "ssl"): MAX_PYTHON,
    },
}


def create_server_version_tasks():
    def make_task(topology, auth, ssl, sync, python, extra_tags=(), **extra_vars):
        combo = f"{topology}-{auth}-{ssl}"
        tags = ["server-version", f"python-{python}", combo, sync, *extra_tags]
        expansions = dict(AUTH=auth, SSL=ssl, TOPOLOGY=topology)
        if python == ALL_PYTHONS[0]:
            expansions["TEST_MIN_DEPS"] = "1"
        expansions.update(extra_vars)
        if "t" in python:
            tags.append("free-threaded")
        name = get_task_name(
            "test-server-version",
            python=python,
            sync=sync,
            **expansions,
        )
        server_func = FunctionCall(func="run server", vars=expansions)
        test_vars = expansions.copy()
        test_vars["UV_PYTHON"] = python
        test_vars["TEST_NAME"] = f"default_{sync}"
        test_func = FunctionCall(func="run tests", vars=test_vars)
        return EvgTask(name=name, tags=tags, commands=[server_func, test_func])

    tasks = []
    task_combos = set()
    # All combinations of topology, auth, ssl, and sync should be tested.
    for (topology, auth, ssl, sync), rotated in zip_cycle(
        list(product(TOPOLOGIES, ["auth", "noauth"], ["ssl", "nossl"], SYNCS)), ALL_PYTHONS
    ):
        task_combos.add((topology, auth, ssl, sync, rotated))

    # Every python should be tested with sharded cluster, auth, ssl, with sync and async.
    for python, sync in product(ALL_PYTHONS, SYNCS):
        task_combos.add(("sharded_cluster", "auth", "ssl", sync, python))

    # Rotated tasks inherit the variant's VERSION; boundary-Python tasks keep
    # COVERAGE without pr so per-commit coverage is not pr-only.
    pr_pythons = {
        combo: python
        for combos in SERVER_VERSION_PR_PYTHONS.values()
        for combo, python in combos.items()
    }
    for topology, auth, ssl, sync, python in sorted(task_combos):
        extra_vars = {}
        if python == pr_pythons.get((topology, auth, ssl)):
            extra_vars["COVERAGE"] = "1"
        tasks.append(make_task(topology, auth, ssl, sync, python, **extra_vars))

    # The pinned pr tasks: the boundary Pythons per server version, stable as CPYTHONS changes.
    for version, combos in sorted(SERVER_VERSION_PR_PYTHONS.items()):
        for (topology, auth, ssl), python in sorted(combos.items()):
            tasks.extend(
                make_task(
                    topology,
                    auth,
                    ssl,
                    sync,
                    python,
                    extra_tags=("pr", version),
                    VERSION=version,
                    COVERAGE="1",
                )
                for sync in SYNCS
            )
    return tasks


def create_no_toolchain_tasks():
    tasks = []

    for topology, sync in zip_cycle(TOPOLOGIES, SYNCS):
        auth, ssl = get_standard_auth_ssl(topology)
        tags = [
            "test-no-toolchain",
            f"{topology}-{auth}-{ssl}",
        ]
        expansions = dict(AUTH=auth, SSL=ssl, TOPOLOGY=topology)
        name = get_task_name("test-no-toolchain", sync=sync, **expansions)
        server_func = FunctionCall(func="run server", vars=expansions)
        test_vars = expansions.copy()
        test_vars["TEST_NAME"] = f"default_{sync}"
        test_func = FunctionCall(func="run tests", vars=test_vars)
        tasks.append(EvgTask(name=name, tags=tags, commands=[server_func, test_func]))
    return tasks


def create_test_standard_auth_tasks():
    """We only use auth on sharded clusters."""
    tasks = []
    task_combos = set()
    # Rotate through the CPython and MongoDB versions
    for (version, topology), python in zip_cycle(
        list(product(ALL_VERSIONS, ["sharded_cluster"])), CPYTHONS
    ):
        task_combos.add((version, topology, python))
    # The pinned PR tasks: the min and max Python on MAX_VERSION.
    task_combos.add((MAX_VERSION, "sharded_cluster", MIN_PYTHON))
    task_combos.add((MAX_VERSION, "sharded_cluster", MAX_PYTHON))
    for version, topology, python in sorted(task_combos):
        pr = version == MAX_VERSION and python in (MIN_PYTHON, MAX_PYTHON)
        auth, ssl = get_standard_auth_ssl(topology)
        tags = [
            "test-standard-auth",
            f"server-{version}",
            f"python-{python}",
            f"{topology}-{auth}-{ssl}",
            auth,
        ]
        if "t" in python:
            tags.append("free-threaded")
        if pr:
            tags.append("pr")
        expansions = dict(AUTH=auth, SSL=ssl, TOPOLOGY=topology, VERSION=version)
        if python == ALL_PYTHONS[0]:
            expansions["TEST_MIN_DEPS"] = "1"
        if pr:
            expansions["COVERAGE"] = "1"
        name = get_task_name("test-standard-auth", python=python, **expansions)
        server_func = FunctionCall(func="run server", vars=expansions)
        test_vars = expansions.copy()
        test_vars["UV_PYTHON"] = python
        test_func = FunctionCall(func="run tests", vars=test_vars)
        tasks.append(EvgTask(name=name, tags=tags, commands=[server_func, test_func]))
    return tasks


def create_no_orchestration_tasks():
    tasks = []
    for python in MIN_MAX_PYTHON:
        tags = [
            "test-no-orchestration",
            f"python-{python}",
        ]
        assume_func = FunctionCall(func="assume ec2 role")
        test_vars = dict(UV_PYTHON=python)
        if python == ALL_PYTHONS[0]:
            test_vars["TEST_MIN_DEPS"] = "1"
        name = get_task_name("test-no-orchestration", **test_vars)
        test_func = FunctionCall(func="run tests", vars=test_vars)
        commands = [assume_func, test_func]
        tasks.append(EvgTask(name=name, tags=tags, commands=commands))
    return tasks


def create_fuzz_tasks():
    # Deterministic regression test over the committed known-bug reproducers.
    tags = ["fuzz", "fuzz-regression", "pr"]
    test_vars = dict(TEST_NAME="fuzz", SUB_TEST_NAME="regression", UV_PYTHON="3.13")
    test_func = FunctionCall(func="run tests", vars=test_vars)
    tasks = [EvgTask(name="fuzz-regression", tags=tags, commands=[test_func])]

    # Time-boxed fuzzing against the generated seed corpus, for crash
    # discovery; corpus capture moved to the weekly fuzz-capture task.
    tags = ["fuzz", "fuzz-nightly"]
    test_vars = dict(TEST_NAME="fuzz", SUB_TEST_NAME="fuzz", UV_PYTHON="3.13")
    test_func = FunctionCall(func="run tests", vars=test_vars)
    tasks.append(EvgTask(name="fuzz", tags=tags, commands=[test_func]))

    # The weekly capture task fuzzes too (the capture reads the task-local
    # fuzz-scratch/ corpus, so it must stay attached to a fuzzing run).
    tags = ["fuzz", "fuzz-weekly"]
    test_vars = dict(TEST_NAME="fuzz", SUB_TEST_NAME="fuzz", UV_PYTHON="3.13")
    test_func = FunctionCall(func="run tests", vars=test_vars)
    # PYTHON-6178: while the scratch corpus still exists, capture the new
    # coverage-increasing inputs, replay them through every target so a
    # unit that fails one is never published, and open an automated PR
    # growing fuzz/corpus/.
    capture_cmd = get_subprocess_exec(
        args=[".evergreen/scripts/capture-fuzz-corpus.sh"],
        include_expansions_in_env=[
            "FUZZ_CORPUS_MAX_UNITS",
            "FUZZ_CORPUS_MAX_UNIT_BYTES",
            # The capture bootstraps the comment-bot github app, whose
            # secrets live in AWS Secrets Manager; pass the assumed-role
            # credentials as resync_specs and backport-pr also do.
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
        ],
    )
    tasks.append(EvgTask(name="fuzz-capture", tags=tags, commands=[test_func, capture_cmd]))
    return tasks


def create_sanitizer_tasks():
    # VERSION comes from the variant: a task-level VERSION would trip the
    # pr-tasks-run-coverage rule, and coverage under ASan is not useful.
    tags = ["sanitizer", "pr"]
    expansions = dict(AUTH="noauth", SSL="nossl", TOPOLOGY="standalone")
    server_func = FunctionCall(func="run server", vars=expansions)
    test_vars = expansions.copy()
    test_vars["TEST_NAME"] = "sanitizer"
    test_func = FunctionCall(func="run tests", vars=test_vars)
    name = get_task_name("test-sanitizer")
    return [EvgTask(name=name, tags=tags, commands=[server_func, test_func])]


def create_kms_tasks():
    tasks = []
    for kms_type in ["gcp", "azure"]:
        for success in [True, False]:
            name = f"test-{kms_type}kms"
            sub_test_name = kms_type
            tags = []
            if not success:
                name += "-fail"
                sub_test_name += "-fail"
                tags.append("pr")
            commands = []
            if not success:
                commands.append(FunctionCall(func="run server"))
            test_vars = dict(TEST_NAME="kms", SUB_TEST_NAME=sub_test_name)
            test_func = FunctionCall(func="run tests", vars=test_vars)
            commands.append(test_func)
            tasks.append(EvgTask(name=name, tags=tags, commands=commands))
    return tasks


def create_aws_tasks():
    tasks = []
    aws_test_types = [
        "regular",
        "assume-role",
        "ec2",
        "env-creds",
        "session-creds",
        "web-identity",
    ]
    assume_func = FunctionCall(func="assume ec2 role")
    task_combos = set(zip_cycle(get_versions_from("4.4"), aws_test_types, CPYTHONS))
    # The pinned PR tasks: the min and max Python on MAX_VERSION.
    task_combos |= {
        (MAX_VERSION, "regular", MIN_PYTHON),
        (MAX_VERSION, "regular", MAX_PYTHON),
    }
    for version, test_type, python in sorted(task_combos):
        base_name = f"test-auth-aws-{version}"
        base_tags = ["auth-aws"]
        server_vars = dict(AUTH_AWS="1", VERSION=version)
        server_func = FunctionCall(func="run server", vars=server_vars)
        tags = [*base_tags, f"auth-aws-{test_type}"]
        if "t" in python:
            tags.append("free-threaded")
        test_vars = dict(TEST_NAME="auth_aws", SUB_TEST_NAME=test_type, UV_PYTHON=python)
        # The rotation never produces (MAX_VERSION, regular).
        pr = (
            version == MAX_VERSION and test_type == "regular" and python in (MIN_PYTHON, MAX_PYTHON)
        )
        if python == MIN_MAX_PYTHON[0]:
            test_vars["TEST_MIN_DEPS"] = "1"
        if pr:
            # PRs run the auth-aws pins on Linux only.
            tags.extend(["pr", "rhel8"])
        if pr or python == MIN_MAX_PYTHON[-1]:
            test_vars["COVERAGE"] = "1"
        name = get_task_name(f"{base_name}-{test_type}", **test_vars)
        test_func = FunctionCall(func="run tests", vars=test_vars)
        funcs = [server_func, assume_func, test_func]
        tasks.append(EvgTask(name=name, tags=tags, commands=funcs))

        if test_type == "web-identity":
            tags = [*base_tags, "auth-aws-web-identity"]
            name = get_task_name(f"{base_name}-web-identity-session-name", python=python)
            test_vars = dict(
                TEST_NAME="auth_aws",
                SUB_TEST_NAME="web-identity",
                AWS_ROLE_SESSION_NAME="test",
                UV_PYTHON=python,
            )
            if "t" in python:
                tags.append("free-threaded")
            test_func = FunctionCall(func="run tests", vars=test_vars)
            funcs = [server_func, assume_func, test_func]
            tasks.append(EvgTask(name=name, tags=tags, commands=funcs))

    # Add the ECS task.  This will run on Ubuntu 24 to match the
    # Fargate environment.
    tags = ["auth-aws-ecs"]
    test_vars = dict(TEST_NAME="auth_aws", SUB_TEST_NAME="ecs")
    name = get_task_name("test-auth-aws-ecs", **test_vars)
    test_func = FunctionCall(func="run tests", vars=test_vars)
    server_func = FunctionCall(func="run server", vars=dict(VERSION="8.0"))
    funcs = [assume_func, server_func, test_func]
    tasks.append(EvgTask(name=name, tags=tags, commands=funcs))

    return tasks


def create_oidc_tasks():
    tasks = []
    for sub_test in ["default", "azure", "gcp", "eks", "aks", "gke"]:
        vars = dict(TEST_NAME="auth_oidc", SUB_TEST_NAME=sub_test)
        tags = ["auth_oidc"]
        if sub_test != "default":
            tags.append("auth_oidc_remote")
        test_func = FunctionCall(func="run tests", vars=vars)
        task_name = get_task_name(f"test-auth-oidc-{sub_test}", **vars)
        tasks.append(EvgTask(name=task_name, tags=tags, commands=[test_func]))

    return tasks


def _create_ocsp_tasks(algo, variant, server_type, base_task_name):
    tasks = []
    file_name = f"{algo}-basic-tls-ocsp-{variant}.json"

    for version in get_versions_from("4.4"):
        # Rotated nightlies: latest-CPython on "latest", min-deps Python elsewhere.
        pr = base_task_name == "valid-cert-server-staples" and algo == "ecdsa" and version == "4.4"
        # The "latest" ECDSA staples task keeps nightly coverage; the pinned
        # MAX_VERSION task below is the pr task.
        nightly_cov = (
            base_task_name == "valid-cert-server-staples"
            and algo == "ecdsa"
            and version == "latest"
        )
        if version == "latest":
            python = MIN_MAX_PYTHON[-1]
        else:
            python = MIN_MAX_PYTHON[0]

        vars = dict(
            ORCHESTRATION_FILE=file_name,
            OCSP_SERVER_TYPE=server_type,
            TEST_NAME="ocsp",
            UV_PYTHON=python,
            VERSION=version,
        )
        if python == ALL_PYTHONS[0]:
            vars["TEST_MIN_DEPS"] = "1"
        tags = ["ocsp", f"ocsp-{algo}", version]
        if "disableStapling" not in variant:
            tags.append("ocsp-staple")
        if pr or nightly_cov:
            vars["COVERAGE"] = "1"
        if pr:
            tags.append("pr")
        test_func = FunctionCall(func="run tests", vars=vars)
        task_name = get_task_name(f"test-ocsp-{algo}-{base_task_name}", **vars)
        tasks.append(EvgTask(name=task_name, tags=tags, commands=[test_func]))

    # One latest-CPython ECDSA staples task on every PR, pinned to MAX_VERSION
    # (the "latest" nightly is unstable): catches cryptography-backend
    # regressions at the dependency extremes before merge (PYTHON-6032).
    if base_task_name == "valid-cert-server-staples" and algo == "ecdsa":
        vars = dict(
            ORCHESTRATION_FILE=file_name,
            OCSP_SERVER_TYPE=server_type,
            TEST_NAME="ocsp",
            UV_PYTHON=MIN_MAX_PYTHON[-1],
            VERSION=MAX_VERSION,
            COVERAGE="1",
        )
        tags = ["ocsp", f"ocsp-{algo}", MAX_VERSION, "ocsp-staple", "pr"]
        test_func = FunctionCall(func="run tests", vars=vars)
        task_name = get_task_name(f"test-ocsp-{algo}-{base_task_name}", **vars)
        tasks.append(EvgTask(name=task_name, tags=tags, commands=[test_func]))

    return tasks


def create_min_support_tasks():
    server_func = FunctionCall(func="run server")
    from generate_config_utils import MIN_SUPPORT_VERSIONS

    tasks = []
    for python, topology in product(MIN_SUPPORT_VERSIONS, TOPOLOGIES):
        auth, ssl = get_standard_auth_ssl(topology)
        vars = dict(UV_PYTHON=python, AUTH=auth, SSL=ssl, TOPOLOGY=topology)
        test_func = FunctionCall(func="run tests", vars=vars)
        task_name = get_task_name(
            "test-min-support", python=python, topology=topology, auth=auth, ssl=ssl
        )
        tags = ["test-min-support"]
        commands = [server_func, test_func]
        tasks.append(EvgTask(name=task_name, tags=tags, commands=commands))
    return tasks


def create_aws_lambda_tasks():
    assume_func = FunctionCall(func="assume ec2 role")
    vars = dict(TEST_NAME="aws_lambda")
    test_func = FunctionCall(func="run tests", vars=vars)
    task_name = "test-aws-lambda-deployed"
    tags = ["aws_lambda"]
    commands = [assume_func, test_func]
    return [EvgTask(name=task_name, tags=tags, commands=commands)]


def create_search_index_tasks():
    assume_func = FunctionCall(func="assume ec2 role")
    server_func = FunctionCall(func="run server", vars=dict(TEST_NAME="search_index"))
    vars = dict(TEST_NAME="search_index", UV_PYTHON=CPYTHONS[0])
    test_func = FunctionCall(func="run tests", vars=vars)
    task_name = "test-search-index-helpers"
    tags = ["search_index"]
    commands = [assume_func, server_func, test_func]
    return [EvgTask(name=task_name, tags=tags, commands=commands)]


def create_native_stack_tasks():
    """Exercise the PYTHON-6314 native Rust stack end to end.

    Builds _rdriver (PyO3 bindings to the Rust driver) and _rbson, runs
    the differential codec suite, the native-stack functional tests
    (lifecycle, CRUD, sessions, transactions, cursors — sync and async)
    against a replica set, and FASTBENCH-smokes both performance suites in
    both arms.
    """
    vars = dict(
        VERSION="8.0",
        SSL="nossl",
        # Transactions require a replica set: the `run server` function
        # passes TOPOLOGY through to run_server.py.
        TOPOLOGY="replica_set",
        UV_PYTHON=PERF_PYTHON_VERSION,
        UV_PYTHON_PREFERENCE="only-managed",
    )
    server_func = FunctionCall(func="run server", vars=vars)
    # The script drives uv itself (setup-tests.sh + the pytest runs), so
    # the pinned-uv variables must be in its environment (the script
    # sources setup-dev-env.sh to put the pinned uv first on PATH).
    test_func = get_subprocess_exec(
        include_expansions_in_env=[
            "UV_PYTHON",
            "UV_PYTHON_PREFERENCE",
        ],
        args=[".evergreen/scripts/native_stack_test.sh"],
    )
    xunit_func = FunctionCall(func="upload test results")
    task = EvgTask(
        name="native-stack-test",
        tags=["native-stack-test"],
        commands=[server_func, test_func, xunit_func],
    )
    return [task]


def _perf_include_expansions(atlas=False):
    """Return the perf script's include_expansions_in_env.

    `atlas` adds the remote-target variables (a mongodb+srv:// DB_IP and
    its credentials) for the Atlas connect-host task; unset, the local
    replica-set tasks pass none of them.
    """
    includes = [
        "UV_PYTHON",
        "UV_PYTHON_PREFERENCE",
        "SUITE",
        # Benchmark knobs for a quick approximation tier; unset on the
        # full-length run (the suites' defaults apply).
        "NUM_ITERATIONS",
        "MIN_ITERATION_TIME",
        "MAX_ITERATION_TIME",
        "NUM_DOCS",
        # Optional pytest -k expression narrowing the suite; unset means
        # the whole suite.
        "TEST_SELECTOR",
        # The script's allocator cap (the script exports it with an
        # overridable default; the expansion lets --param override it).
        "MALLOC_ARENA_MAX",
        # The tokio worker-count experiment knob (the core's runtime
        # construction; the thread-count attribution A/Bs).
        "RDRIVER_WORKER_THREADS",
        # The jemalloc A/B knob: RDRIVER_JEMALLOC=1 builds _rdriver with
        # --features jemalloc (the high-task memory caveat's
        # allocator-level lever; the profile task prices the mechanism).
        "RDRIVER_JEMALLOC",
        # The command-monitoring tax knob: MONGODB_FFI_EVENTS=1 wires
        # the counting listener into the harness's clients on both arms
        # (the name pairs with the FFI line's identical knob). The
        # monitored run pairs against the same variant without it.
        "MONGODB_FFI_EVENTS",
        # The compressed-wire-protocol knob (zstd; the crate's
        # zstd-compression feature carries the native arm's support).
        "COMPRESSORS",
        # RUST_LOG rides to the core's tracing for connect-path
        # diagnostics.
        "RUST_LOG",
    ]
    if atlas:
        includes += [
            # The remote target: a mongodb+srv:// DB_IP (its SRV
            # resolution and implied TLS are the thing under test) and
            # the credentials (DB_REQUIRE_AUTH=1 passes them upfront; a
            # remote target has no cmd line to inspect). DB_AUTH_SOURCE
            # rebuilds the query the patch-param chain strips.
            "DB_IP",
            "DB_USER",
            "DB_PASSWORD",
            "DB_AUTH_SOURCE",
            "DB_REQUIRE_AUTH",
        ]
    return includes


def _native_stack_perf_task(
    suite: str, python_version: str, name_suffix: str = "", ssl: bool = False, atlas: bool = False
):
    """Build one full-length native-stack perf task for a suite.

    `python_version` is a uv Python request (e.g. "3.11.9" or "3.14t" for
    the free-threaded build); `name_suffix` disambiguates the task name;
    `ssl` starts the server with TLS and hands the benchmark the TLS URI
    (the server's certs come from test/certificates/ via run_server.py);
    `atlas` targets the remote Atlas connect host over mongodb+srv:// —
    no "run server" step (the remote target is DB_IP).
    """
    includes = _perf_include_expansions(atlas=atlas)
    if ssl:
        # The script's setup-tests.sh call reads SSL from its env (it
        # picks the TLS client URI + cert files); whitelisted and
        # defined (the variant's expansions) per the empty-expansion
        # hazard the generator tests document.
        includes = [*includes, "SSL"]
    perf_func = get_subprocess_exec(
        include_expansions_in_env=includes,
        args=[".evergreen/scripts/native_stack_full_perf.sh"],
    )
    upload_func = FunctionCall(func="upload native stack perf artifacts", vars=dict(suite=suite))
    commands = []
    if not atlas:
        vars = dict(
            VERSION="v8.0-perf",
            SSL="ssl" if ssl else "nossl",
            # Match the spike methodology's server: a replica set (the
            # plan's Task 7 runs against one).
            TOPOLOGY="replica_set",
            UV_PYTHON=python_version,
            UV_PYTHON_PREFERENCE="only-managed",
        )
        commands.append(FunctionCall(func="run server", vars=vars))
    commands += [perf_func, upload_func]
    return EvgTask(
        name=f"native-stack-perf-{suite}{name_suffix}",
        tags=["native-stack-perf"],
        # async's full-length passes overshoot 4h (see the docstring's
        # scaling note); sync stays at 4h as a fast-fail bound.
        exec_timeout_secs=28800 if suite == "async" else 14400,
        commands=commands,
    )


def create_native_stack_perf_tasks():
    """Full-length benchmark runs for the PYTHON-6301 native Rust stack.

    One task per suite (sync and async), running in parallel on separate
    hosts from the perf pool: each task runs its suite's four passes
    (base/native/native/base) at NUM_ITERATIONS=100 on one host — the
    swapped-order pairing must stay sequential on a single host, so the
    suites are the parallel unit.

    Per-suite exec budgets, scaled from the 10-iteration approximation
    runs (16 min sync / 34 min async): sync lands around 2.5 hours at the
    full-length defaults, async around 4.5-5.5 hours — over the shared
    4-hour timeout, so async gets 8 hours (the runbook's stated timeout
    in BENCHMARK_RESULTS.md) while sync keeps 4 as a fast-fail bound.
    """
    return [
        _native_stack_perf_task("sync", PERF_PYTHON_VERSION),
        _native_stack_perf_task("async", PERF_PYTHON_VERSION),
    ]


def create_native_stack_perf_314t_tasks():
    """Free-threaded (3.14t) arm of the sync full-length native-stack run.

    PYTHON-6209's audit showed the native stack's threaded advantage
    amplifies on free-threaded CPython (rust-core 38,025 vs PyMongo-t
    30,064 ops/s at 8 threads on sync find_one) — the dimension our GIL
    -build runs cannot see. Sync only: the 8Threads benchmarks live in
    the sync suite, and asyncio throughput is largely GIL-insensitive.
    `_rbson` is non-abi3 pyo3, so maturin builds a native cp314t
    extension; uv resolves the managed free-threaded interpreter from
    the "3.14t" request.
    """
    return [_native_stack_perf_task("sync", "3.14t", name_suffix="-314t")]


def create_native_stack_perf_tls_tasks():
    """TLS arms of the full-length native-stack runs: the primary tables.

    Same tasks as the plaintext perf tasks, but the server starts with
    TLS (SSL var "ssl": run_server.py passes --ssl and points
    TLS_PEM_KEY_FILE/TLS_CA_FILE/TLS_CERT_KEY_FILE at
    test/certificates/{server,ca,client}.pem) and the script's
    setup-tests.sh call sees SSL=ssl in its env, so the benchmarks
    connect with the TLS URI. Production clients connect over TLS, so
    these runs are the benchmark record's primary source.
    """
    return [
        _native_stack_perf_task("sync", PERF_PYTHON_VERSION, name_suffix="-tls", ssl=True),
        _native_stack_perf_task("async", PERF_PYTHON_VERSION, name_suffix="-tls", ssl=True),
        _native_stack_perf_task("sync", "3.14t", name_suffix="-314t-tls", ssl=True),
    ]


def _native_stack_sync_fast_micro_task(name_suffix: str = "", ssl: bool = False) -> EvgTask:
    """Run the sync-entry sizing micro: base / native / native+fast.

    run_command's per-op cost under three models (the C driver, the
    PyO3 crate path, the direct-drive prototype). The SSL=ssl run-server
    var points the TLS variant's target at the TLS orchestration; the
    micro's URI then carries tls=true + the test certs (the perf hosts'
    TLS servers reject cert-less clients). Patch-only: a measurement,
    not a gate.
    """
    vars = {"VERSION": "v8.0-perf", "TOPOLOGY": "replica_set"}
    if ssl:
        vars["SSL"] = "ssl"
    server_func = FunctionCall(func="run server", vars=vars)
    micro_func = get_subprocess_exec(
        include_expansions_in_env=["UV_PYTHON", "UV_PYTHON_PREFERENCE", "SSL"],
        args=[".evergreen/scripts/native_stack_sync_fast_micro.sh"],
    )
    return EvgTask(
        name=f"native-stack-sync-fast-micro{name_suffix}",
        tags=["native-stack"],
        # The cold-host Rust toolchain + cargo caches dominate; the micro
        # itself is minutes.
        exec_timeout_secs=3600,
        commands=[server_func, micro_func],
    )


def create_native_stack_sync_fast_micro_tasks():
    return [
        _native_stack_sync_fast_micro_task(),
        _native_stack_sync_fast_micro_task(name_suffix="-tls", ssl=True),
    ]


def create_native_stack_sync_fast_micro_variants():
    host = HOSTS["perf"]
    return [
        create_variant(
            ["native-stack-sync-fast-micro"],
            "Native Rust Stack Sync Fast Micro",
            host=host,
            patch_only=True,
            expansions={
                "UV_PYTHON": PERF_PYTHON_VERSION,
                "UV_PYTHON_PREFERENCE": "only-managed",
            },
        ),
        create_variant(
            ["native-stack-sync-fast-micro-tls"],
            "Native Rust Stack Sync Fast Micro TLS",
            host=host,
            patch_only=True,
            expansions={
                "SSL": "ssl",
                "UV_PYTHON": PERF_PYTHON_VERSION,
                "UV_PYTHON_PREFERENCE": "only-managed",
            },
        ),
    ]


def create_native_stack_perf_tls_variants():
    # Patch-only TLS twins of the perf variants: same perf host, same
    # SUITE expansion, plus the SSL expansion the script's env whitelist
    # reads (whitelisted-but-undefined expansions export as empty env
    # vars — see create_native_stack_perf_variants' comment).
    host = HOSTS["perf"]
    return [
        create_variant(
            ["native-stack-perf-sync-tls"],
            "Native Rust Stack Perf Sync TLS",
            host=host,
            patch_only=True,
            expansions={
                "SUITE": "sync",
                "SSL": "ssl",
                "UV_PYTHON": PERF_PYTHON_VERSION,
                "UV_PYTHON_PREFERENCE": "only-managed",
            },
        ),
        create_variant(
            ["native-stack-perf-async-tls"],
            "Native Rust Stack Perf Async TLS",
            host=host,
            patch_only=True,
            expansions={
                "SUITE": "async",
                "SSL": "ssl",
                "UV_PYTHON": PERF_PYTHON_VERSION,
                "UV_PYTHON_PREFERENCE": "only-managed",
            },
        ),
        create_variant(
            ["native-stack-perf-sync-314t-tls"],
            "Native Rust Stack Perf Sync 314t TLS",
            host=host,
            patch_only=True,
            expansions={
                "SUITE": "sync",
                "SSL": "ssl",
                "UV_PYTHON": "3.14t",
                "UV_PYTHON_PREFERENCE": "only-managed",
            },
        ),
    ]


def create_native_stack_perf_atlas_srv_tasks():
    """Add the Atlas connect host over mongodb+srv:// (the DNS-in-core test).

    The only task without a "run server" step: the target is the remote
    Atlas connect host passed as DB_IP (a mongodb+srv:// URI; its
    credentials ride the URI or DB_USER/DB_PASSWORD with
    DB_REQUIRE_AUTH=1). mongodb+srv implies TLS on both stacks; the
    base resolves SRV through dnspython and the native core through its
    own hickory resolver — that difference is the thing under test.
    The variant's TEST_SELECTOR default narrows the suite to the
    connection-setup and one-op surface (the RunCommand and FindOneByID
    families); RTT dominates a remote cluster, so the read-out is
    functional proof (SRV + TLS + auth on both arms) plus
    connection-setup cost, not the microsecond deltas.
    """
    return [
        _native_stack_perf_task("sync", PERF_PYTHON_VERSION, name_suffix="-atlas-srv", atlas=True)
    ]


def create_native_stack_perf_atlas_srv_variants():
    # Patch-only Atlas twin of the sync perf variant: same perf host;
    # DB_IP and the credentials come from --param or the project
    # expansions. TEST_SELECTOR's default rides the variant expansions
    # (the include_expansions_in_env list passes it); --param
    # TEST_SELECTOR overrides at patch time.
    host = HOSTS["perf"]
    return [
        create_variant(
            ["native-stack-perf-sync-atlas-srv"],
            "Native Rust Stack Perf Sync Atlas SRV",
            host=host,
            patch_only=True,
            expansions={
                "SUITE": "sync",
                "UV_PYTHON": PERF_PYTHON_VERSION,
                "UV_PYTHON_PREFERENCE": "only-managed",
                "TEST_SELECTOR": "TestRunCommand or TestFindOneByID",
                "DB_REQUIRE_AUTH": "1",
                # The patch-param chain strips a URI's query string
                # (?authSource=admin&... never reaches the script), so the
                # script rebuilds it from DB_AUTH_SOURCE; admin is the
                # Atlas connect cluster's auth database. A --param
                # DB_AUTH_SOURCE overrides.
                "DB_AUTH_SOURCE": "admin",
            },
        )
    ]


def create_bson_codec_compare_tasks():
    """Compare BSON codec throughput: C extension vs the Rust-backed codec."""
    vars = dict(
        VERSION="v8.0-perf",
        SSL="nossl",
        UV_PYTHON=PERF_PYTHON_VERSION,
        UV_PYTHON_PREFERENCE="only-managed",
    )
    server_func = FunctionCall(func="run server", vars=vars)
    # The script drives uv itself (setup-tests.sh + the benchmark runs), so
    # the pinned-uv variables must be in its environment (the script sources
    # setup-dev-env.sh to put the pinned uv first on PATH).
    compare_func = get_subprocess_exec(
        include_expansions_in_env=["UV_PYTHON", "UV_PYTHON_PREFERENCE"],
        args=[".evergreen/scripts/bson_codec_compare.sh"],
    )
    # Upload the result files with s3.put: attach.artifacts would instead
    # parse each listed file as a JSON manifest of {name, link} entries,
    # which the benchmark data and markdown comparison are not.
    upload_func = FunctionCall(func="upload bson compare artifacts")
    task = EvgTask(
        name="bson-codec-compare",
        tags=["bson-codec-compare"],
        commands=[server_func, compare_func, upload_func],
    )
    return [task]


def create_perf_tasks():
    tasks = []
    for version, ssl, sync in product(["8.0"], ["ssl", "nossl"], ["sync", "async"]):
        # The toolchain build may be this same patch version but is not
        # optimized, which regressed CPU-bound benchmarks (PYTHON-6135).
        perf_vars = dict(UV_PYTHON=PERF_PYTHON_VERSION, UV_PYTHON_PREFERENCE="only-managed")
        vars = dict(VERSION=f"v{version}-perf", SSL=ssl, **perf_vars)
        server_func = FunctionCall(func="run server", vars=vars)
        vars = dict(TEST_NAME="perf", SUB_TEST_NAME=sync, **perf_vars)
        test_func = FunctionCall(func="run tests", vars=vars)
        attach_func = FunctionCall(func="attach benchmark test results")
        send_func = FunctionCall(func="send dashboard data")
        task_name = f"perf-{version}-standalone"
        if ssl == "ssl":
            task_name += "-ssl"
        if sync == "async":
            task_name += "-async"
        tags = ["perf"]
        commands = [server_func, test_func, attach_func, send_func]
        tasks.append(EvgTask(name=task_name, tags=tags, commands=commands))
    return tasks


def create_getdata_tasks():
    # Wildcard task. Do you need to find out what tools are available and where?
    # Throw it here, and execute this task on all buildvariants
    cmd = get_subprocess_exec(args=[".evergreen/scripts/run-getdata.sh"])
    return [EvgTask(name="getdata", commands=[cmd])]


def create_coverage_report_tasks():
    tags = ["coverage", "pr"]
    task_name = "coverage-report"
    # BUILD-3165: We can't use "*" (all tasks) and specify "variant".
    # Instead list out all coverage tasks using tags.
    # Run the coverage task even if some tasks fail.
    # Run the coverage task even if some tasks are not scheduled in a patch build.
    task_deps = [
        EvgTaskDependency(
            name=".server-version", variant=".coverage_tag", status="*", patch_optional=True
        )
    ]
    cmd = FunctionCall(func="download and merge coverage")
    return [EvgTask(name=task_name, tags=tags, depends_on=task_deps, commands=[cmd])]


def create_import_time_tasks():
    name = "check-import-time"
    tags = ["pr"]
    args = [".evergreen/scripts/check-import-time.sh", "${revision}", "${github_commit}"]
    cmd = get_subprocess_exec(args=args)
    return [EvgTask(name=name, tags=tags, commands=[cmd])]


def create_backport_pr_tasks():
    name = "backport-pr"
    args = [
        "${DRIVERS_TOOLS}/.evergreen/github_app/backport-pr.sh",
        "mongodb",
        "mongo-python-driver",
        "${github_commit}",
    ]
    include_expansions = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"]
    cmd = get_subprocess_exec(args=args, include_expansions_in_env=include_expansions)
    assume_func = FunctionCall(func="assume ec2 role")
    return [EvgTask(name=name, commands=[assume_func, cmd], allowed_requesters=["commit"])]


def create_ocsp_tasks():
    tasks = []
    tests = [
        ("disableStapling", "valid", "valid-cert-server-does-not-staple"),
        ("disableStapling", "revoked", "invalid-cert-server-does-not-staple"),
        ("disableStapling", "valid-delegate", "delegate-valid-cert-server-does-not-staple"),
        ("disableStapling", "revoked-delegate", "delegate-invalid-cert-server-does-not-staple"),
        ("disableStapling", "no-responder", "soft-fail"),
        ("mustStaple", "valid", "valid-cert-server-staples"),
        ("mustStaple", "revoked", "invalid-cert-server-staples"),
        ("mustStaple", "valid-delegate", "delegate-valid-cert-server-staples"),
        ("mustStaple", "revoked-delegate", "delegate-invalid-cert-server-staples"),
        (
            "mustStaple-disableStapling",
            "revoked",
            "malicious-invalid-cert-mustStaple-server-does-not-staple",
        ),
        (
            "mustStaple-disableStapling",
            "revoked-delegate",
            "delegate-malicious-invalid-cert-mustStaple-server-does-not-staple",
        ),
        (
            "mustStaple-disableStapling",
            "no-responder",
            "malicious-no-responder-mustStaple-server-does-not-staple",
        ),
    ]
    for algo in ["ecdsa", "rsa"]:
        for variant, server_type, base_task_name in tests:
            new_tasks = _create_ocsp_tasks(algo, variant, server_type, base_task_name)
            tasks.extend(new_tasks)

    return tasks


##############
# Functions
##############


def create_upload_coverage_func():
    # Upload the coverage report for all tasks in a single build to the same directory.
    remote_file = (
        "coverage/${revision}/${version_id}/coverage/coverage.${build_variant}.${task_name}"
    )
    display_name = "Raw Coverage Report"
    cmd = get_s3_put(
        local_file="src/.coverage",
        remote_file=remote_file,
        display_name=display_name,
        content_type="text/html",
    )
    return "upload coverage", [get_assume_role(), cmd]


def create_upload_coverage_codecov_func():
    # Upload the coverage xml report to codecov.
    include_expansions = [
        "CODECOV_TOKEN",
        "build_variant",
        "task_name",
        "github_commit",
        "github_pr_number",
        "github_pr_head_branch",
        "github_author",
        "requester",
        "branch_name",
    ]
    args = [
        ".evergreen/scripts/upload-codecov.sh",
    ]
    upload_cmd = get_subprocess_exec(include_expansions_in_env=include_expansions, args=args)
    return "upload codecov", [upload_cmd]


def create_download_and_merge_coverage_func():
    include_expansions = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"]
    args = [
        ".evergreen/scripts/download-and-merge-coverage.sh",
        "${bucket_name}",
        "${revision}",
        "${version_id}",
    ]
    merge_cmd = get_subprocess_exec(
        silent=True, include_expansions_in_env=include_expansions, args=args
    )
    combine_cmd = get_subprocess_exec(args=[".evergreen/combine-coverage.sh"])
    # Upload the resulting html coverage report.
    args = [
        ".evergreen/scripts/upload-coverage-report.sh",
        "${bucket_name}",
        "${revision}",
        "${version_id}",
    ]
    upload_cmd = get_subprocess_exec(
        silent=True, include_expansions_in_env=include_expansions, args=args
    )
    display_name = "Coverage Report HTML"
    remote_file = "coverage/${revision}/${version_id}/htmlcov/index.html"
    put_cmd = get_s3_put(
        local_file="src/htmlcov/index.html",
        remote_file=remote_file,
        display_name=display_name,
        content_type="text/html",
    )
    cmds = [get_assume_role(), merge_cmd, combine_cmd, upload_cmd, put_cmd]
    return "download and merge coverage", cmds


def create_upload_bson_compare_artifacts_func():
    """Upload the BSON codec benchmark results and comparison as task files."""
    remote_prefix = (
        "${build_variant}/${revision}/${version_id}/${build_id}"
        "/bson-compare/${task_id}-${execution}"
    )
    puts = [
        get_s3_put(
            local_file="src/results_c.json",
            remote_file=f"{remote_prefix}-results_c.json",
            display_name="BSON C results",
            content_type="application/json",
        ),
        get_s3_put(
            local_file="src/results_rust.json",
            remote_file=f"{remote_prefix}-results_rust.json",
            display_name="BSON Rust results",
            content_type="application/json",
        ),
        get_s3_put(
            local_file="src/bson_comparison.md",
            remote_file=f"{remote_prefix}-bson_comparison.md",
            display_name="BSON codec comparison",
            content_type="text/markdown",
        ),
        # Optional perf profiles of DeepDecoding (emitted by the script when
        # perf is available); optional=true skips a missing file without error.
        get_s3_put(
            local_file="src/perf_deepdec_c.txt",
            remote_file=f"{remote_prefix}-perf_deepdec_c.txt",
            display_name="BSON perf profile (C, DeepDecoding)",
            content_type="text/plain",
        ),
        get_s3_put(
            local_file="src/perf_deepdec_rust.txt",
            remote_file=f"{remote_prefix}-perf_deepdec_rust.txt",
            display_name="BSON perf profile (Rust, DeepDecoding)",
            content_type="text/plain",
        ),
    ]
    return "upload bson compare artifacts", [get_assume_role(), *puts]


def _native_stack_profile_task(python_version: str, name_suffix: str = "") -> EvgTask:
    """py-spy profiles for the native stack's hot benchmarks.

    Profiles TestFindOneByID, TestRunCommand, TestFindManyAndEmptyCursor,
    TestLargeDocInsertOne (the one unattributed 3.14t row), and
    TestFindManyAndEmptyCursor8Threads (the sharded key cache's 3.14t
    confirmation) in both arms (collapsed stacks + speedscope), then the
    async suite's high-concurrency contrast (FindManyAndEmptyCursor80Tasks
    vs the 1-task form), then prints a leaf-frame analysis into the task
    log and uploads the profile tarball.
    """
    vars = dict(
        VERSION="v8.0-perf",
        SSL="nossl",
        TOPOLOGY="replica_set",
        UV_PYTHON=python_version,
        UV_PYTHON_PREFERENCE="only-managed",
    )
    server_func = FunctionCall(func="run server", vars=vars)
    profile_func = get_subprocess_exec(
        include_expansions_in_env=[
            "UV_PYTHON",
            "UV_PYTHON_PREFERENCE",
            # Profiling-window knobs for a patch to override; the script
            # defaults to its short 20-iteration window when unset.
            "NUM_ITERATIONS",
            "MIN_ITERATION_TIME",
            "MAX_ITERATION_TIME",
            # The tokio worker-count experiment knob (the thread-count
            # attribution A/Bs; read at the core's runtime construction).
            "RDRIVER_WORKER_THREADS",
            # The jemalloc A/B knob (RDRIVER_JEMALLOC=1 builds _rdriver
            # with --features jemalloc; the high-task memory caveat's
            # allocator-level lever).
            "RDRIVER_JEMALLOC",
            # The command-monitoring tax knob: with the counting
            # listener wired, the profiles bound the event path's share
            # (the dispatcher's frames in the leaf analysis).
            "MONGODB_FFI_EVENTS",
            # The compressed-wire-protocol knob (zstd).
            "COMPRESSORS",
        ],
        args=[".evergreen/scripts/native_stack_profile.sh"],
    )
    upload_func = FunctionCall(func="upload native stack profiles")
    return EvgTask(
        name=f"native-stack-profile{name_suffix}",
        tags=["native-stack-profile"],
        # Build time straddles an hour on a cold perf host (Rust
        # toolchain + cargo caches); the profiling itself is minutes.
        exec_timeout_secs=7200,
        commands=[server_func, profile_func, upload_func],
    )


def create_native_stack_profile_tasks():
    return [_native_stack_profile_task(PERF_PYTHON_VERSION)]


def create_native_stack_profile_314t_tasks():
    """Free-threaded (3.14t) arm of the profile task.

    The pattern is PYTHON-6301's rerun: same script, the managed
    free-threaded interpreter via UV_PYTHON="3.14t". Profiles the
    3.14t-specific rows the GIL build cannot see.
    """
    return [_native_stack_profile_task("3.14t", name_suffix="-314t")]


def create_upload_native_stack_profiles_func():
    """Upload the py-spy profile archive as a task file."""
    remote_prefix = (
        "${build_variant}/${revision}/${version_id}/${build_id}"
        "/native-stack-profile/${task_id}-${execution}"
    )
    put = get_s3_put(
        local_file="src/profiles/pyspy_profiles.tgz",
        remote_file=f"{remote_prefix}-pyspy_profiles.tgz",
        display_name="py-spy profiles",
    )
    return "upload native stack profiles", [get_assume_role(), put]


def create_upload_native_stack_perf_artifacts_func():
    """Upload the native-stack full-length benchmark results and tables.

    Parameterized by the `suite` expansion (sync|async), which the task
    sets; the script names its outputs after the suite.
    """
    remote_prefix = (
        "${build_variant}/${revision}/${version_id}/${build_id}"
        "/native-stack-perf/${task_id}-${execution}"
    )
    suite = "${suite}"
    puts = [
        get_s3_put(
            local_file=f"src/results/results_base_{suite}.json",
            remote_file=f"{remote_prefix}-results_base_{suite}.json",
            display_name=f"Merged base {suite} results",
            content_type="application/json",
        ),
        get_s3_put(
            local_file=f"src/results/results_native_{suite}.json",
            remote_file=f"{remote_prefix}-results_native_{suite}.json",
            display_name=f"Merged native {suite} results",
            content_type="application/json",
        ),
        get_s3_put(
            local_file=f"src/results/native_stack_comparison_{suite}.md",
            remote_file=f"{remote_prefix}-native_stack_comparison_{suite}.md",
            display_name=f"Native stack comparison ({suite})",
            content_type="text/markdown",
        ),
        get_s3_put(
            local_file=f"src/results/results_raw_passes_{suite}.tgz",
            remote_file=f"{remote_prefix}-results_raw_passes_{suite}.tgz",
            display_name="Raw swapped-order pass results",
        ),
    ]
    return "upload native stack perf artifacts", [get_assume_role(), *puts]


def create_upload_mo_artifacts_func():
    include = ["./**.core", "./**.mdmp"]  # Windows: minidumps
    archive_cmd = archive_targz_pack(target="mongo-coredumps.tgz", source_dir="./", include=include)
    display_name = "Core Dumps - Execution"
    remote_file = (
        "${build_variant}/${revision}/${version_id}/${build_id}/coredumps/"
        "${task_id}-${execution}-mongodb-coredumps.tar.gz"
    )
    s3_dumps = get_s3_put(
        local_file="mongo-coredumps.tgz", remote_file=remote_file, display_name=display_name
    )
    display_name = "drivers-tools-logs.tar.gz"
    remote_file = (
        "${build_variant}/${revision}/${version_id}/${build_id}/logs/"
        "${task_id}-${execution}-drivers-tools-logs.tar.gz"
    )
    s3_logs = get_s3_put(
        local_file="${DRIVERS_TOOLS}/.evergreen/test_logs.tar.gz",
        remote_file=remote_file,
        display_name=display_name,
    )
    cmds = [get_assume_role(), archive_cmd, s3_dumps, s3_logs]
    return "upload mo artifacts", cmds


def create_fetch_source_func():
    # Executes clone and applies the submitted patch, if any.
    cmd = git_get_project(directory="src")
    return "fetch source", [cmd]


def create_setup_system_func():
    # Make an evergreen expansion file with dynamic values.
    includes = ["is_patch", "project", "version_id"]
    args = [".evergreen/scripts/setup-system.sh"]
    setup_cmd = get_subprocess_exec(include_expansions_in_env=includes, args=args)
    # Load the expansion file to make an evergreen variable with the current unique version.
    expansion_cmd = expansions_update(file="src/expansion.yml")
    return "setup system", [setup_cmd, expansion_cmd]


def create_upload_test_results_func():
    results_cmd = attach_results(file_location="${DRIVERS_TOOLS}/results.json")
    xresults_cmd = attach_xunit_results(file="src/xunit-results/TEST-*.xml")
    return "upload test results", [results_cmd, xresults_cmd]


def create_run_server_func():
    includes = [
        "VERSION",
        "TOPOLOGY",
        "AUTH",
        "SSL",
        "ORCHESTRATION_FILE",
        "UV_PYTHON",
        "UV_PYTHON_PREFERENCE",
        "STORAGE_ENGINE",
        "REQUIRE_API_VERSION",
        "DRIVERS_TOOLS",
        "TEST_CRYPT_SHARED",
        "AUTH_AWS",
        "LOAD_BALANCER",
        "LOCAL_ATLAS",
        "NO_EXT",
        # The orchestration picks the disableTestCommands config from it.
        "DISABLE_TEST_COMMANDS",
        # The AWS credentials are needed to download the "latest" nightly
        # build from the private S3 bucket, see DRIVERS-3628.
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    ]
    args = [".evergreen/just.sh", "run-server", "${TEST_NAME}"]
    sub_cmd = get_subprocess_exec(include_expansions_in_env=includes, args=args)
    expansion_cmd = expansions_update(file="${DRIVERS_TOOLS}/mo-expansion.yml")
    return "run server", [sub_cmd, expansion_cmd]


def create_run_tests_func():
    includes = [
        "AUTH",
        "SSL",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "COVERAGE",
        "UV_PYTHON",
        "UV_PYTHON_PREFERENCE",
        "LIBMONGOCRYPT_URL",
        "MONGODB_URI",
        "DISABLE_TEST_COMMANDS",
        "GREEN_FRAMEWORK",
        "NO_EXT",
        "COMPRESSORS",
        "MONGODB_API_VERSION",
        "REQUIRE_API_VERSION",
        "DEBUG_LOG",
        "DISABLE_FLAKY",
        "ORCHESTRATION_FILE",
        "OCSP_SERVER_TYPE",
        "VERSION",
        "IS_WIN32",
        "REQUIRE_FIPS",
        "TEST_MIN_DEPS",
        "SYNC",
        # setup_tests.py reads it to wire the crypt_shared lib directory.
        "TEST_CRYPT_SHARED",
        "FUZZ_MAX_TIME",
    ]
    args = [".evergreen/just.sh", "setup-tests", "${TEST_NAME}", "${SUB_TEST_NAME}"]
    setup_cmd = get_subprocess_exec(include_expansions_in_env=includes, args=args)
    test_cmd = get_subprocess_exec(args=[".evergreen/just.sh", "run-tests"])
    return "run tests", [setup_cmd, test_cmd]


def create_test_numpy_func():
    includes = ["UV_PYTHON", "COVERAGE", "IS_WIN32"]
    test_cmd = get_subprocess_exec(
        include_expansions_in_env=includes, args=[".evergreen/just.sh", "test-numpy"]
    )
    return "test numpy", [test_cmd]


def create_cleanup_func():
    cmd = get_subprocess_exec(args=[".evergreen/scripts/cleanup.sh"])
    return "cleanup", [cmd]


def create_teardown_system_func():
    tests_cmd = get_subprocess_exec(args=[".evergreen/just.sh", "teardown-tests"])
    drivers_cmd = get_subprocess_exec(args=["${DRIVERS_TOOLS}/.evergreen/teardown.sh"])
    return "teardown system", [tests_cmd, drivers_cmd]


def create_assume_ec2_role_func():
    cmd = ec2_assume_role(role_arn="${aws_test_secrets_role}", duration_seconds=3600)
    return "assume ec2 role", [cmd]


def create_attach_benchmark_test_results_func():
    cmd = attach_results(file_location="src/report.json")
    return "attach benchmark test results", [cmd]


def create_send_dashboard_data_func():
    includes = [
        "requester",
        "revision_order_id",
        "project_id",
        "version_id",
        "build_variant",
        "parsed_order_id",
        "task_name",
        "task_id",
        "execution",
        "is_mainline",
    ]
    cmds = [
        get_subprocess_exec(
            include_expansions_in_env=includes, args=[".evergreen/scripts/perf-submission-setup.sh"]
        ),
        expansions_update(file="src/expansion.yml"),
        get_subprocess_exec(
            include_expansions_in_env=includes, args=[".evergreen/scripts/perf-submission.sh"]
        ),
    ]
    return "send dashboard data", cmds


mod = sys.modules[__name__]
write_variants_to_file(mod)
write_tasks_to_file(mod)
write_functions_to_file(mod)
