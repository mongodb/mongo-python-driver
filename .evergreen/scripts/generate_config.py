# Note: See CONTRIBUTING.md for how to update/run this file.
from __future__ import annotations

import sys
from itertools import product

from generate_config_utils import (
    ALL_PYTHONS,
    ALL_VERSIONS,
    BATCHTIME_DAY,
    BATCHTIME_WEEK,
    C_EXTS,
    CPYTHONS,
    DEFAULT_HOST,
    FREE_THREADED_PYTHON,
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
from shrub.v3.evg_build_variant import BuildVariant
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
from utils import PERF_PYTHON_VERSION

##############
# Variants
##############


def create_ocsp_variants() -> list[BuildVariant]:
    variants = []
    # OCSP tests on default host with all servers v4.4+.
    # MongoDB servers on Windows and MacOS do not staple OCSP responses and only support RSA.
    # Only test with MongoDB 4.4 and latest.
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
        # Run the stapled OCSP tasks (tagged "pr") on every PR so cryptography-backend
        # regressions, like the min-deps ML-KEM breakage in PYTHON-6032, are caught before merge
        # instead of on the next weekly batch run.
        if host == DEFAULT_HOST:
            variants.append(
                create_variant(
                    [".ocsp-staple .pr"],
                    get_variant_name("OCSP Staples", host),
                    tags=["pr"],
                    host=host,
                )
            )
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

    # Test a subset on each of the other platforms.
    for host_name in ("macos", "macos-arm64", "win64", "win32"):
        tasks = [".test-standard"]
        # MacOS arm64 only works on server versions 6.0+
        if host_name == "macos-arm64":
            tasks = [f".test-standard .server-{version}" for version in get_versions_from("6.0")]
        if host_name == "win64":
            tasks.append(".test-no-orchestration")
        host = HOSTS[host_name]
        tags = ["standard-non-linux"]
        expansions = dict()
        if host_name == "win32":
            expansions["IS_WIN32"] = "1"
            tasks = [".test-standard !.free-threaded"]
        display_name = get_variant_name(base_display_name, host)
        variant = create_variant(tasks, display_name, host=host, tags=tags, expansions=expansions)
        variants.append(variant)

    return variants


def create_encryption_variants() -> list[BuildVariant]:
    variants = []
    tags = ["encryption_tag"]
    batchtime = BATCHTIME_DAY

    def get_encryption_expansions(encryption):
        expansions = dict(TEST_NAME="encryption")
        if "crypt_shared" in encryption:
            expansions["TEST_CRYPT_SHARED"] = "true"
        if "PyOpenSSL" in encryption:
            expansions["SUB_TEST_NAME"] = "pyopenssl"
        return expansions

    # Test encryption on all hosts.
    for encryption, host in product(
        ["Encryption", "Encryption crypt_shared"], ["rhel8", "macos", "win64"]
    ):
        expansions = get_encryption_expansions(encryption)
        display_name = get_variant_name(encryption, host, **expansions)
        tasks = [".test-non-standard !.python-3.15t", ".test-string-query-preview"]
        if host != "rhel8":
            # Exclude coverage tasks (encryption suites exceed the 60-min timeout with
            # coverage overhead on macOS/win64).
            # Also include the non-coverage companion tasks (test-non-standard-no-cov) which
            # carry the "latest" server tasks without COVERAGE=1.
            tasks = [
                ".test-non-standard !.cov !.python-3.15t",
                ".test-non-standard-no-cov !.python-3.15t",
                ".test-string-query-preview",
            ]
        variant = create_variant(
            tasks,
            display_name,
            host=host,
            expansions=expansions,
            batchtime=batchtime,
            tags=tags,
        )
        variants.append(variant)

    # Test PyOpenSSL on linux.
    host = DEFAULT_HOST
    encryption = "Encryption PyOpenSSL"
    expansions = get_encryption_expansions(encryption)
    display_name = get_variant_name(encryption, host, **expansions)
    variant = create_variant(
        [".test-non-standard !.python-3.15t"],
        display_name,
        host=host,
        expansions=expansions,
        batchtime=batchtime,
        tags=tags,
    )
    variants.append(variant)

    # The 3.15t encryption tests only run on Ubuntu 22, whose OpenSSL 3.0.2 is
    # needed to build the cryptography package; only MongoDB 6.0+ runs there.
    host = HOSTS["ubuntu22"]
    expansions = get_encryption_expansions("Encryption")
    display_name = get_variant_name("Encryption", host, **expansions)
    variants.append(
        create_variant(
            [".test-non-standard .python-3.15t !.server-4.4 !.server-5.0"],
            display_name,
            host=host,
            expansions=expansions,
            batchtime=batchtime,
            tags=[*tags, "pr"],
        )
    )

    # The 3.15t PyOpenSSL tests only run on Ubuntu 22, whose OpenSSL 3.0.2 is
    # needed to build the cryptography package; only MongoDB 6.0+ runs there.
    expansions = get_encryption_expansions("Encryption PyOpenSSL")
    display_name = get_variant_name("Encryption PyOpenSSL", host, **expansions)
    variants.append(
        create_variant(
            [".test-non-standard .python-3.15t !.server-4.4 !.server-5.0"],
            display_name,
            host=host,
            expansions=expansions,
            batchtime=batchtime,
            tags=[*tags, "pr"],
        )
    )
    return variants


def create_load_balancer_variants():
    tasks = [
        f".test-non-standard .server-{v} .sharded_cluster-auth-ssl"
        for v in get_versions_from("6.0")
    ]
    expansions = dict(TEST_NAME="load_balancer")
    return [
        create_variant(
            tasks,
            "Load Balancer",
            host=DEFAULT_HOST,
            batchtime=BATCHTIME_DAY,
            expansions=expansions,
        )
    ]


def create_compression_variants():
    # Compression tests - use the standard linux tests.
    host = DEFAULT_HOST
    variants = []
    for compressor in "snappy", "zlib", "zstd":
        expansions = dict(COMPRESSOR=compressor)
        tasks = [".test-standard"]
        display_name = get_variant_name(f"Compression {compressor}", host)
        variants.append(
            create_variant(
                tasks,
                display_name,
                host=host,
                expansions=expansions,
            )
        )
    # Add explicit tests with compression.zstd support on linux.
    host = HOSTS["ubuntu22"]
    expansions = dict(COMPRESSOR="ztsd")
    tasks = [
        ".test-standard !.server-4.4 !.server-5.0 .python-3.14",
        ".test-standard !.server-4.4 !.server-5.0 .python-3.14t",
        ".test-standard !.server-4.4 !.server-5.0 .python-3.15",
        ".test-standard !.server-4.4 !.server-5.0 .python-3.15t",
    ]
    display_name = get_variant_name(f"Compression {compressor}", host)
    variants.append(
        create_variant(
            tasks,
            display_name,
            host=host,
            expansions=expansions,
        )
    )
    return variants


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
    base_name = "PyOpenSSL"
    batchtime = BATCHTIME_DAY
    expansions = dict(SUB_TEST_NAME="pyopenssl")
    variants = []

    for host in ["rhel8", "macos", "win64"]:
        display_name = get_variant_name(base_name, host)
        base_task = ".test-standard !.python-3.15t"
        # We only need to run a subset on async.
        tasks = [f"{base_task} .sync", f"{base_task} .async .replica_set-noauth-ssl"]
        variants.append(
            create_variant(
                tasks,
                display_name,
                host=host,
                expansions=expansions,
                batchtime=batchtime,
            )
        )

    # The 3.15t PyOpenSSL tests only run on Ubuntu 22, whose OpenSSL 3.0.2 is
    # needed to build the cryptography package; only MongoDB 6.0+ runs there.
    host = HOSTS["ubuntu22"]
    tasks = [
        ".test-standard .python-3.15t !.server-4.4 !.server-5.0 .sync",
        ".test-standard .python-3.15t !.server-4.4 !.server-5.0 .async .replica_set-noauth-ssl",
    ]
    variants.append(
        create_variant(
            tasks,
            get_variant_name(base_name, host),
            host=host,
            expansions=expansions,
            batchtime=batchtime,
            tags=["pr"],
        )
    )

    return variants


def create_storage_engine_variants():
    host = DEFAULT_HOST
    engines = ["InMemory"]
    variants = []
    for engine in engines:
        expansions = dict(STORAGE_ENGINE=engine.lower())
        tasks = [".test-standard .standalone-noauth-nossl"]
        display_name = get_variant_name(f"Storage {engine}", host)
        variant = create_variant(tasks, display_name, host=host, expansions=expansions)
        variants.append(variant)
    return variants


def create_stable_api_variants():
    host = DEFAULT_HOST
    tags = ["versionedApi_tag"]
    variants = []
    types = ["require v1", "accept v2"]

    # All python versions across platforms.
    for test_type in types:
        expansions = dict(AUTH="auth")
        # Test against a cluster with requireApiVersion=1.
        if test_type == types[0]:
            # REQUIRE_API_VERSION is set to make drivers-evergreen-tools
            # start a cluster with the requireApiVersion parameter.
            expansions["REQUIRE_API_VERSION"] = "1"
            # MONGODB_API_VERSION is the apiVersion to use in the test suite.
            expansions["MONGODB_API_VERSION"] = "1"
            tasks = [
                f".test-standard !.replica_set-noauth-ssl .server-{v}"
                for v in get_versions_from("5.0")
            ]
        else:
            # Test against a cluster with acceptApiVersion2 but without
            # requireApiVersion, and don't automatically add apiVersion to
            # clients created in the test suite.
            expansions["ORCHESTRATION_FILE"] = "versioned-api-testing.json"
            tasks = [
                f".test-standard .server-{v} .standalone-noauth-nossl"
                for v in get_versions_from("5.0")
            ]
        base_display_name = f"Stable API {test_type}"
        display_name = get_variant_name(base_display_name, host, **expansions)
        variant = create_variant(tasks, display_name, host=host, tags=tags, expansions=expansions)
        variants.append(variant)

    return variants


def create_green_framework_variants():
    variants = []
    host = DEFAULT_HOST
    for framework in ["gevent"]:
        tasks = [".test-standard .sync !.free-threaded"]
        expansions = dict(GREEN_FRAMEWORK=framework)
        display_name = get_variant_name(f"Green {framework.capitalize()}", host)
        variant = create_variant(tasks, display_name, host=host, expansions=expansions)
        variants.append(variant)
    return variants


def create_no_c_ext_variants():
    host = DEFAULT_HOST
    tasks = [".test-standard"]
    expansions = dict()
    handle_c_ext(C_EXTS[0], expansions)
    display_name = get_variant_name("No C Ext", host)
    return [create_variant(tasks, display_name, host=host, expansions=expansions)]


def create_disable_test_commands_variants():
    host = DEFAULT_HOST
    expansions = dict(AUTH="auth", SSL="ssl", DISABLE_TEST_COMMANDS="1")
    display_name = get_variant_name("Disable test commands", host)
    tasks = [".test-standard .server-latest"]
    return [create_variant(tasks, display_name, host=host, expansions=expansions)]


def create_test_numpy_tasks():
    tasks = []
    for python in MIN_MAX_PYTHON:
        tags = ["binary", "vector", f"python-{python}", "test-numpy"]
        vars = dict(UV_PYTHON=python)
        if python == MIN_MAX_PYTHON[-1]:
            tags.append("pr")
            vars["COVERAGE"] = "1"
        task_name = get_task_name("test-numpy", python=python, **vars)
        test_func = FunctionCall(func="test numpy", vars=vars)
        tasks.append(EvgTask(name=task_name, tags=tags, commands=[test_func]))
    return tasks


def create_test_numpy_variants() -> list[BuildVariant]:
    variants = []
    base_display_name = "Test Numpy"

    # Test a subset on each of the other platforms.
    for host_name in ("rhel8", "macos", "macos-arm64", "win64", "win32"):
        tasks = [".test-numpy"]
        host = HOSTS[host_name]
        tags = ["binary", "vector"]
        if host_name == "rhel8":
            tags.append("pr")
        expansions = dict()
        if host_name == "win32":
            expansions["IS_WIN32"] = "1"
        display_name = get_variant_name(base_display_name, host)
        variant = create_variant(tasks, display_name, host=host, tags=tags, expansions=expansions)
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
    expansions = dict(TEST_NAME="doctest")
    return [
        create_variant(
            [".test-non-standard .standalone-noauth-nossl"],
            get_variant_name("Doctests", host),
            host=host,
            expansions=expansions,
        )
    ]


def create_fuzz_variants():
    host = HOSTS["rhel8"]
    # Regression test on every PR.
    name = get_variant_name("Fuzz Regression", host)
    pr_variant = create_variant([".fuzz-regression"], name, host=host, tags=["pr"])
    # Fuzzing requires CPython on Linux/macOS; use a pinned CPython on RHEL8.
    name = get_variant_name("Fuzz", host)
    nightly = create_variant([".fuzz-nightly"], name, host=host, batchtime=BATCHTIME_DAY)
    return [pr_variant, nightly]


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
    # Patch-only variants (no batchtime): compare the C and Rust-backed
    # BSON codecs, one suite per variant so the suites run in parallel on
    # separate hosts (each task's swapped-order pairing must stay
    # sequential on one host — the PYTHON-6301 methodology). The perf host
    # pool (rhel90-dbx-perf-large) is where the other spikes' full-length
    # runs happened, so the numbers compare directly; the trade is that
    # this image ships neither perf nor valgrind, so the DeepDecoding
    # profiles are skipped. This does not touch the .perf suite, whose
    # shared HOSTS["perf"] assignment must not move: these are separate
    # patch-only variants on the same pool.
    host = HOSTS["perf"]
    return [
        create_variant(
            ["bson-codec-compare"],
            "BSON Codec Compare",
            host=host,
            patch_only=True,
            expansions=dict(SUITE="sync"),
        ),
        create_variant(
            ["bson-codec-compare-async"],
            "BSON Codec Compare Async",
            host=host,
            patch_only=True,
            expansions=dict(SUITE="async"),
        ),
    ]


def create_aws_auth_variants():
    variants = []

    for host_name in ["rhel8", "win64", "macos"]:
        expansions = dict()
        tasks = [".auth-aws"]
        tags = []
        if host_name == "macos":
            tasks = [".auth-aws !.auth-aws-web-identity !.auth-aws-ec2"]
            tags = ["pr"]
        elif host_name == "win64":
            tasks = [".auth-aws"]
        host = HOSTS[host_name]
        variant = create_variant(
            tasks,
            get_variant_name("Auth AWS", host),
            host=host,
            tags=tags,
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
            for sync in SYNCS:
                tasks.append(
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


def create_test_non_standard_tasks():
    """For variants that set a TEST_NAME."""
    tasks = []
    task_combos = set()
    # For each version and topology, rotate through the CPythons.
    # Only the sharded_cluster topology runs on PRs to keep patch build size manageable.
    for (version, topology), python in zip_cycle(list(product(ALL_VERSIONS, TOPOLOGIES)), CPYTHONS):
        task_combos.add((version, topology, python))
    # The pinned PR task: the max Python on MAX_VERSION, sharded cluster.
    task_combos.add((MAX_VERSION, "sharded_cluster", MAX_PYTHON))
    for version, topology, python in sorted(task_combos):
        pr = version == MAX_VERSION and topology == "sharded_cluster" and python == MAX_PYTHON
        auth, ssl = get_standard_auth_ssl(topology)
        tags = [
            "test-non-standard",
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
        elif pr or (version == "latest" and topology == "sharded_cluster"):
            expansions["COVERAGE"] = "1"
            tags.append("cov")
        name = get_task_name("test-non-standard", python=python, **expansions)
        server_func = FunctionCall(func="run server", vars=expansions)
        test_vars = expansions.copy()
        test_vars["UV_PYTHON"] = python
        test_func = FunctionCall(func="run tests", vars=test_vars)
        tasks.append(EvgTask(name=name, tags=tags, commands=[server_func, test_func]))
        # For each coverage task, also emit a non-coverage companion so that
        # macOS/Win64 encryption variants (which filter out .cov due to timeout
        # constraints) still have a "latest" task to activate in patch builds.
        if "cov" in tags:
            nc_expansions = {k: v for k, v in expansions.items() if k != "COVERAGE"}
            # Use a distinct primary tag so companions are not selected by existing
            # ".test-non-standard" selectors (e.g. load-balancer, PyOpenSSL variants).
            nc_tags = [
                "test-non-standard-no-cov" if t == "test-non-standard" else t
                for t in tags
                if t not in ("cov", "pr")
            ]
            nc_name = get_task_name("test-non-standard", python=python, **nc_expansions)
            nc_server_func = FunctionCall(func="run server", vars=nc_expansions)
            nc_test_vars = nc_expansions.copy()
            nc_test_vars["UV_PYTHON"] = python
            nc_test_func = FunctionCall(func="run tests", vars=nc_test_vars)
            tasks.append(
                EvgTask(name=nc_name, tags=nc_tags, commands=[nc_server_func, nc_test_func])
            )
    return tasks


def create_string_query_preview_tasks():
    """Tasks for the preview Queryable Encryption string query types.

    The preview query types need a server that is at least 8.2 and older than
    9.0, and ALL_VERSIONS jumps straight from 8.0 to 9.0, so they have nowhere
    to run without a dedicated task. setup_tests.py pins the released
    pymongocrypt for 8.x, which bundles a libmongocrypt still carrying the
    preview types.
    """
    python = CPYTHONS[-1]
    topology = "replica_set"
    auth, ssl = get_standard_auth_ssl(topology)
    expansions = dict(AUTH=auth, SSL=ssl, TOPOLOGY=topology, VERSION="8.2")
    tags = [
        "test-string-query-preview",
        "server-8.2",
        f"python-{python}",
        f"{topology}-{auth}-{ssl}",
        auth,
    ]
    name = get_task_name("test-string-query-preview", python=python, **expansions)
    server_func = FunctionCall(func="run server", vars=expansions)
    test_vars = expansions.copy()
    test_vars["UV_PYTHON"] = python
    test_func = FunctionCall(func="run tests", vars=test_vars)
    return [EvgTask(name=name, tags=tags, commands=[server_func, test_func])]


def create_test_standard_auth_tasks():
    """We only use auth on sharded clusters"""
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


def create_standard_tasks():
    """For variants that do not set a TEST_NAME."""
    tasks = []
    task_combos = set()
    # For each python and topology and sync/async, rotate through the the versions.
    for (python, topology, sync), rotated in zip_cycle(
        list(product(CPYTHONS, TOPOLOGIES, SYNCS)), ALL_VERSIONS
    ):
        # PR tasks pin to the Python boundaries on MAX_VERSION; the rotation
        # keeps running every combination on its rotated server version.
        pr = (
            (python == MIN_PYTHON and topology == "standalone" and sync == "async")
            or (python == MAX_PYTHON and topology == "replica_set" and sync == "async")
            or (python == FREE_THREADED_PYTHON and topology == "sharded_cluster" and sync == "sync")
        )
        task_combos.add((rotated, topology, python, sync, False))
        if pr:
            task_combos.add((MAX_VERSION, topology, python, sync, True))

    # A pinned combo can collide with a rotated one on MAX_VERSION; keep the pinned (pr) task.
    combos = {combo[:4]: combo for combo in sorted(task_combos)}
    for version, topology, python, sync, pr in combos.values():
        auth, ssl = get_standard_auth_ssl(topology)
        tags = [
            "test-standard",
            f"server-{version}",
            f"python-{python}",
            f"{topology}-{auth}-{ssl}",
            sync,
        ]
        if "t" in python:
            tags.append("free-threaded")
        if pr:
            tags.append("pr")
        expansions = dict(AUTH=auth, SSL=ssl, TOPOLOGY=topology, VERSION=version)
        if python == ALL_PYTHONS[0]:
            expansions["TEST_MIN_DEPS"] = "1"
        if pr or (version == "latest" and python != ALL_PYTHONS[0]):
            expansions["COVERAGE"] = "1"
        name = get_task_name("test-standard", python=python, sync=sync, **expansions)
        server_func = FunctionCall(func="run server", vars=expansions)
        test_vars = expansions.copy()
        test_vars["UV_PYTHON"] = python
        test_vars["TEST_NAME"] = f"default_{sync}"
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

    # Time-boxed fuzzing against the generated seed corpus.
    tags = ["fuzz", "fuzz-nightly"]
    test_vars = dict(TEST_NAME="fuzz", SUB_TEST_NAME="fuzz", UV_PYTHON="3.13")
    test_func = FunctionCall(func="run tests", vars=test_vars)
    tasks.append(EvgTask(name="fuzz", tags=tags, commands=[test_func]))
    return tasks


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
            tags.append("pr")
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


def create_bson_codec_compare_tasks():
    """Compare BSON codec throughput: C extension vs the Rust-backed codec."""
    # One task per suite (the script's swapped-order pairing is sequential
    # on a single host, so the suites are the parallel unit — the
    # PYTHON-6301 methodology): sync runs the BSON micro-benchmarks and the
    # sync client suite, async the async client suite. The budgets are
    # scaled from the spike's full-length runs (sync ~2.5h, async
    # ~4.5-5.5h).
    #
    # SSL and TOPOLOGY are baked into the run server function's vars to
    # match the spike methodology's server (TLS on a replica set), so the
    # numbers compare directly with the other spikes. Baking is the only
    # honest mechanism — the run server function's vars override patch
    # parameters, so a --param SSL=ssl would silently start a plaintext
    # server (6b2177a5's log printed SSL='nossl' and benchmarked against
    # basic.json).
    server_vars = dict(
        VERSION="v8.0-perf",
        SSL="ssl",
        TOPOLOGY="replica_set",
        UV_PYTHON=PERF_PYTHON_VERSION,
        UV_PYTHON_PREFERENCE="only-managed",
    )
    # The script drives uv itself (setup-tests.sh + the benchmark runs), so
    # the pinned-uv variables must be in its environment (the script sources
    # setup-dev-env.sh to put the pinned uv first on PATH). SSL flips
    # setup_tests.py's TLS env (CLIENT_PEM/CA_PEM); SUITE picks the module.
    include = ["UV_PYTHON", "UV_PYTHON_PREFERENCE", "SSL", "SUITE"]
    # Upload the result files with s3.put: attach.artifacts would instead
    # parse each listed file as a JSON manifest of {name, link} entries,
    # which the benchmark data and markdown comparison are not.
    return [
        EvgTask(
            name="bson-codec-compare" if suite == "sync" else "bson-codec-compare-async",
            tags=["bson-codec-compare"],
            exec_timeout_secs=timeout,
            commands=[
                FunctionCall(func="run server", vars=server_vars.copy()),
                get_subprocess_exec(
                    include_expansions_in_env=include,
                    args=[".evergreen/scripts/bson_codec_compare.sh"],
                ),
                FunctionCall(func="upload bson compare artifacts"),
            ],
        )
        for suite, timeout in [("sync", 14400), ("async", 28800)]
    ]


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


def create_upload_mo_artifacts_func():
    include = ["./**.core", "./**.mdmp"]  # Windows: minidumps
    archive_cmd = archive_targz_pack(target="mongo-coredumps.tgz", source_dir="./", include=include)
    display_name = "Core Dumps - Execution"
    remote_file = "${build_variant}/${revision}/${version_id}/${build_id}/coredumps/${task_id}-${execution}-mongodb-coredumps.tar.gz"
    s3_dumps = get_s3_put(
        local_file="mongo-coredumps.tgz", remote_file=remote_file, display_name=display_name
    )
    display_name = "drivers-tools-logs.tar.gz"
    remote_file = "${build_variant}/${revision}/${version_id}/${build_id}/logs/${task_id}-${execution}-drivers-tools-logs.tar.gz"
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
        "FUZZ_MAX_TIME",
    ]
    args = [".evergreen/just.sh", "setup-tests", "${TEST_NAME}", "${SUB_TEST_NAME}"]
    setup_cmd = get_subprocess_exec(include_expansions_in_env=includes, args=args)
    test_cmd = get_subprocess_exec(args=[".evergreen/just.sh", "run-tests"])
    return "run tests", [setup_cmd, test_cmd]


def create_test_numpy_func():
    includes = ["UV_PYTHON", "COVERAGE"]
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
