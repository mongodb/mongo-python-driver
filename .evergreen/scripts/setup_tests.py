from __future__ import annotations

import base64
import hashlib
import os
import platform
import shutil
import stat
import subprocess
import sys
import zipfile
from pathlib import Path
from urllib import request

from utils import (
    DRIVERS_TOOLS,
    ENV_FILE,
    HERE,
    LOGGER,
    PERF_PYTHON_VERSION,
    PLATFORM,
    ROOT,
    SANITIZER_PYTHON,
    TEST_SUITE_MAP,
    Distro,
    check_drivers_tools,
    get_test_options,
    read_env,
    run_command,
    shell_escape,
    write_env,
)

# Passthrough environment variables.
PASS_THROUGH_ENV = [
    "GREEN_FRAMEWORK",
    "NO_EXT",
    "MONGODB_API_VERSION",
    "DEBUG_LOG",
    "UV_PYTHON",
    "UV_PYTHON_SEARCH_PATH",
    "UV_PYTHON_PREFERENCE",
    "REQUIRE_FIPS",
    "IS_WIN32",
    "FUZZ_MAX_TIME",
]

# Map the test name to test extra.
EXTRAS_MAP = {
    "auth_aws": "aws",
    "auth_oidc": "aws",
    "encryption": "encryption",
    "enterprise_auth": "gssapi",
    "kms": "encryption",
    "ocsp": "ocsp",
    "pyopenssl": "ocsp",
}


# Map the test name to test group.
GROUP_MAP = dict(fuzz="fuzz", mockupdb="mockupdb", perf="perf")

# The test files run under ASan/UBSan (PYTHON-6048, PYTHON-6285). They
# exercise the buffer-protocol acquisition path in bson/_cbsonmodule.c
# (_get_buffer/_prepare_input_buffer), the wire-message builders in
# pymongo/_cmessagemodule.c (_op_msg, _batched_op_msg,
# _encode_batched_write_command), and the hostile-input and boundary tests
# driving the decoder and builders directly.
SANITIZER_FILES = [
    "test/test_bson.py",
    "test/test_message.py",
    "test/test_raw_bson.py",
    "test/test_raw_bson_shared.py",
    "test/test_client.py",
]

# The libmongocrypt release used when LIBMONGOCRYPT_URL is not set. Must be at
# least 1.21.0; the beta preview string query types were removed in 1.21.0
# (MONGOCRYPT-938).
LIBMONGOCRYPT_VERSION = "1.21.0"


def is_set(var: str) -> bool:
    value = os.environ.get(var, "")
    return len(value.strip()) > 0


def get_distro() -> Distro:
    name = ""
    version_id = ""
    arch = platform.machine()
    with open("/etc/os-release") as fid:
        for line in fid:
            line = line.replace('"', "")  # noqa: PLW2901
            if line.startswith("NAME="):
                _, _, name = line.strip().partition("=")
            if line.startswith("VERSION_ID="):
                _, _, version_id = line.strip().partition("=")
    return Distro(name=name, version_id=version_id, arch=arch)


def get_libmongocrypt_target() -> str:
    """Return the libmongocrypt release asset target for this platform.

    These are the names used by the signed release assets on GitHub, which are
    keyed by libc flavor rather than by distro (MONGOCRYPT-838 moved the
    per-variant release builds to a restricted bucket).
    """
    if PLATFORM == "windows":
        return "windows-x86_64"
    if PLATFORM == "darwin":
        return "macos-universal"

    distro = get_distro()
    arch = distro.arch
    if arch in ("aarch64", "arm64"):
        arch = "arm64"
    elif arch in ("x86_64", "amd64"):
        arch = "x86_64"

    # Alpine and other musl distros need the musl build.
    if "Alpine" in distro.name:
        if arch not in ("x86_64", "arm64"):
            raise ValueError(f"No musl libmongocrypt build for architecture {distro.arch}!")
        return f"linux-{arch}-musl_1_2-nocrypto"

    libc = {
        "x86_64": "glibc_2_7",
        "arm64": "glibc_2_17",
        "ppc64le": "glibc_2_17",
        "s390x": "glibc_2_7",
    }.get(arch)
    if libc is None:
        raise ValueError(f"No libmongocrypt build for architecture {distro.arch}!")
    return f"linux-{arch}-{libc}-nocrypto"


def setup_libmongocrypt():
    if PLATFORM == "windows" and is_set("TEST_FLE_GCP_AUTO"):
        # PYTHON-2808 Ensure this machine has the CA cert for google KMS.
        run_command('powershell.exe "Invoke-WebRequest -URI https://oauth2.googleapis.com/"')

    if is_set("LIBMONGOCRYPT_URL"):
        url = os.environ["LIBMONGOCRYPT_URL"]
    else:
        version = os.environ.get("LIBMONGOCRYPT_VERSION", LIBMONGOCRYPT_VERSION)
        target = get_libmongocrypt_target()
        url = (
            f"https://github.com/mongodb/libmongocrypt/releases/download/"
            f"{version}/libmongocrypt-{target}-{version}.tar.gz"
        )

    shutil.rmtree(HERE / "libmongocrypt", ignore_errors=True)

    LOGGER.info(f"Fetching {url}...")
    with request.urlopen(request.Request(url), timeout=15.0) as response:  # noqa: S310
        if response.status == 200:
            with Path("libmongocrypt.tar.gz").open("wb") as f:
                f.write(response.read())
            Path("libmongocrypt").mkdir()
            run_command("tar -xzf libmongocrypt.tar.gz -C libmongocrypt")
    LOGGER.info(f"Fetching {url}... done.")

    run_command("ls -la libmongocrypt")

    if PLATFORM == "windows":
        # libmongocrypt's windows dll is not marked executable. Use Path.chmod
        # rather than shelling out: the bundled POSIX chmod cannot resolve the
        # drive-lettered absolute path that get_libmongocrypt_base() returns.
        dll = get_libmongocrypt_base() / "bin/mongocrypt.dll"
        dll.chmod(dll.stat().st_mode | stat.S_IEXEC)


def get_libmongocrypt_base() -> Path:
    """Return the root of the extracted libmongocrypt archive.

    The signed release archives put ``lib/`` at the archive root, while the
    older master builds nested everything under ``nocrypto/``.
    """
    base = ROOT / "libmongocrypt"
    if (base / "nocrypto").exists():
        return base / "nocrypto"
    return base


def load_config_from_file(path: str | Path) -> dict[str, str]:
    config = read_env(path)
    for key, value in config.items():
        write_env(key, value)
    return config


def ensure_openssl3() -> None:
    """Build a local OpenSSL 3 when the system library is older (PYTHON-6167).

    cryptography 47+ refuses OpenSSL 1.1.x.
    """
    if PLATFORM != "linux":
        return
    openssl = shutil.which("openssl")
    if openssl:
        version = subprocess.run(  # noqa: S603
            [openssl, "version"], capture_output=True, text=True, check=True
        ).stdout.split()[1]
        if int(version.split(".")[0]) >= 3:
            return
    LOGGER.info("No system OpenSSL 3: building one into the drivers-evergreen-tools prefix...")
    env = subprocess.run(  # noqa: S603
        [
            "/bin/bash",
            "-c",
            '. "$1" >/dev/null && env',
            "bash",
            f"{DRIVERS_TOOLS}/.evergreen/install-openssl3.sh",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    for line in env.splitlines():
        name, _, value = line.partition("=")
        if name in ("OPENSSL_DIR", "LD_LIBRARY_PATH"):
            os.environ[name] = value
            write_env(name, value)


def get_secrets(name: str) -> dict[str, str]:
    secrets_dir = Path(f"{DRIVERS_TOOLS}/.evergreen/secrets_handling")
    run_command(f"bash {secrets_dir.as_posix()}/setup-secrets.sh {name}", cwd=secrets_dir)
    return load_config_from_file(secrets_dir / "secrets-export.sh")


def handle_test_env() -> None:
    opts, _ = get_test_options("Set up the test environment and services.")
    test_name = opts.test_name
    sub_test_name = opts.sub_test_name
    AUTH = "auth" if opts.auth else "noauth"
    SSL = "ssl" if opts.ssl else "nossl"
    TEST_ARGS = ""

    # Start compiling the args we'll pass to uv.
    UV_ARGS = ["--extra test --no-group dev"]

    # If USE_ACTIVE_VENV is set, add --active to UV_ARGS so run-tests.sh uses the active venv.
    if is_set("USE_ACTIVE_VENV"):
        UV_ARGS.append("--active")

    test_title = test_name
    if sub_test_name:
        test_title += f" {sub_test_name}"

    # Create the test env file with the initial set of values.
    with ENV_FILE.open("w", newline="\n") as fid:
        fid.write("#!/usr/bin/env bash\n")
        fid.write("set +x\n")
    ENV_FILE.chmod(ENV_FILE.stat().st_mode | stat.S_IEXEC)

    write_env("PIP_QUIET")  # Quiet by default.
    write_env("PIP_PREFER_BINARY")  # Prefer binary dists by default.

    # Set an environment variable for the test name and sub test name.
    write_env(f"TEST_{test_name.upper()}")
    write_env("TEST_NAME", test_name)
    write_env("SUB_TEST_NAME", sub_test_name)

    # Handle pass through env vars.
    for var in PASS_THROUGH_ENV:
        if is_set(var) or getattr(opts, var.lower(), ""):
            write_env(var, os.environ.get(var, getattr(opts, var.lower(), "")))

    if extra := EXTRAS_MAP.get(test_name, ""):
        UV_ARGS.append(f"--extra {extra}")

    if group := GROUP_MAP.get(test_name, ""):
        UV_ARGS.append(f"--group {group}")

    if opts.test_min_deps:
        UV_ARGS.append("--resolution=lowest-direct")

    if test_name == "auth_oidc":
        from oidc_tester import setup_oidc

        config = setup_oidc(sub_test_name)
        if not config:
            AUTH = "noauth"

    if test_name in ["aws_lambda", "search_index"]:
        env = os.environ.copy()
        env["MONGODB_VERSION"] = "7.0"
        env["LAMBDA_STACK_NAME"] = "dbx-python-lambda"
        write_env("LAMBDA_STACK_NAME", env["LAMBDA_STACK_NAME"])
        run_command(
            f"bash {DRIVERS_TOOLS}/.evergreen/atlas/setup-atlas-cluster.sh",
            env=env,
            cwd=DRIVERS_TOOLS,
        )

    if test_name == "search_index":
        AUTH = "auth"

    if test_name == "ocsp":
        SSL = "ssl"

    write_env("AUTH", AUTH)
    write_env("SSL", SSL)
    LOGGER.info(f"Setting up '{test_title}' with {AUTH=} and {SSL=}...")

    if test_name == "aws_lambda":
        UV_ARGS.append("--group pip")
        # Store AWS creds if they were given.
        if "AWS_ACCESS_KEY_ID" in os.environ:
            for key in ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"]:
                if key in os.environ:
                    write_env(key, os.environ[key])

    if AUTH != "noauth":
        if test_name == "auth_oidc":
            DB_USER = config["OIDC_ADMIN_USER"]
            DB_PASSWORD = config["OIDC_ADMIN_PWD"]
        elif test_name == "search_index":
            config = read_env(f"{DRIVERS_TOOLS}/.evergreen/atlas/secrets-export.sh")
            DB_USER = config["DRIVERS_ATLAS_LAMBDA_USER"]
            DB_PASSWORD = config["DRIVERS_ATLAS_LAMBDA_PASSWORD"]
            write_env("MONGODB_URI", config["MONGODB_URI"])
        else:
            DB_USER = "bob"
            DB_PASSWORD = "pwd123"  # noqa: S105
        write_env("DB_USER", DB_USER)
        write_env("DB_PASSWORD", DB_PASSWORD)
        LOGGER.info("Added auth, DB_USER: %s", DB_USER)

    if is_set("MONGODB_URI"):
        write_env("PYMONGO_MUST_CONNECT", "true")

    if opts.disable_test_commands:
        write_env("PYMONGO_DISABLE_TEST_COMMANDS", "1")

    if test_name == "enterprise_auth":
        config = get_secrets("drivers/enterprise_auth")
        if PLATFORM == "windows":
            LOGGER.info("Setting GSSAPI_PASS")
            write_env("GSSAPI_PASS", config["SASL_PASS"])
            write_env("GSSAPI_CANONICALIZE", "true")
        else:
            # BUILD-3830
            krb_conf = ROOT / ".evergreen/krb5.conf.empty"
            krb_conf.touch()
            write_env("KRB5_CONFIG", krb_conf)
            LOGGER.info("Writing keytab")
            # Python 3.15 rejects unpadded base64 by default; padded=False
            # accepts it, and older Pythons need the padding added explicitly.
            keytab_b64 = "".join(config["KEYTAB_BASE64"].split())
            try:
                keytab = base64.b64decode(keytab_b64, padded=False)
            except TypeError:
                keytab = base64.b64decode(keytab_b64 + "=" * (-len(keytab_b64) % 4))
            keytab_file = ROOT / ".evergreen/drivers.keytab"
            with keytab_file.open("wb") as fid:
                fid.write(keytab)
            principal = config["PRINCIPAL"]
            LOGGER.info("Running kinit")
            os.environ["KRB5_CONFIG"] = str(krb_conf)
            cmd = f"kinit -k -t {keytab_file} -p {principal}"
            run_command(cmd)

        LOGGER.info("Setting GSSAPI variables")
        write_env("GSSAPI_HOST", config["SASL_HOST"])
        write_env("GSSAPI_PORT", config["SASL_PORT"])
        write_env("GSSAPI_PRINCIPAL", config["PRINCIPAL"])
        write_env("SASL_HOST", config["SASL_HOST"])

    if test_name == "doctest":
        UV_ARGS.append("--extra docs")

    if test_name == "load_balancer":
        SINGLE_MONGOS_LB_URI = os.environ.get(
            "SINGLE_MONGOS_LB_URI", "mongodb://127.0.0.1:8000/?loadBalanced=true"
        )
        MULTI_MONGOS_LB_URI = os.environ.get(
            "MULTI_MONGOS_LB_URI", "mongodb://127.0.0.1:8001/?loadBalanced=true"
        )
        if SSL != "nossl":
            SINGLE_MONGOS_LB_URI += "&tls=true"
            MULTI_MONGOS_LB_URI += "&tls=true"
        write_env("SINGLE_MONGOS_LB_URI", SINGLE_MONGOS_LB_URI)
        write_env("MULTI_MONGOS_LB_URI", MULTI_MONGOS_LB_URI)
        check_drivers_tools()
        cmd = f'bash "{DRIVERS_TOOLS}/.evergreen/run-load-balancer.sh" start'
        run_command(cmd)

    if test_name == "ocsp":
        if sub_test_name:
            os.environ["OCSP_SERVER_TYPE"] = sub_test_name
        for name in ["OCSP_SERVER_TYPE", "ORCHESTRATION_FILE"]:
            if name not in os.environ:
                raise ValueError(f"Please set {name}")

        server_type = os.environ["OCSP_SERVER_TYPE"]
        orch_file = os.environ["ORCHESTRATION_FILE"]
        ocsp_algo = orch_file.split("-")[0]
        if server_type == "no-responder":
            tls_should_succeed = "false" if "mustStaple-disableStapling" in orch_file else "true"
        else:
            tls_should_succeed = "true" if "valid" in server_type else "false"

        write_env("OCSP_TLS_SHOULD_SUCCEED", tls_should_succeed)
        write_env("CA_FILE", f"{DRIVERS_TOOLS}/.evergreen/ocsp/{ocsp_algo}/ca.pem")

        if server_type != "no-responder":
            env = os.environ.copy()
            env["SERVER_TYPE"] = server_type
            env["OCSP_ALGORITHM"] = ocsp_algo
            run_command(f"bash {DRIVERS_TOOLS}/.evergreen/ocsp/setup.sh", env=env)

        # The mock OCSP responder MUST BE started before the mongod as the mongod expects that
        # a responder will be available upon startup.
        # Default to the newest stable release; the "latest" nightly build is
        # downloaded from a private S3 bucket and needs AWS credentials.
        version = os.environ.get("VERSION", "latest-stable")
        cmd = [
            "bash",
            f"{DRIVERS_TOOLS}/.evergreen/run-mongodb.sh",
            "start",
            "--ssl",
            "--version",
            version,
        ]
        if opts.verbose:
            cmd.append("-v")
        elif opts.quiet:
            cmd.append("-q")
        run_command(cmd, cwd=DRIVERS_TOOLS)

    if SSL != "nossl":
        check_drivers_tools()
        write_env("CLIENT_PEM", f"{DRIVERS_TOOLS}/.evergreen/x509gen/client.pem")
        write_env("CA_PEM", f"{DRIVERS_TOOLS}/.evergreen/x509gen/ca.pem")

    compressors = os.environ.get("COMPRESSORS") or opts.compressor
    if compressors == "snappy":
        UV_ARGS.append("--extra snappy")
    elif compressors == "zstd":
        UV_ARGS.append("--extra zstd")

    if test_name in ["encryption", "kms"]:
        # The GA string query types need libmongocrypt 1.19.0+ and the beta
        # preview query types were removed in 1.21.0 (PYTHON-5959), so always
        # use the master pymongocrypt build against the pinned libmongocrypt
        # rather than the lib bundled in the released wheel.
        # Check for libmongocrypt download.
        if not (ROOT / "libmongocrypt").exists():
            setup_libmongocrypt()

        if not opts.test_min_deps:
            UV_ARGS.append(
                "--with pymongocrypt@git+https://github.com/mongodb/libmongocrypt@master#subdirectory=bindings/python"
            )

        # Use the nocrypto build to avoid dependency issues with older windows/python versions.
        BASE = get_libmongocrypt_base()
        if PLATFORM == "linux":
            if (BASE / "lib/libmongocrypt.so").exists():
                PYMONGOCRYPT_LIB = BASE / "lib/libmongocrypt.so"
            else:
                PYMONGOCRYPT_LIB = BASE / "lib64/libmongocrypt.so"
        elif PLATFORM == "darwin":
            PYMONGOCRYPT_LIB = BASE / "lib/libmongocrypt.dylib"
        else:
            PYMONGOCRYPT_LIB = BASE / "bin/mongocrypt.dll"
        if not PYMONGOCRYPT_LIB.exists():
            raise RuntimeError("Cannot find libmongocrypt shared object file")
        write_env("PYMONGOCRYPT_LIB", PYMONGOCRYPT_LIB.as_posix())
        # PATH is updated by configure-env.sh for access to mongocryptd.

    if test_name == "encryption":
        check_drivers_tools()
        csfle_dir = Path(f"{DRIVERS_TOOLS}/.evergreen/csfle")
        # Opt in to corporate Azure credentials (DRIVERS-3392)
        os.environ["FLE_AZURE_USE_CORPORATE"] = "YES"
        run_command(f"bash {csfle_dir.as_posix()}/setup-secrets.sh", cwd=csfle_dir)
        load_config_from_file(csfle_dir / "secrets-export.sh")
        run_command(f"bash {csfle_dir.as_posix()}/start-servers.sh")

    if sub_test_name == "pyopenssl":
        UV_ARGS.append("--extra ocsp")

    if test_name == "encryption" or sub_test_name == "pyopenssl":
        # The free-threaded cells build cryptography from source, which
        # refuses OpenSSL 1.1: build OpenSSL 3 on Linux (PYTHON-6167).
        if "t" in os.environ.get("UV_PYTHON", ""):
            ensure_openssl3()

    if opts.crypt_shared:
        # The tests run their crypt_shared cases only when this is set.
        write_env("TEST_CRYPT_SHARED", "1")
        config = read_env(f"{DRIVERS_TOOLS}/mo-expansion.sh")
        CRYPT_SHARED_DIR = Path(config["CRYPT_SHARED_LIB_PATH"]).parent.as_posix()
        LOGGER.info("Using crypt_shared_dir %s", CRYPT_SHARED_DIR)
        # The trailing expansions must stay live; escape the literal prefix.
        escaped_dir = shell_escape(CRYPT_SHARED_DIR)
        if PLATFORM == "windows":
            write_env("PATH", f"{escaped_dir}:$PATH", escape=False)
        else:
            write_env(
                "DYLD_FALLBACK_LIBRARY_PATH",
                f"{escaped_dir}:${{DYLD_FALLBACK_LIBRARY_PATH:-}}",
                escape=False,
            )
            write_env("LD_LIBRARY_PATH", f"{escaped_dir}:${{LD_LIBRARY_PATH:-}}", escape=False)

    if test_name == "kms":
        from kms_tester import setup_kms

        setup_kms(sub_test_name)

    if test_name == "auth_aws" and sub_test_name != "ecs-remote":
        auth_aws_dir = f"{DRIVERS_TOOLS}/.evergreen/auth_aws"
        if "AWS_ROLE_SESSION_NAME" in os.environ:
            write_env("AWS_ROLE_SESSION_NAME")
        if sub_test_name != "ecs":
            aws_setup = f"{auth_aws_dir}/aws_setup.sh"
            run_command(f"bash {aws_setup} {sub_test_name}")
            creds = read_env(f"{auth_aws_dir}/test-env.sh")
            for name, value in creds.items():
                write_env(name, value)
        else:
            run_command(f"bash {auth_aws_dir}/setup-secrets.sh")

    if test_name == "atlas_connect":
        secrets = get_secrets("drivers/atlas_connect")

        # Write file with Atlas X509 client certificate:
        decoded = base64.b64decode(secrets["ATLAS_X509_DEV_CERT_BASE64"]).decode("utf8")
        cert_file = ROOT / ".evergreen/atlas_x509_dev_client_certificate.pem"
        with cert_file.open("w") as file:
            file.write(decoded)
        write_env(
            "ATLAS_X509_DEV_WITH_CERT",
            secrets["ATLAS_X509_DEV"] + "&tlsCertificateKeyFile=" + str(cert_file),
        )

        # We do not want the default client_context to be initialized.
        write_env("DISABLE_CONTEXT")

    if test_name == "sfp":
        secrets = get_secrets("drivers/sfp")

        # Write file with SFP Atlas X509 client certificate:
        decoded = base64.b64decode(secrets["SFP_ATLAS_X509_BASE64"]).decode("utf8")
        cert_file = ROOT / ".evergreen/atlas_x509_sfp_client_certificate.pem"
        with cert_file.open("w") as file:
            file.write(decoded)
        write_env("SFP_ATLAS_X509_CERT", str(cert_file))

        # We do not want the default client_context to be initialized.
        write_env("DISABLE_CONTEXT")

    if test_name == "numpy":
        UV_ARGS.append("--with numpy")

    if test_name == "perf":
        data_dir = ROOT / "specifications/source/benchmarking/data"
        if not data_dir.exists():
            run_command("git clone --depth 1 https://github.com/mongodb/specifications.git")
            run_command("tar xf extended_bson.tgz", cwd=data_dir)
            run_command("tar xf parallel.tgz", cwd=data_dir)
            run_command("tar xf single_and_multi_document.tgz", cwd=data_dir)
        write_env("TEST_PATH", str(data_dir))
        write_env("OUTPUT_FILE", str(ROOT / "results.json"))
        # The toolchain build may be this same patch version but is not
        # optimized, which regressed CPU-bound benchmarks (PYTHON-6135).
        # Perf variants pin the interpreter through their UV_PYTHON
        # expansion (e.g. "3.14t" for the native-stack free-threaded arm,
        # PYTHON-6301); fall back to the perf default when unset.
        python_version = os.environ.get("UV_PYTHON") or PERF_PYTHON_VERSION
        write_env("UV_PYTHON", python_version)
        write_env("UV_PYTHON_PREFERENCE", "only-managed")
        with ENV_FILE.open("a", newline="\n") as fid:
            fid.write("unset UV_PYTHON_SEARCH_PATH\n")

        UV_ARGS.append(f"--python={python_version}")

        # PYTHON-4769 Run perf_test.py directly otherwise pytest's test collection negatively
        # affects the benchmark results.
        if sub_test_name == "sync":
            TEST_ARGS = f"test/performance/perf_test.py {TEST_ARGS}"
        else:
            TEST_ARGS = f"test/performance/async_perf_test.py {TEST_ARGS}"

    if test_name == "fuzz":
        # Build the seed corpus from the vendored spec data. Regression runs
        # run it too.
        scratch_dir = ROOT / "fuzz-scratch"
        shutil.rmtree(scratch_dir, ignore_errors=True)
        corpus_dir = scratch_dir / "corpus"
        corpus_dir.mkdir(parents=True)
        zip_path = scratch_dir / "corpus-seed.zip"
        run_command(
            f"{sys.executable} fuzz/build_corpus.py {zip_path} "
            f"--data-dir {ROOT / 'test' / 'bson_corpus'}"
        )
        with zipfile.ZipFile(zip_path) as zf:
            zf.extractall(corpus_dir)
        zip_path.unlink()
        if sub_test_name == "fuzz":
            # PYTHON-6178 Also seed from the committed corpus of previously
            # captured inputs, so the nightly and weekly runs build on prior
            # discoveries instead of the spec seeds alone. Regression runs
            # (PRs) keep running only the reproducers and the spec seed
            # corpus.
            committed_dir = ROOT / "fuzz" / "corpus"
            if committed_dir.is_dir():
                for path in sorted(committed_dir.iterdir()):
                    if path.name.startswith("."):
                        continue
                    shutil.copyfile(path, corpus_dir / path.name)
        # Manifest of every input this run starts from; capture_corpus.py
        # treats these digests as already-known, so only units the fuzzer
        # discovered during the run get captured.
        with open(scratch_dir / "baseline.txt", "w", encoding="utf-8") as fp:
            for path in sorted(corpus_dir.iterdir()):
                if path.is_file():
                    fp.write(hashlib.sha256(path.read_bytes()).hexdigest() + "\n")
        write_env("FUZZ_CORPUS_DIR", str(corpus_dir))

    if test_name == "sanitizer":
        if PLATFORM != "linux":
            raise RuntimeError("The sanitizer tests require the Linux Python toolchain.")
        if not Path(SANITIZER_PYTHON).is_file():
            raise RuntimeError(
                f"Sanitizer interpreter not found at {SANITIZER_PYTHON}; "
                "the task must run on a host with the ASan/UBSan toolchain Python."
            )
        # Clear stale C artifacts: build_ext reuses them by mtime, and a
        # plain same-version CPython build shares the ABI tag.
        shutil.rmtree(ROOT / "build", ignore_errors=True)
        for pkg in ["bson", "pymongo"]:
            for ext in (ROOT / pkg).glob("*.so"):
                ext.unlink()
        # Build and run against the ASan/UBSan-instrumented toolchain CPython,
        # and fail loudly rather than silently skip the C extension build.
        write_env("UV_PYTHON", SANITIZER_PYTHON)
        write_env("PYMONGO_C_EXT_MUST_BUILD")
        # -fno-sanitize=function: the toolchain interpreter's UBSan runtime
        # predates the image's clang, whose function check references a
        # handler the runtime does not provide (PYTHON-6167).
        write_env(
            "CFLAGS",
            "-fsanitize=address,undefined -fno-sanitize=function -fno-omit-frame-pointer -g -O1",
        )
        write_env("LDFLAGS", "-fsanitize=address,undefined")
        # CPython's pymalloc trips LeakSanitizer with false positives.
        write_env("ASAN_OPTIONS", "detect_leaks=0")
        # UBSan only warns by default; make undefined behavior fail the task.
        write_env("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        # The toolchain interpreter self-initializes the sanitizer runtimes,
        # so no LD_PRELOAD: gcc's libasan.so is a linker script that ld.so
        # cannot preload, and preloading a mismatched runtime would mix two
        # sanitizers in one process.
        # -s: with halt_on_error=1, a sanitizer failure exits the interpreter
        # before pytest replays captured stderr, losing the report and trace.
        TEST_ARGS = "-s " + " ".join(SANITIZER_FILES) + " " + TEST_ARGS

    # Add coverage if requested.
    if opts.cov:
        # Keep in sync with combine-coverage.sh.
        # coverage >=5 is needed for relative_files=true.
        UV_ARGS.append("--group coverage")
        write_env("COVERAGE")

    if opts.green_framework:
        framework = opts.green_framework or os.environ["GREEN_FRAMEWORK"]
        UV_ARGS.append(f"--group {framework}")

    else:
        TEST_ARGS = f"-v --durations=5 {TEST_ARGS}"
        TEST_SUITE = TEST_SUITE_MAP.get(test_name)
        if TEST_SUITE:
            TEST_ARGS = f"-m {TEST_SUITE} {TEST_ARGS}"
        # Suites sharing one pytest marker across test/ and test/asynchronous/
        # select the sync or async half by path when SYNC is set.
        if opts.sync == "async":
            TEST_ARGS = f"test/asynchronous {TEST_ARGS}"
        elif opts.sync == "sync":
            TEST_ARGS = f"--ignore=test/asynchronous {TEST_ARGS}"

    # pytest>=9.2 caches rewritten modules as hash-based pycs; importlib
    # rejects them on FIPS hosts (PYTHON-6287).
    if is_set("REQUIRE_FIPS"):
        TEST_ARGS = f"--assert=plain {TEST_ARGS}"

    write_env("TEST_ARGS", TEST_ARGS)
    write_env("UV_ARGS", " ".join(UV_ARGS))

    LOGGER.info(f"Setting up test '{test_title}' with {AUTH=} and {SSL=}... done.")


if __name__ == "__main__":
    handle_test_env()
