# Rust Core Spike (PYTHON-6301): reproducible setup

This branch combines the two Rust prototypes and runs the standard
PyMongo benchmark suites against the fully Rust-backed stack: the FFI
driver core (`libmongodb`) and the Rust-backed BSON codec (`_rbson`).
No C extensions are used on the native path. See `BENCHMARK_RESULTS.md`
for the methodology, the native-arm coverage, the measured FFI call
overhead, and the go/no-go plan.

**PYTHON-6314 supersedes the FFI half of this spike.** The successor
branch replaces the cffi/`libmongodb` layer with PyO3 bindings to the
released Rust driver (`rust/driver/`, module `_rdriver`) and keeps
`_rbson` unchanged. `NATIVE_STACK_README.md` on the PYTHON-6314 branch
is the current reproduction guide. This document records the PYTHON-6301
FFI work the comparison's third arm measures.
