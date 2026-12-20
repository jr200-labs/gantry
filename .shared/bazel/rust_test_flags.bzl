"""Compiler options for Rust test executables used in optimized build modes."""

def unoptimized_rust_test_flags():
    """Skip optimization of a test executable in optimized builds."""
    return select({
        Label("//.shared/bazel:optimized_build"): [
            "-Copt-level=0",
            "-Cdebug-assertions=no",
        ],
        "//conditions:default": [],
    })
