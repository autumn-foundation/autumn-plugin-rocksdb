//! The tasks of this repository. Each CI step runs one of them.

use crate::{SELF_CHECK, Step, Task};

/// The tasks, in the order of `cargo xtask list`.
pub const TASKS: &[Task] = &[
    Task {
        name: "fmt",
        about: "Check the format of each crate.",
        steps: &[Step::Cargo(&["fmt", "--all", "--", "--check"])],
    },
    Task {
        name: "clippy",
        about: "Lint each target with warnings denied.",
        steps: &[Step::Cargo(&[
            "clippy",
            "--locked",
            "--all-targets",
            "--all-features",
            "--",
            "-D",
            "warnings",
        ])],
    },
    Task {
        name: "self-check",
        about: "Lint and test the xtask crate: the task table and the CI guards.",
        steps: SELF_CHECK,
    },
    Task {
        name: "test",
        about: "Check the library with no default features, then run the tests and the README and API doc examples.",
        steps: &[
            Step::Cargo(&["check", "--locked", "--lib", "--no-default-features"]),
            Step::Cargo(&["test", "--locked", "--all-targets", "--all-features"]),
            Step::Cargo(&["test", "--locked", "--doc", "--all-features"]),
        ],
    },
    Task {
        name: "doc",
        about: "Build the API docs with warnings denied.",
        steps: &[Step::CmdEnv(
            "warnings",
            &[("RUSTDOCFLAGS", "-D")],
            &[
                "cargo",
                "doc",
                "--locked",
                "--no-deps",
                "--all-features",
                "--features",
                "autumn-web/sqlite",
            ],
        )],
    },
    Task {
        name: "msrv",
        about: "Check each target with all features on the MSRV toolchain (1.97.0).",
        steps: &[Step::Toolchain(
            "1.97.0",
            &["check", "--locked", "--all-targets", "--all-features"],
        )],
    },
    Task {
        name: "latest-deps",
        about: "Update to the newest compatible releases, then run the tests. Changes Cargo.lock: do not commit it.",
        steps: &[
            Step::Cargo(&["update", "--ignore-rust-version"]),
            Step::Cargo(&["test", "--all-targets", "--all-features"]),
        ],
    },
    Task {
        name: "coverage",
        about: "Run the tests with coverage. Fail under 90% of the production lines.",
        steps: &[Step::Cargo(&[
            "llvm-cov",
            "--locked",
            "--all-features",
            "--ignore-filename-regex",
            "/tests\\.rs$",
            "--fail-under-lines",
            "90",
        ])],
    },
];

/// The tasks of `cargo xtask ci`, in the order of the CI jobs.
pub const CI: &[&str] = &[
    "fmt",
    "clippy",
    "self-check",
    "test",
    "doc",
    "msrv",
    "coverage",
];

/// The tasks that only run locally. CI does not run them.
pub const LOCAL: &[&str] = &[];
