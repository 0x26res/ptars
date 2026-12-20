# Default recipe
default:
    @echo "Run recipes individually! Use 'just --list' to see available recipes."

# Remove all build artifacts
clean:
    cargo clean
    rm -rf target
    rm -rf tests/arrow-version-independence/target
    rm -rf polars-protobuf/target polars-protobuf/dist polars-protobuf/.venv
    rm -f polars-protobuf/python/polars_protobuf/*.so
    find . -name "*.profraw" | xargs rm -f
    rm -f python/ptars/*.so
    rm -rf ptars_protos
    rm -rf site
    rm -f .coverage
    rm -f coverage.xml
    rm -f lcov.info
    rm -rf .venv

# Create virtual environment and install dependencies
env:
    uv sync --group=test --no-dev

# Build the Python extension in development mode
develop: env protoc
    uv run maturin develop

# Run all tests
test: develop
    cargo test && RUST_BACKTRACE=1 uv run python -m pytest python/test/unit

# Build the Rust crates only (skips ptars-python, which needs maturin to link)
build-crates:
    cargo build -p ptars-core -p ptars

# Build the Python package
build: env
    uv run maturin build

# Build distributable wheels via Docker
dist: env
    docker run --rm -v $(pwd):/io ghcr.io/pyo3/maturin build --release --strip --out dist

# Generate protobuf Python bindings
protoc: env
    uv run python scripts/protoc.py

# Format and lint
lint:
    cargo fmt && cargo clippy --all-targets -- -D warnings && uvx prek run --all-files
    cd tests/arrow-version-independence && cargo fmt && cargo clippy --all-targets -- -D warnings

# Build the polars-protobuf plugin in development mode, in its own environment
[working-directory: 'polars-protobuf']
polars-develop:
    uv sync --no-install-project
    uv run --no-sync maturin develop
    cd .. && polars-protobuf/.venv/bin/python scripts/protoc.py

# Test the polars-protobuf plugin
[working-directory: 'polars-protobuf']
polars-test: polars-develop
    uv run --no-sync pytest

# Format and lint the Rust code of the polars-protobuf plugin
[working-directory: 'polars-protobuf']
polars-lint:
    cargo fmt && cargo clippy --all-targets -- -D warnings

# Safeguard: a consumer pinned to a different arrow major version must be able
# to exchange data with ptars through the Arrow C Data Interface
test-arrow-independence:
    cargo test --manifest-path tests/arrow-version-independence/Cargo.toml

# Safeguard: no arrow/prost types may appear in the ptars public API
# (requires the nightly toolchain and cargo-public-api)
check-public-api:
    #!/usr/bin/env bash
    set -euo pipefail
    # --simplified omits blanket impls, which imply no version coupling
    api=$(cargo public-api -p ptars --simplified)
    if grep -E '\b(arrow|arrow_[a-z]+|prost|prost_[a-z]+)::' <<< "$api"; then
        echo "ERROR: arrow/prost types leaked into the ptars public API"
        exit 1
    fi
    echo "ptars public API is clean"

# Install coverage tools
coverage-env:
    cargo install grcov
    rustup component add llvm-tools

# Run coverage for both Python and Rust
coverage: develop coverage-env
    uv run coverage run --source=python/ptars -m pytest python/test/unit && \
        uv run coverage xml -o coverage.xml
    CARGO_INCREMENTAL=0 RUSTFLAGS="-Cinstrument-coverage" LLVM_PROFILE_FILE="ptars-%p-%m.profraw" cargo test
    grcov . -s . --binary-path ./target/debug/ -t lcov --branch --ignore-not-existing --ignore "target/*" --ignore "python/*" -o lcov.info
    @echo ""
    @echo "=== Python Coverage Summary ==="
    uv run coverage report
    @echo ""
    @echo "=== Rust Coverage Summary ==="
    grcov . -s . --binary-path ./target/debug/ -t markdown --branch --ignore-not-existing --ignore "target/*" --ignore "python/*" --ignore "/*/.cargo/*" --ignore "/*/.rustup/*"

# Update dependencies
update:
    cargo install cargo-edit
    # --incompatible also bumps major versions (e.g. arrow 59 -> 60); without it
    # cargo upgrade only moves within the existing requirement.
    cargo upgrade
    cargo generate-lockfile
    uv lock --upgrade
    cd polars-protobuf && cargo upgrade && cargo generate-lockfile && uv lock --upgrade
    uvx prek autoupdate
    -uvx prek run --all-files
    uvx prek run --all-files
    uv pip compile docs/requirements.txt.in > docs/requirements.txt

# Update dependencies and create a PR branch
update-e2e:
    #!/usr/bin/env bash
    set -euo pipefail
    branch=$(git rev-parse --abbrev-ref HEAD)
    if [ "$branch" != "main" ]; then
        echo "Error: must be on main branch (currently on '$branch')"
        exit 1
    fi
    if [ -n "$(git diff --stat)" ]; then
        echo "Error: working directory has uncommitted changes"
        exit 1
    fi
    just update
    if [ -n "$(git diff --stat)" ]; then
        date=$(date +%Y-%m-%d)
        git checkout -b "update-$date"
        git add -A
        git commit -m "Update $date"
        git push -u origin "update-$date"
    else
        echo "No changes after update"
    fi

# Run benchmarks
benchmark: develop
    uv run maturin develop --release && \
        uv run pytest python/test/benchmark \
            --benchmark-name=short \
            --benchmark-columns=mean \
            --benchmark-sort=name

# Generate CI release workflow
generate-ci: develop
    uv run maturin generate-ci github --output=.github/workflows/release.yaml

# Serve documentation locally
docs:
    uv run --group=docs mkdocs serve

# Build documentation (strict mode)
docs-build:
    uv run --group=docs mkdocs build --strict
