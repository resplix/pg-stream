.PHONY: build verify verify-rust test test-rust test-all help

SOURCE_DSN ?= postgres://postgres:test@localhost:5432/dvdrental
TARGET_DSN ?= postgres://postgres:test@localhost:5433/dvdrental
SCHEMA ?= public

help:
	@printf '%s\n' \
	  'build       Build the Rust CLI' \
	  'verify      Verify source and target with Rust' \
	  'verify-rust Alias for verify' \
	  'test        Run the Rust workspace tests' \
	  'test-all    Alias for test'

build:
	cargo build --release -p pg-stream-cli

verify: verify-rust

verify-rust:
	cargo run --release -p pg-stream-cli -- verify \
	  --source '$(SOURCE_DSN)' \
	  --target '$(TARGET_DSN)' \
	  --schema '$(SCHEMA)'

test: test-rust

test-all: test-rust

test-rust:
	cargo test --workspace
