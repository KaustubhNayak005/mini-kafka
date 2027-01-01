# Contributing

You need Linux (WSL2 on Windows works), CMake 3.22 or newer, and GCC or Clang with C++20 support. CI uses GCC 13 and Clang 18.

## Build and test

```bash
cmake --preset release
cmake --build --preset release -j
ctest --preset release
```

The first configure downloads GoogleTest. Programs end up in `build/release/`.

On WSL2, a build folder under `/mnt/c` is slow. Put it on the Linux disk instead:

```bash
cmake -S . -B ~/mk-build -DCMAKE_BUILD_TYPE=Release
cmake --build ~/mk-build -j
ctest --test-dir ~/mk-build --output-on-failure
```

## Before you send a change

1. **Run the tests under both sanitizers.** They find bugs that ordinary tests pass right over.

   ```bash
   cmake --preset asan && cmake --build --preset asan -j && ctest --preset asan   # memory errors, undefined behaviour
   cmake --preset tsan && cmake --build --preset tsan -j && ctest --preset tsan   # data races
   ```

2. **Changed a decoder, the record format or the recovery? Let the fuzzers run for a minute.** They invent inputs until something breaks, and save the one that did it as `crash-...`. They need Clang.

   ```bash
   cmake --preset fuzz && cmake --build --preset fuzz -j
   build/fuzz/protocol_fuzzer -max_total_time=60     # bytes from the network
   build/fuzz/recovery_fuzzer -max_total_time=60     # damaged log files
   ```

3. **Format the code** with the version CI uses:

   ```bash
   pip install clang-format==19.1.7
   scripts/format.sh            # or --check to only look
   ```

4. **Try the demo**: `scripts/demo.sh build/release`

## Style

- Names say what a thing is. Comments say why the code is the way it is, not what the next line does.
- Errors are reported with `mk::Error`. Never ignore the result of a system call without saying why.
- Numbers in `ErrorCode` and `Api`, and the record layout, are formats other programs depend on. Add to them; never reuse or renumber.
- A bug fix comes with a test that fails without the fix.
- A change to the bytes on the wire or on disk also updates [docs/PROTOCOL.md](docs/PROTOCOL.md).

## Commits

One small, complete change per commit. It should build and pass the tests by itself. Start the message with a verb, and keep the first line under about 70 characters: `Rebuild a segment's index when it is damaged`. If the reason is not obvious, explain it below.
