# Avocet

Avocet provides a C++20 inverted-index facade and backend extension contracts.
This first increment implements backend registration, build dispatch, result ownership,
and request Views. No production backend is registered yet. Persistent format
inspection is not implemented. Milvus index selection is unchanged.

Build with CMake 3.24 or newer and installed `milvus-common` and Arrow packages.
Enable `AVOCET_BUILD_TESTS` to build the facade contract tests.

```sh
cmake -S . -B build -DAVOCET_BUILD_TESTS=ON
cmake --build build --parallel 16
ctest --test-dir build --output-on-failure
```

## Documentation

- [API contracts](docs/api.md)
- [Text-index integration example](docs/example.md)

## Source layout

- `include/avocet/inverted_index.h`: public inverted-index facade and inspection entry points.
- `include/avocet/bitmap.h` and `key.h`: shared value representations.
- `include/avocet/properties.h`: shared string options in `avocet::Properties`.
- `include/avocet/inverted/`: inverted configuration, queries, component I/O and backend contracts in `avocet::inverted`.
- `src/inverted/`: facade dispatch and format inspection implementations.
- `src/context.h`: private cancellation helpers; not part of the public API.
- `tests/inverted/`: contract tests.

Backend contracts depend on value contracts, not the public facade. Other index
types may reuse basic values without implementing an inverted backend.
