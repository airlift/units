# Units
[![Maven Central](https://img.shields.io/maven-central/v/io.airlift/units.svg?label=Maven%20Central)](https://search.maven.org/#search%7Cga%7C1%7Cg%3A%22io.airlift%22%20AND%20a%3A%22units%22)

Units is a Java library for immutable, human-friendly units.

## Avoiding allocations

Use `DataSize.of`, `DataSize.ofBytes` and `Duration.of` for repeated quantities.
The factories, `valueOf`, unit conversions and string representations reuse common
values after warmup. Each unit has a bounded cache. A miss can allocate, and
callers should compare values using `equals`. Converting to the current unit
returns the original object.

For changing inputs, parse directly to a primitive when you only need bytes or
rounded milliseconds. To write display text, reuse a `StringBuilder` with enough
capacity for the output.

```java
long bytes = DataSize.parseBytes("1.5 GB");
long millis = Duration.parseMillis("1.25s");

StringBuilder buffer = new StringBuilder(32);
DataSize.succinctBytes(bytes).appendTo(buffer);
buffer.append(" in ");
Duration.of(millis, TimeUnit.MILLISECONDS).appendTo(buffer);
```

Integer byte counts retain full `long` precision. Creating a string with
`buffer.toString()` and running a JSON codec can still allocate.

## Measuring allocations

Run `BenchmarkUnits.main()` from your IDE on Java 25. The JMH GC profiler
reports allocated bytes per operation as `gc.alloc.rate.norm`.
