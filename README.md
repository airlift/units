# Units
[![Maven Central](https://img.shields.io/maven-central/v/io.airlift/units.svg?label=Maven%20Central)](https://search.maven.org/#search%7Cga%7C1%7Cg%3A%22io.airlift%22%20AND%20a%3A%22units%22)

Units is a Java library for immutable, human-friendly units.

## Avoiding allocations

When you only need bytes or rounded milliseconds, parse directly to a `long`
to avoid creating a `DataSize` or `Duration` object.

```java
long bytes = DataSize.parseBytes("1.5 GB");
long millis = Duration.parseMillis("1.25s");
```

Integer byte counts retain full `long` precision.

To format existing values without creating intermediate strings, append to a
reusable `StringBuilder` with enough capacity for the output.

```java
void appendTransfer(StringBuilder buffer, DataSize size, Duration duration)
{
    size.appendTo(buffer);
    buffer.append(" in ");
    duration.appendTo(buffer);
}
```

Calling `valueOf`, creating a string with `toString()` and running a JSON codec
can still allocate.

## Measuring allocations

Run `BenchmarkUnits.main()` from your IDE on Java 25. The JMH GC profiler
reports allocated bytes per operation as `gc.alloc.rate.norm`.
