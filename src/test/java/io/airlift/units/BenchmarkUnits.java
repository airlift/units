/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.airlift.units;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.profile.GCProfiler;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import static io.airlift.units.DataSize.Unit.BYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.openjdk.jmh.annotations.Mode.AverageTime;
import static org.openjdk.jmh.annotations.Scope.Thread;

@State(Thread)
@BenchmarkMode(AverageTime)
@OutputTimeUnit(NANOSECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 500, timeUnit = MILLISECONDS)
@Measurement(iterations = 5, time = 500, timeUnit = MILLISECONDS)
public class BenchmarkUnits
{
    private final long[] megabytes = {0, 1, 16, 64, 128, 256, 512, 1024};
    private final long[] millis = {0, 1, 10, 100, 250, 500, 1000, 1500};
    private final String[] sizes = {"0B", "1024B", "64MB", "1.5 GB", "256kB", "1TB", "67108864B", "512 MB"};
    private final String[] times = {"0ns", "1us", "10ms", "500 ms", "1.50s", "30.00s", "5m", "2h"};
    private final String[] byteCounts = new String[4096];

    private final DataSize size = DataSize.of(64, MEGABYTE);
    private final Duration duration = new Duration(30, SECONDS);
    private final StringBuilder builder = new StringBuilder(32);
    private int index;
    private long counter = 12_345_678;

    @Setup
    public void setup()
    {
        // Generate uncached byte counts outside the timed operations.
        for (int i = 0; i < byteCounts.length; i++) {
            byteCounts[i] = (123_456_789L + 2L * i) + "B";
        }
    }

    @Benchmark
    public DataSize createSize()
    {
        return DataSize.of(megabytes[index++ & 7], MEGABYTE);
    }

    @Benchmark
    public Duration createDuration()
    {
        return Duration.of(millis[index++ & 7], MILLISECONDS);
    }

    @Benchmark
    public DataSize succinctBytes()
    {
        return DataSize.succinctBytes(megabytes[index++ & 7] * MEGABYTE.inBytes());
    }

    @Benchmark
    public Duration succinctNanos()
    {
        return Duration.succinctNanos(MILLISECONDS.toNanos(millis[index++ & 7]));
    }

    @Benchmark
    public DataSize convertSize()
    {
        return size.to(BYTE);
    }

    @Benchmark
    public Duration convertDuration()
    {
        return duration.convertTo(MILLISECONDS);
    }

    @Benchmark
    public java.time.Duration toJavaTime()
    {
        return duration.toJavaTime();
    }

    @Benchmark
    public DataSize parseSize()
    {
        return DataSize.valueOf(sizes[index++ & 7]);
    }

    @Benchmark
    public Duration parseDuration()
    {
        return Duration.valueOf(times[index++ & 7]);
    }

    @Benchmark
    public long parseBytes()
    {
        return DataSize.parseBytes(sizes[index++ & 7]);
    }

    @Benchmark
    public DataSize parseChangingByteCount()
    {
        return DataSize.valueOf(byteCounts[index++ & (byteCounts.length - 1)]);
    }

    @Benchmark
    public long parseChangingByteCountAsLong()
    {
        return DataSize.parseBytes(byteCounts[index++ & (byteCounts.length - 1)]);
    }

    @Benchmark
    public long parseMillis()
    {
        return Duration.parseMillis(times[index++ & 7]);
    }

    @Benchmark
    public String sizeJsonValue()
    {
        return size.toBytesValueString();
    }

    @Benchmark
    public String durationJsonValue()
    {
        return duration.toString();
    }

    @Benchmark
    public String formatSize()
    {
        return size.toString();
    }

    @Benchmark
    public String formatDuration()
    {
        return duration.toString(MILLISECONDS);
    }

    @Benchmark
    public StringBuilder appendSize()
    {
        builder.setLength(0);
        size.appendTo(builder);
        return builder;
    }

    @Benchmark
    public StringBuilder appendDuration()
    {
        builder.setLength(0);
        duration.appendTo(builder);
        return builder;
    }

    @Benchmark
    public DataSize changingByteCount()
    {
        return DataSize.ofBytes(counter++);
    }

    @Benchmark
    public Duration changingElapsedTime()
    {
        return Duration.succinctNanos(counter++);
    }

    public static void main(String[] args)
            throws RunnerException
    {
        Options options = new OptionsBuilder()
                .include(".*\\." + BenchmarkUnits.class.getSimpleName() + "\\..*")
                .addProfiler(GCProfiler.class)
                .build();

        new Runner(options).run();
    }
}
