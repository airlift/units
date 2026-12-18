/*
 * Copyright 2010 Proofpoint, Inc.
 *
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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

import java.util.concurrent.TimeUnit;

import static java.lang.Math.floor;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

public final class Duration
        implements Comparable<Duration>
{
    // TimeUnit.values() allocates a new array on each call.
    private static final TimeUnit[] TIME_UNITS = TimeUnit.values();
    private static final Duration[][] DURATIONS = new Duration[TIME_UNITS.length][UnitCache.SIZE];
    private static final UnitCache<String> STRINGS = new UnitCache<>(TIME_UNITS.length);
    private static final UnitCache<java.time.Duration> JAVA_DURATIONS = new UnitCache<>(TIME_UNITS.length);

    // Indexed by fromUnit.ordinal() * TIME_UNITS.length + toUnit.ordinal()
    private static final double[] CONVERSION_FACTORS = new double[TIME_UNITS.length * TIME_UNITS.length];

    static {
        for (TimeUnit fromUnit : TIME_UNITS) {
            for (TimeUnit toUnit : TIME_UNITS) {
                CONVERSION_FACTORS[fromUnit.ordinal() * TIME_UNITS.length + toUnit.ordinal()] = millisPerTimeUnit(fromUnit) / millisPerTimeUnit(toUnit);
            }
        }
    }

    public static final Duration ZERO = of(0, SECONDS);

    /**
     * Creates a duration in the supplied unit, reusing common immutable values.
     * Unlike {@link #succinctDuration(double, TimeUnit)}, this keeps the supplied unit even for zero.
     */
    public static Duration of(double value, TimeUnit unit)
    {
        requireNonNull(unit, "unit is null");
        if (!isCacheable(value)) {
            return new Duration(value, unit);
        }
        Duration[] cache = DURATIONS[unit.ordinal()];
        long bits = Double.doubleToRawLongBits(value);
        int index = UnitCache.index(bits);
        Duration cached = cache[index];
        // Check the exact bits, including the sign of zero, before reusing a value.
        if (cached == null || Double.doubleToRawLongBits(cached.value) != bits) {
            cached = new Duration(value, unit);
            cache[index] = cached;
        }
        return cached;
    }

    private static boolean isCacheable(double value)
    {
        // Allow a little conversion error when deciding what to cache. The key
        // still uses the exact bits. Avoid writes for fine-grained measurements.
        double scaled = value * 1000;
        return Double.isFinite(scaled) && Math.abs(scaled - Math.rint(scaled)) <= 2 * Math.ulp(scaled);
    }

    public static Duration nanosSince(long start)
    {
        return succinctNanos(System.nanoTime() - start);
    }

    public static Duration succinctNanos(long nanos)
    {
        return succinctDuration(nanos, NANOSECONDS);
    }

    public static Duration succinctDuration(double value, TimeUnit unit)
    {
        if (value == 0) {
            return ZERO;
        }

        TimeUnit succinctUnit = succinctUnit(value, unit);
        if (succinctUnit == unit) {
            return of(value, unit);
        }
        return of(convertValue(value, unit, succinctUnit), succinctUnit);
    }

    private final double value;
    private final TimeUnit unit;

    public Duration(double value, TimeUnit unit)
    {
        validate(value, unit);
        this.value = value;
        this.unit = unit;
    }

    private static void validate(double value, TimeUnit unit)
    {
        if (Double.isInfinite(value)) {
            throw new IllegalArgumentException("value is infinite: " + value);
        }
        if (Double.isNaN(value)) {
            throw new IllegalArgumentException("value is not a number");
        }
        if (value < 0) {
            throw new IllegalArgumentException("value is negative: " + value);
        }
        requireNonNull(unit, "unit is null");
    }

    public long toMillis()
    {
        return roundTo(MILLISECONDS);
    }

    public double getValue()
    {
        return value;
    }

    public TimeUnit getUnit()
    {
        return unit;
    }

    public double getValue(TimeUnit timeUnit)
    {
        return convertValue(value, unit, timeUnit);
    }

    public long roundTo(TimeUnit timeUnit)
    {
        requireNonNull(timeUnit, "timeUnit is null");
        return roundTo(value, unit, timeUnit);
    }

    private static long roundTo(double value, TimeUnit unit, TimeUnit timeUnit)
    {
        double rounded = floor(convertValue(value, unit, timeUnit) + 0.5d);
        if (rounded > Long.MAX_VALUE) {
            throw new IllegalArgumentException(format("value %s %s is too large to be represented in requested unit %s as a long", value, unit, timeUnit));
        }
        return (long) rounded;
    }

    public Duration convertTo(TimeUnit timeUnit)
    {
        if (this.unit == timeUnit) {
            return this;
        }
        return of(getValue(timeUnit), timeUnit);
    }

    public Duration convertToMostSuccinctTimeUnit()
    {
        return convertTo(succinctUnit(value, unit));
    }

    public java.time.Duration toJavaTime()
    {
        if (!isCacheable(value)) {
            return computeJavaTime();
        }
        long bits = Double.doubleToRawLongBits(value);
        java.time.Duration cached = JAVA_DURATIONS.get(bits, unit);
        return cached != null ? cached : JAVA_DURATIONS.put(bits, unit, computeJavaTime());
    }

    private java.time.Duration computeJavaTime()
    {
        long seconds;
        long nanoAdjustment;
        long secondsPerUnit = SECONDS.convert(1, unit);
        long nanosPerUnit = NANOSECONDS.convert(1, unit);
        if (secondsPerUnit > 1) {
            seconds = (long) floor(value * secondsPerUnit);
            nanoAdjustment = (long) floor((value - (double) seconds / secondsPerUnit) * nanosPerUnit);
        }
        else {
            long unitsPerSecond = unit.convert(1, SECONDS);
            seconds = (long) floor(value / unitsPerSecond);
            nanoAdjustment = (long) floor((value - (double) seconds * unitsPerSecond) * nanosPerUnit);
        }

        if (seconds == Long.MAX_VALUE) {
            nanoAdjustment = 0;
        }
        return java.time.Duration.ofSeconds(seconds, nanoAdjustment);
    }

    @JsonValue
    @Override
    public String toString()
    {
        return toString(unit);
    }

    public String toString(TimeUnit timeUnit)
    {
        requireNonNull(timeUnit, "timeUnit is null");
        double magnitude = getValue(timeUnit);
        if (!isCacheable(magnitude)) {
            return UnitFormatter.format(magnitude, timeUnitToString(timeUnit));
        }
        long bits = Double.doubleToRawLongBits(magnitude);
        String cached = STRINGS.get(bits, timeUnit);
        if (cached != null) {
            return cached;
        }
        return STRINGS.put(bits, timeUnit, UnitFormatter.format(magnitude, timeUnitToString(timeUnit)));
    }

    /**
     * Appends the same text as {@link #toString()} to an existing buffer.
     */
    public void appendTo(StringBuilder builder)
    {
        appendTo(builder, unit);
    }

    /**
     * Appends the same text as {@link #toString(TimeUnit)} to an existing buffer.
     */
    public void appendTo(StringBuilder builder, TimeUnit timeUnit)
    {
        requireNonNull(timeUnit, "timeUnit is null");
        UnitFormatter.appendTo(builder, getValue(timeUnit), timeUnitToString(timeUnit));
    }

    @JsonCreator
    public static Duration valueOf(String duration)
            throws IllegalArgumentException
    {
        int end = unitEnd(duration);
        TimeUnit unit = unitSuffix(duration, end);
        return of(parseValue(duration, end, unit), unit);
    }

    /**
     * Equivalent to {@code valueOf(duration).toMillis()} without constructing a duration.
     */
    public static long parseMillis(String duration)
    {
        int end = unitEnd(duration);
        TimeUnit unit = unitSuffix(duration, end);
        double value = parseValue(duration, end, unit);
        validate(value, unit);
        return roundTo(value, unit, MILLISECONDS);
    }

    private static int unitEnd(String duration)
    {
        requireNonNull(duration, "duration is null");
        if (duration.isEmpty()) {
            throw new IllegalArgumentException("duration is empty");
        }
        int end = duration.length();
        while (end > 0 && UnitParser.isWhitespace(duration.charAt(end - 1))) {
            end--;
        }
        if (end == 0) {
            throw invalidDuration(duration);
        }
        return end;
    }

    private static TimeUnit unitSuffix(String duration, int end)
    {
        switch (duration.charAt(end - 1)) {
            case 's':
                if (end >= 3) {
                    switch (duration.charAt(end - 2)) {
                        case 'n':
                            return NANOSECONDS;
                        case 'u':
                            return MICROSECONDS;
                        case 'm':
                            return MILLISECONDS;
                        default:
                            break;
                    }
                }
                return SECONDS;
            case 'm':
                return MINUTES;
            case 'h':
                return HOURS;
            case 'd':
                return DAYS;
            default:
                throw invalidDuration(duration);
        }
    }

    private static double parseValue(String duration, int end, TimeUnit unit)
    {
        int unitStart = end - timeUnitToString(unit).length();
        int numberStart = UnitParser.skipWhitespace(duration, 0);
        int numberEnd = UnitParser.skipNumber(duration, numberStart);
        if (numberEnd > numberStart && UnitParser.skipWhitespace(duration, numberEnd) == unitStart) {
            return UnitParser.parseDouble(duration, numberStart, numberEnd);
        }

        // For compatibility, also accept Double.parseDouble syntax such as
        // ".5s", "1e3ms" and "-0s" when there is no trailing whitespace.
        if (end == duration.length()) {
            try {
                double value = Double.parseDouble(duration.substring(0, unitStart));
                if (Double.isFinite(value) && value >= 0) {
                    return value;
                }
            }
            catch (NumberFormatException ignored) {
                // Report the same validation errors as the decimal parser.
            }
        }
        throw invalidDuration(duration);
    }

    private static IllegalArgumentException invalidDuration(String duration)
    {
        int start = UnitParser.skipWhitespace(duration, 0);
        int end = UnitParser.skipNumber(duration, start);
        int unitStart = UnitParser.skipWhitespace(duration, end);
        int unitEnd = UnitParser.skipLetters(duration, unitStart);
        if (end > start && unitEnd > unitStart && UnitParser.skipWhitespace(duration, unitEnd) == duration.length()) {
            return new IllegalArgumentException("Unknown time unit: " + duration.substring(unitStart, unitEnd));
        }
        return new IllegalArgumentException("duration is not a valid data duration string: " + duration);
    }

    private static TimeUnit succinctUnit(double value, TimeUnit unit)
    {
        TimeUnit unitToUse = NANOSECONDS;
        for (TimeUnit unitToTest : TIME_UNITS) {
            // since time units are powers of ten, we can get rounding errors here, so fuzzy match
            if (convertValue(value, unit, unitToTest) > 0.9999) {
                unitToUse = unitToTest;
            }
            else {
                break;
            }
        }
        return unitToUse;
    }

    private static double convertValue(double value, TimeUnit fromUnit, TimeUnit toUnit)
    {
        requireNonNull(fromUnit, "fromUnit is null");
        requireNonNull(toUnit, "toUnit is null");
        if (fromUnit == toUnit) {
            return value;
        }

        return value * CONVERSION_FACTORS[fromUnit.ordinal() * TIME_UNITS.length + toUnit.ordinal()];
    }

    @Override
    public int compareTo(Duration o)
    {
        return Double.compare(getValue(MILLISECONDS), o.getValue(MILLISECONDS));
    }

    public boolean isZero()
    {
        return value == 0;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        Duration duration = (Duration) o;

        return compareTo(duration) == 0;
    }

    @Override
    public int hashCode()
    {
        double value = getValue(MILLISECONDS);
        return Double.hashCode(value);
    }

    public static TimeUnit valueOfTimeUnit(String timeUnitString)
    {
        requireNonNull(timeUnitString, "timeUnitString is null");
        switch (timeUnitString) {
            case "ns":
                return NANOSECONDS;
            case "us":
                return MICROSECONDS;
            case "ms":
                return MILLISECONDS;
            case "s":
                return SECONDS;
            case "m":
                return MINUTES;
            case "h":
                return HOURS;
            case "d":
                return DAYS;
            default:
                throw new IllegalArgumentException("Unknown time unit: " + timeUnitString);
        }
    }

    public static String timeUnitToString(TimeUnit timeUnit)
    {
        requireNonNull(timeUnit, "timeUnit is null");
        switch (timeUnit) {
            case NANOSECONDS:
                return "ns";
            case MICROSECONDS:
                return "us";
            case MILLISECONDS:
                return "ms";
            case SECONDS:
                return "s";
            case MINUTES:
                return "m";
            case HOURS:
                return "h";
            case DAYS:
                return "d";
            default:
                throw new IllegalArgumentException("Unsupported time unit " + timeUnit);
        }
    }

    private static double millisPerTimeUnit(TimeUnit timeUnit)
    {
        switch (timeUnit) {
            case NANOSECONDS:
                return 1.0 / 1000000.0;
            case MICROSECONDS:
                return 1.0 / 1000.0;
            case MILLISECONDS:
                return 1;
            case SECONDS:
                return 1000;
            case MINUTES:
                return 1000 * 60;
            case HOURS:
                return 1000 * 60 * 60;
            case DAYS:
                return 1000 * 60 * 60 * 24;
            default:
                throw new IllegalArgumentException("Unsupported time unit " + timeUnit);
        }
    }
}
