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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.lang.Math.floor;
import static java.lang.Math.round;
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
    private static final Pattern PATTERN = Pattern.compile("^\\s*(\\d+(?:\\.\\d+)?)\\s*([a-zA-Z]+)\\s*$");

    // We iterate over the TIME_UNITS constant in convertToMostSuccinctTimeUnit()
    // instead of TimeUnit.values() as the latter results in non-trivial amount of memory
    // allocation when that method is called in a tight loop. The reason is that the values()
    // call allocates a new array at each call.
    private static final TimeUnit[] TIME_UNITS = TimeUnit.values();

    // Indexed by fromUnit.ordinal() * TIME_UNITS.length + toUnit.ordinal()
    private static final double[] CONVERSION_FACTORS = new double[TIME_UNITS.length * TIME_UNITS.length];

    static {
        for (TimeUnit fromUnit : TIME_UNITS) {
            for (TimeUnit toUnit : TIME_UNITS) {
                CONVERSION_FACTORS[fromUnit.ordinal() * TIME_UNITS.length + toUnit.ordinal()] = millisPerTimeUnit(fromUnit) / millisPerTimeUnit(toUnit);
            }
        }
    }

    public static final Duration ZERO = new Duration(0, SECONDS);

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
            return new Duration(value, unit);
        }
        return new Duration(convertValue(value, unit, succinctUnit), succinctUnit);
    }

    private final double value;
    private final TimeUnit unit;

    public Duration(double value, TimeUnit unit)
    {
        if (Double.isInfinite(value)) {
            throw new IllegalArgumentException("value is infinite: " + value);
        }
        boolean expression = !Double.isNaN(value);
        if (!expression) {
            throw new IllegalArgumentException("value is not a number");
        }
        if (value < 0) {
            throw new IllegalArgumentException("value is negative: " + value);
        }
        requireNonNull(unit, "unit is null");

        this.value = value;
        this.unit = unit;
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
        double rounded = Math.floor(getValue(timeUnit) + 0.5d);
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
        return new Duration(getValue(timeUnit), timeUnit);
    }

    public Duration convertToMostSuccinctTimeUnit()
    {
        return convertTo(succinctUnit(value, unit));
    }

    public java.time.Duration toJavaTime()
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
        String timeUnitAbbreviation = timeUnitToString(timeUnit);

        return formatMagnitude(magnitude) + timeUnitAbbreviation;
    }

    private static String formatMagnitude(double value)
    {
        long scaled = round(value * 100);
        long integerPart = scaled / 100;
        long fractionalPart = scaled % 100;

        return integerPart + "." + (fractionalPart < 10 ? "0" : "") + fractionalPart;
    }

    @JsonCreator
    public static Duration valueOf(String duration)
            throws IllegalArgumentException
    {
        requireNonNull(duration, "duration is null");
        if (duration.isEmpty()) {
            throw new IllegalArgumentException("duration is empty");
        }

        int length = duration.length();
        int unitLength = unitSuffixLength(duration, length);
        if (unitLength > 0) {
            try {
                TimeUnit timeUnit = valueOfTimeUnit(duration.substring(length - unitLength));
                double value = Double.parseDouble(duration.substring(0, length - unitLength));
                return new Duration(value, timeUnit);
            }
            catch (Exception ignored) {
                // Fall through to regex slow path
            }
        }

        Matcher matcher = PATTERN.matcher(duration);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("duration is not a valid data duration string: " + duration);
        }

        double value = Double.parseDouble(matcher.group(1));
        String unitString = matcher.group(2);

        TimeUnit timeUnit = valueOfTimeUnit(unitString);
        return new Duration(value, timeUnit);
    }

    private static int unitSuffixLength(String value, int length)
    {
        char last = value.charAt(length - 1);
        if (last == 's') {
            if (length >= 3) {
                char secondToLast = value.charAt(length - 2);
                if (secondToLast == 'n' || secondToLast == 'u' || secondToLast == 'm') {
                    return 2;
                }
            }
            return 1;
        }
        if (last == 'm' || last == 'h' || last == 'd') {
            return 1;
        }
        return 0;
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
