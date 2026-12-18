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

import io.airlift.json.JsonCodec;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import static io.airlift.testing.EquivalenceTester.comparisonTester;
import static io.airlift.units.Duration.succinctDuration;
import static io.airlift.units.Duration.succinctNanos;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.offset;
import static org.assertj.core.data.Percentage.withPercentage;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

public class TestDuration
{
    @Test
    public void testSuccinctFactories()
    {
        assertEquals(succinctNanos(123), new Duration(123, NANOSECONDS));
        assertEquals(succinctNanos(123456), new Duration(123.456, MICROSECONDS));
        assertEquals(succinctNanos(SECONDS.toNanos(300)), new Duration(5, MINUTES));

        assertEquals(succinctDuration(123, NANOSECONDS), new Duration(123, NANOSECONDS));
        assertEquals(succinctDuration(123456, NANOSECONDS), new Duration(123.456, MICROSECONDS));
        assertEquals(succinctDuration(300, SECONDS), new Duration(5, MINUTES));
    }

    @Test
    public void testGetValue()
    {
        double millis = 12346789.0d;
        Duration duration = new Duration(millis, MILLISECONDS);
        assertThat(duration.getValue(MILLISECONDS)).isEqualTo(millis);
        assertThat(duration.getValue(SECONDS)).isCloseTo(millis / 1000, offset(0.001));
        assertThat(duration.getValue(MINUTES)).isCloseTo(millis / 1000 / 60, offset(0.001));
        assertThat(duration.getValue(HOURS)).isCloseTo(millis / 1000 / 60 / 60, offset(0.001));
        assertThat(duration.getValue(DAYS)).isCloseTo(millis / 1000 / 60 / 60 / 24, offset(0.001));

        double days = 3.0;
        duration = new Duration(days, DAYS);
        assertThat(duration.getValue(DAYS)).isEqualTo(days);
        assertThat(duration.getValue(HOURS)).isCloseTo(days * 24, offset(0.001));
        assertThat(duration.getValue(MINUTES)).isCloseTo(days * 24 * 60, offset(0.001));
        assertThat(duration.getValue(SECONDS)).isCloseTo(days * 24 * 60 * 60, offset(0.001));
        assertThat(duration.getValue(MILLISECONDS)).isCloseTo(days * 24 * 60 * 60 * 1000, offset(0.001));
    }

    @Test(dataProvider = "conversions")
    public void testConversions(TimeUnit unit, TimeUnit toTimeUnit, double factor)
    {
        Duration duration = new Duration(1, unit).convertTo(toTimeUnit);
        assertThat(duration.getUnit()).isEqualTo(toTimeUnit);
        assertThat(duration.getValue()).isCloseTo(factor, withPercentage(0.1));
        assertThat(duration.getValue(toTimeUnit)).isCloseTo(factor, withPercentage(0.1));
    }

    @Test(dataProvider = "conversions")
    public void testConvertToMostSuccinctDuration(TimeUnit unit, TimeUnit toTimeUnit, double factor)
    {
        Duration duration = new Duration(factor, toTimeUnit);
        Duration actual = duration.convertToMostSuccinctTimeUnit();
        assertThat(actual.getValue(toTimeUnit)).isCloseTo(factor, withPercentage(0.1));
        assertThat(actual.getValue(unit)).isCloseTo(1.0, offset(0.001));
        assertThat(actual.getUnit()).isEqualTo(unit);
    }

    @Test
    public void testEquivalence()
    {
        comparisonTester()
                .addLesserGroup(generateTimeBucket(0))
                .addGreaterGroup(generateTimeBucket(1))
                .addGreaterGroup(generateTimeBucket(123352))
                .addGreaterGroup(generateTimeBucket(Long.MAX_VALUE))
                .check();
    }

    @Test
    public void testToJavaTime()
    {
        assertThat(new Duration(0, DAYS).toJavaTime())
                .isEqualTo(java.time.Duration.ZERO);

        assertThat(new Duration(1, NANOSECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofNanos(1));
        assertThat(new Duration(1, MICROSECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofNanos(1000));
        assertThat(new Duration(1, MILLISECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofMillis(1));
        assertThat(new Duration(1, SECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofSeconds(1));
        assertThat(new Duration(1, MINUTES).toJavaTime())
                .isEqualTo(java.time.Duration.ofMinutes(1));
        assertThat(new Duration(1, HOURS).toJavaTime())
                .isEqualTo(java.time.Duration.ofHours(1));
        assertThat(new Duration(1, DAYS).toJavaTime())
                .isEqualTo(java.time.Duration.ofDays(1));

        assertThat(new Duration(42, NANOSECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofNanos(42));
        assertThat(new Duration(42, MICROSECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofNanos(42000));
        assertThat(new Duration(42, MILLISECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofMillis(42));
        assertThat(new Duration(42, SECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofSeconds(42));
        assertThat(new Duration(42, MINUTES).toJavaTime())
                .isEqualTo(java.time.Duration.ofMinutes(42));
        assertThat(new Duration(42, HOURS).toJavaTime())
                .isEqualTo(java.time.Duration.ofHours(42));
        assertThat(new Duration(42, DAYS).toJavaTime())
                .isEqualTo(java.time.Duration.ofDays(42));

        assertThat(new Duration(123456789, MILLISECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofMillis(123456789));
        assertThat(new Duration(123456789, SECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofSeconds(123456789));
        assertThat(new Duration(123456789, DAYS).toJavaTime())
                .isEqualTo(java.time.Duration.ofDays(123456789));

        assertThat(new Duration(1234567890123456789d, MILLISECONDS).toJavaTime())
                .isBetween(
                        java.time.Duration.ofMillis(1234567890123456700L),
                        java.time.Duration.ofMillis(1234567890123456800L));
        assertThat(new Duration(1234567890123456789d, SECONDS).toJavaTime())
                .isBetween(
                        java.time.Duration.ofSeconds(1234567890123456700L),
                        java.time.Duration.ofSeconds(1234567890123456800L));
        assertThat(new Duration(1234567890123456789d, DAYS).toJavaTime())
                .isEqualTo(java.time.Duration.ofSeconds(Long.MAX_VALUE));

        assertThat(new Duration(0.01, MILLISECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofNanos(10_000));
        assertThat(new Duration(0.01, SECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofMillis(10));
        assertThat(new Duration(0.01, DAYS).toJavaTime())
                .isEqualTo(java.time.Duration.ofSeconds(86400 / 100));

        assertThat(new Duration(0.25, MILLISECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofNanos(250_000));
        assertThat(new Duration(0.25, SECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofNanos(250_000_000));
        assertThat(new Duration(0.25, DAYS).toJavaTime())
                .isEqualTo(java.time.Duration.ofSeconds(86400 / 4));

        assertThat(new Duration(0.5, MILLISECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofNanos(500_000));
        assertThat(new Duration(0.5, SECONDS).toJavaTime())
                .isEqualTo(java.time.Duration.ofNanos(500_000_000));
        assertThat(new Duration(0.5, DAYS).toJavaTime())
                .isEqualTo(java.time.Duration.ofSeconds(86400 / 2));
    }

    private static List<Duration> generateTimeBucket(double seconds)
    {
        List<Duration> bucket = new ArrayList<>();
        bucket.add(new Duration(seconds * 1000 * 1000 * 1000, NANOSECONDS));
        bucket.add(new Duration(seconds * 1000 * 1000, MICROSECONDS));
        bucket.add(new Duration(seconds * 1000, MILLISECONDS));
        bucket.add(new Duration(seconds, SECONDS));
        bucket.add(new Duration(seconds / 60, MINUTES));
        bucket.add(new Duration(seconds / 60 / 60, HOURS));
        // skip days for larger values as this results in rounding errors
        if (seconds <= 1.0) {
            bucket.add(new Duration(seconds / 60 / 60 / 24, DAYS));
        }
        return bucket;
    }

    @Test(dataProvider = "printedValues")
    public void testToString(String expectedString, double value, TimeUnit unit)
    {
        Duration duration = Duration.of(value, unit);
        assertEquals(duration.toString(), expectedString);
        StringBuilder builder = new StringBuilder("duration=");
        duration.appendTo(builder);
        assertEquals(builder.toString(), "duration=" + expectedString);
    }

    @Test
    public void testFormatRounding()
    {
        for (double value : new double[] {-0.0, 0, Double.MIN_VALUE, 0.001, 0.005, 0.125, Math.nextDown(1.005), 1.005, Math.nextUp(1.005), 2.675, 9.999, 1e15, Double.MAX_VALUE}) {
            Duration duration = Duration.of(value, SECONDS);
            assertThat(duration.getValue()).isEqualTo(value);
            for (TimeUnit unit : TimeUnit.values()) {
                long scaled = Math.round(duration.getValue(unit) * 100);
                String expected = String.format(Locale.ENGLISH, "%d.%02d%s", scaled / 100, scaled % 100, Duration.timeUnitToString(unit));
                assertThat(duration.toString(unit)).isEqualTo(expected);
                StringBuilder builder = new StringBuilder();
                duration.appendTo(builder, unit);
                assertThat(builder.toString()).isEqualTo(expected);
            }
        }
    }

    @Test
    public void testReusePreservesValueAndUnit()
    {
        Duration duration = new Duration(1.5, SECONDS);
        assertThat(duration.convertTo(SECONDS)).isSameAs(duration);
        assertThat(duration.convertToMostSuccinctTimeUnit()).isSameAs(duration);
        assertThat(duration.convertTo(MILLISECONDS).toString()).isEqualTo("1500.00ms");
        assertThat(duration.toString()).isEqualTo("1.50s");
        assertThat(Duration.of(0, HOURS).getUnit()).isEqualTo(HOURS);
        assertThat(Duration.of(-0.0, HOURS).getValue()).isEqualTo(-0.0);
        assertThat(Duration.of(0.0, HOURS).getValue()).isEqualTo(0.0);
        assertThat(Duration.of(-0.0, HOURS).toString()).isEqualTo("0.00h");
        assertThat(Duration.of(0.0, HOURS).toString()).isEqualTo("0.00h");
        assertThat(Duration.of(1.001, SECONDS).getValue()).isEqualTo(1.001);
        assertThat(Duration.of(Math.nextUp(1.001), SECONDS).getValue()).isEqualTo(Math.nextUp(1.001));
        assertThatThrownBy(() -> Duration.of(Double.NaN, HOURS)).hasMessage("value is not a number");
        assertThatThrownBy(() -> Duration.of(-1, HOURS)).hasMessage("value is negative: -1.0");
        assertThatThrownBy(() -> Duration.of(1, null)).hasMessage("unit is null");
    }

    @Test(threadPoolSize = 4, invocationCount = 4)
    public void testConcurrentReuse()
    {
        // More distinct keys than cache slots, for both the objects and their derived values.
        for (int i = 0; i < 1024; i++) {
            Duration duration = Duration.of(i, MILLISECONDS);
            assertEquals(duration.getValue(), (double) i);
            assertEquals(duration.toString(), i + ".00ms");
            assertEquals(duration.toJavaTime(), java.time.Duration.ofMillis(i));

            DataSize size = DataSize.of(i, DataSize.Unit.MEGABYTE);
            assertEquals(size.toBytes(), ((long) i) << 20);
            assertEquals(size.toString(), i == 0 ? "0B" : i + "MB");
            assertEquals(size.toBytesValueString(), (((long) i) << 20) + "B");
        }
    }

    @Test(dataProvider = "printedValues")
    public void testNonEnglishLocale(String expectedString, double value, TimeUnit unit)
            throws Exception
    {
        synchronized (Locale.class) {
            Locale previous = Locale.getDefault();
            Locale.setDefault(Locale.GERMAN);
            try {
                assertEquals(new Duration(value, unit).toString(), expectedString);
            }
            finally {
                Locale.setDefault(previous);
            }
        }
    }

    @Test(dataProvider = "parseableValues")
    public void testValueOf(String string, double expectedValue, TimeUnit expectedUnit)
    {
        Duration duration = Duration.valueOf(string);

        assertEquals(duration.getUnit(), expectedUnit);
        assertEquals(duration.getValue(), expectedValue);
        assertEquals(Duration.parseMillis(string), duration.toMillis());
    }

    @Test
    public void testParseMillis()
    {
        assertThat(Duration.parseMillis("\t 0001.50\r\ns\f")).isEqualTo(1500);
        assertThat(Duration.parseMillis("500us")).isEqualTo(1);
        assertThat(Duration.parseMillis("499us")).isZero();
        assertThat(Duration.parseMillis("0.000499999999999999s")).isZero();
        assertThat(Duration.valueOf("123456789012345678901.5ns").getValue()).isEqualTo(123456789012345678901.5);
        assertThatThrownBy(() -> Duration.parseMillis("99999999999999999999d")).hasMessageContaining("too large");
        assertThatThrownBy(() -> Duration.parseMillis("1MS")).hasMessage("Unknown time unit: MS");
        for (String invalid : new String[] {" ", "-1s", "1.0.1s", "1_0s", "1", "1\u00A0s", "1 s 2", "1e2s ", ".5s "}) {
            assertThatThrownBy(() -> Duration.valueOf(invalid)).hasMessage("duration is not a valid data duration string: " + invalid);
            assertThatThrownBy(() -> Duration.parseMillis(invalid)).hasMessage("duration is not a valid data duration string: " + invalid);
        }
    }

    @Test
    public void testLenientDurationSyntax()
    {
        for (String number : new String[] {"+1", "-0", ".5", "1.", "1e2", "0x1.8p1", "1d"}) {
            Duration expected = new Duration(Double.parseDouble(number), SECONDS);
            assertThat(Duration.valueOf(number + "s").getValue()).isEqualTo(expected.getValue());
            assertThat(Duration.parseMillis(number + "s")).isEqualTo(expected.toMillis());
        }
    }

    @Test(expectedExceptions = NullPointerException.class, expectedExceptionsMessageRegExp = "duration is null")
    public void testValueOfRejectsNull()
    {
        Duration.valueOf(null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "duration is empty")
    public void testValueOfRejectsEmptyString()
    {
        Duration.valueOf("");
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "Unknown time unit: kg")
    public void testValueOfRejectsInvalidUnit()
    {
        Duration.valueOf("1.234 kg");
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "duration is not a valid.*")
    public void testValueOfRejectsInvalidNumber()
    {
        Duration.valueOf("1.2x4 s");
    }

    @SuppressWarnings("ResultOfObjectAllocationIgnored")
    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "value is negative: -1.0")
    public void testConstructorRejectsNegativeValue()
    {
        new Duration(-1, SECONDS);
    }

    @SuppressWarnings("ResultOfObjectAllocationIgnored")
    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "value is infinite: Infinity")
    public void testConstructorRejectsInfiniteValue()
    {
        new Duration(Double.POSITIVE_INFINITY, SECONDS);
    }

    @SuppressWarnings("ResultOfObjectAllocationIgnored")
    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "value is infinite: -Infinity")
    public void testConstructorRejectsNegativeInfiniteValue()
    {
        new Duration(Double.NEGATIVE_INFINITY, SECONDS);
    }

    @SuppressWarnings("ResultOfObjectAllocationIgnored")
    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "value is not a number")
    public void testConstructorRejectsNaN()
    {
        new Duration(Double.NaN, SECONDS);
    }

    @SuppressWarnings("ResultOfObjectAllocationIgnored")
    @Test(expectedExceptions = NullPointerException.class, expectedExceptionsMessageRegExp = "unit is null")
    public void testConstructorRejectsNullUnit()
    {
        new Duration(1, null);
    }

    @Test
    public void testEquals()
    {
        assertEquals(new Duration(12359.0d, MILLISECONDS), new Duration(12359.0d, MILLISECONDS));
        assertNotEquals(new Duration(4444.0d, MILLISECONDS), new Duration(12359.0d, MILLISECONDS));
    }

    @Test
    public void testIsZero()
    {
        assertTrue(Duration.ZERO.isZero());
        assertTrue(new Duration(0, HOURS).isZero());
        assertFalse(new Duration(12359.0d, MILLISECONDS).isZero());

        // small values
        assertFalse(new Duration(1e-20, MILLISECONDS).isZero());
        assertFalse(new Duration(1e-20, NANOSECONDS).isZero());

        // very small values
        assertFalse(new Duration(Double.MIN_VALUE, MILLISECONDS).isZero());
        assertFalse(new Duration(Double.MIN_VALUE, NANOSECONDS).isZero());
    }

    @Test
    public void testHashCode()
    {
        assertEquals(new Duration(12359.0d, MILLISECONDS).hashCode(), new Duration(12359.0d, MILLISECONDS).hashCode());
        assertNotEquals(new Duration(4444.0d, MILLISECONDS).hashCode(), new Duration(12359.0d, MILLISECONDS).hashCode());
    }

    @Test
    public void testNanoConversions()
    {
        double nanos = 1.0d;
        Duration duration = new Duration(nanos, NANOSECONDS);
        assertThat(duration.getValue()).isEqualTo(nanos);
        assertThat(duration.getValue(NANOSECONDS)).isEqualTo(nanos);
        assertThat(duration.getValue(MILLISECONDS)).isEqualTo(nanos / 1000000);
        assertThat(duration.getValue(SECONDS)).isEqualTo(nanos / 1000000 / 1000);
        assertThat(duration.getValue(MINUTES)).isCloseTo(nanos / 1000000 / 1000 / 60, offset(1.0E10));
        assertThat(duration.getValue(HOURS)).isCloseTo(nanos / 1000000 / 1000 / 60 / 60, offset(1.0E10));
        assertThat(duration.getValue(DAYS)).isCloseTo(nanos / 1000000 / 1000 / 60 / 60 / 24, offset(1.0E10));
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    @Test
    public void invalidParameters()
    {
        failDurationConstruction(Double.NEGATIVE_INFINITY, MILLISECONDS);
        failDurationConstruction(Double.POSITIVE_INFINITY, MILLISECONDS);
        failDurationConstruction(Double.NaN, MILLISECONDS);
        failDurationConstruction(42, null);
        failDurationConstruction(-42, MILLISECONDS);

        Duration duration = new Duration(42, MILLISECONDS);
        try {
            duration.convertTo(null);
            fail("Expected NullPointerException");
        }
        catch (NullPointerException e) {
            // ok
        }
        assertThatThrownBy(() -> duration.toString(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("timeUnit is null");
        assertThatThrownBy(() -> duration.appendTo(new StringBuilder(), null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("timeUnit is null");
    }

    @Test
    public void testJsonRoundTrip()
            throws Exception
    {
        assertJsonRoundTrip(new Duration(1.234, MILLISECONDS));
        assertJsonRoundTrip(new Duration(1.234, SECONDS));
        assertJsonRoundTrip(new Duration(1.234, MINUTES));
        assertJsonRoundTrip(new Duration(1.234, HOURS));
        assertJsonRoundTrip(new Duration(1.234, DAYS));
    }

    private static void assertJsonRoundTrip(Duration duration)
    {
        JsonCodec<Duration> durationCodec = JsonCodec.jsonCodec(Duration.class);
        String json = durationCodec.toJson(duration);
        Duration durationCopy = durationCodec.fromJson(json);

        assertThat(durationCopy.getValue(MILLISECONDS))
                .isCloseTo(duration.getValue(MILLISECONDS), withPercentage(1));
    }

    @SuppressWarnings("ResultOfObjectAllocationIgnored")
    private static void failDurationConstruction(double value, TimeUnit timeUnit)
    {
        try {
            new Duration(value, timeUnit);
            fail("Expected NullPointerException or IllegalArgumentException");
        }
        catch (NullPointerException | IllegalArgumentException e) {
            // ok
        }
    }

    @DataProvider(name = "parseableValues", parallel = true)
    private Object[][] parseableValues()
    {
        return new Object[][] {
                // spaces
                new Object[] {"1234 ns", 1234, NANOSECONDS},
                new Object[] {"1234 ms", 1234, MILLISECONDS},
                new Object[] {"1234 s", 1234, SECONDS},
                new Object[] {"1234 m", 1234, MINUTES},
                new Object[] {"1234 h", 1234, HOURS},
                new Object[] {"1234 d", 1234, DAYS},
                new Object[] {"1234.567 ns", 1234.567, NANOSECONDS},
                new Object[] {"1234.567 ms", 1234.567, MILLISECONDS},
                new Object[] {"1234.567 s", 1234.567, SECONDS},
                new Object[] {"1234.567 m", 1234.567, MINUTES},
                new Object[] {"1234.567 h", 1234.567, HOURS},
                new Object[] {"1234.567 d", 1234.567, DAYS},
                // no spaces
                new Object[] {"1234ns", 1234, NANOSECONDS},
                new Object[] {"1234ms", 1234, MILLISECONDS},
                new Object[] {"1234s", 1234, SECONDS},
                new Object[] {"1234m", 1234, MINUTES},
                new Object[] {"1234h", 1234, HOURS},
                new Object[] {"1234d", 1234, DAYS},
                new Object[] {"1234.567ns", 1234.567, NANOSECONDS},
                new Object[] {"1234.567ms", 1234.567, MILLISECONDS},
                new Object[] {"1234.567s", 1234.567, SECONDS},
                new Object[] {"1234.567m", 1234.567, MINUTES},
                new Object[] {"1234.567h", 1234.567, HOURS},
                new Object[] {"1234.567d", 1234.567, DAYS}
        };
    }

    @DataProvider(name = "printedValues", parallel = true)
    private Object[][] printedValues()
    {
        return new Object[][] {
                new Object[] {"1234.00ns", 1234, NANOSECONDS},
                new Object[] {"1234.00us", 1234, MICROSECONDS},
                new Object[] {"1234.00ms", 1234, MILLISECONDS},
                new Object[] {"1234.00s", 1234, SECONDS},
                new Object[] {"1234.00m", 1234, MINUTES},
                new Object[] {"1234.00h", 1234, HOURS},
                new Object[] {"1234.00d", 1234, DAYS},
                new Object[] {"1234.57ns", 1234.567, NANOSECONDS},
                new Object[] {"1234.57us", 1234.567, MICROSECONDS},
                new Object[] {"1234.57ms", 1234.567, MILLISECONDS},
                new Object[] {"1234.57s", 1234.567, SECONDS},
                new Object[] {"1234.57m", 1234.567, MINUTES},
                new Object[] {"1234.57h", 1234.567, HOURS},
                new Object[] {"1234.57d", 1234.567, DAYS}
        };
    }

    @DataProvider(name = "conversions", parallel = true)
    private Object[][] conversions()
    {
        return new Object[][] {
                new Object[] {NANOSECONDS, NANOSECONDS, 1.0},
                new Object[] {NANOSECONDS, MICROSECONDS, 1.0 / 1000},
                new Object[] {NANOSECONDS, MILLISECONDS, 1.0 / 1000_000},
                new Object[] {NANOSECONDS, SECONDS, 1.0 / 1000_000 / 1000},
                new Object[] {NANOSECONDS, MINUTES, 1.0 / 1000_000 / 1000 / 60},
                new Object[] {NANOSECONDS, HOURS, 1.0 / 1000_000 / 1000 / 60 / 60},
                new Object[] {NANOSECONDS, DAYS, 1.0 / 1000_000 / 1000 / 60 / 60 / 24},

                new Object[] {MICROSECONDS, NANOSECONDS, 1000.0},
                new Object[] {MICROSECONDS, MICROSECONDS, 1.0},
                new Object[] {MICROSECONDS, MILLISECONDS, 1.0 / 1000},
                new Object[] {MICROSECONDS, SECONDS, 1.0 / 1000_000},
                new Object[] {MICROSECONDS, MINUTES, 1.0 / 1000_000 / 60},
                new Object[] {MICROSECONDS, HOURS, 1.0 / 1000_000 / 60 / 60},
                new Object[] {MICROSECONDS, DAYS, 1.0 / 1000_000 / 60 / 60 / 24},

                new Object[] {MILLISECONDS, NANOSECONDS, 1000000.0},
                new Object[] {MILLISECONDS, MICROSECONDS, 1000.0},
                new Object[] {MILLISECONDS, MILLISECONDS, 1.0},
                new Object[] {MILLISECONDS, SECONDS, 1.0 / 1000},
                new Object[] {MILLISECONDS, MINUTES, 1.0 / 1000 / 60},
                new Object[] {MILLISECONDS, HOURS, 1.0 / 1000 / 60 / 60},
                new Object[] {MILLISECONDS, DAYS, 1.0 / 1000 / 60 / 60 / 24},

                new Object[] {SECONDS, NANOSECONDS, 1000000.0 * 1000},
                new Object[] {SECONDS, MICROSECONDS, 1000_000.0},
                new Object[] {SECONDS, MILLISECONDS, 1000},
                new Object[] {SECONDS, SECONDS, 1},
                new Object[] {SECONDS, MINUTES, 1.0 / 60},
                new Object[] {SECONDS, HOURS, 1.0 / 60 / 60},
                new Object[] {SECONDS, DAYS, 1.0 / 60 / 60 / 24},

                new Object[] {MINUTES, NANOSECONDS, 1000000.0 * 1000 * 60},
                new Object[] {MINUTES, MICROSECONDS, 1000_000.0 * 60},
                new Object[] {MINUTES, MILLISECONDS, 1000 * 60},
                new Object[] {MINUTES, SECONDS, 60},
                new Object[] {MINUTES, MINUTES, 1},
                new Object[] {MINUTES, HOURS, 1.0 / 60},
                new Object[] {MINUTES, DAYS, 1.0 / 60 / 24},

                new Object[] {HOURS, NANOSECONDS, 1000000.0 * 1000 * 60 * 60},
                new Object[] {HOURS, MICROSECONDS, 1000_000.0 * 60 * 60},
                new Object[] {HOURS, MILLISECONDS, 1000 * 60 * 60},
                new Object[] {HOURS, SECONDS, 60 * 60},
                new Object[] {HOURS, MINUTES, 60},
                new Object[] {HOURS, HOURS, 1},
                new Object[] {HOURS, DAYS, 1.0 / 24},

                new Object[] {DAYS, NANOSECONDS, 1000000.0 * 1000 * 60 * 60 * 24},
                new Object[] {DAYS, MICROSECONDS, 1000_000.0 * 60 * 60 * 24},
                new Object[] {DAYS, MILLISECONDS, 1000 * 60 * 60 * 24},
                new Object[] {DAYS, SECONDS, 60 * 60 * 24},
                new Object[] {DAYS, MINUTES, 60 * 24},
                new Object[] {DAYS, HOURS, 24},
                new Object[] {DAYS, DAYS, 1},
                };
    }
}
