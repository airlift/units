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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import io.airlift.json.JsonCodec;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.Locale;

import static io.airlift.testing.EquivalenceTester.comparisonTester;
import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

public class TestRatio
{
    private static final JsonCodec<Ratio> CODEC = JsonCodec.jsonCodec(Ratio.class);

    @Test
    public void testOfAndOfPercent()
    {
        // Singleton reuse for common endpoints
        assertSame(Ratio.of(0.0), Ratio.ZERO);
        assertSame(Ratio.of(-0.0), Ratio.ZERO);
        assertSame(Ratio.of(1.0), Ratio.ONE);
        assertSame(Ratio.ofPercent(0.0), Ratio.ZERO);
        assertSame(Ratio.ofPercent(-0.0), Ratio.ZERO);
        assertSame(Ratio.ofPercent(100.0), Ratio.ONE);

        // Verify exact decimal conversion without IEEE 754 binary multiplication/division artifacts
        assertEquals(Ratio.of(0.0).toPercent(), 0.0);
        assertEquals(Ratio.of(0.0007).toPercent(), 0.07);
        assertEquals(Ratio.of(0.005).toPercent(), 0.5);
        assertEquals(Ratio.of(0.041).toPercent(), 4.1);
        assertEquals(Ratio.of(0.07).toPercent(), 7.0);
        assertEquals(Ratio.of(0.14).toPercent(), 14.0);
        assertEquals(Ratio.of(0.1999).toPercent(), 19.99);
        assertEquals(Ratio.of(0.29).toPercent(), 29.0);
        assertEquals(Ratio.of(0.5).toPercent(), 50.0);
        assertEquals(Ratio.of(0.58).toPercent(), 58.0);
        assertEquals(Ratio.of(1.0).toPercent(), 100.0);
        assertEquals(Ratio.of(1.5).toPercent(), 150.0);

        assertEquals(Ratio.ofPercent(0).toDouble(), 0.0);
        assertEquals(Ratio.ofPercent(0.07).toDouble(), 0.0007);
        assertEquals(Ratio.ofPercent(0.5).toDouble(), 0.005);
        assertEquals(Ratio.ofPercent(4.1).toDouble(), 0.041);
        assertEquals(Ratio.ofPercent(7).toDouble(), 0.07);
        assertEquals(Ratio.ofPercent(14).toDouble(), 0.14);
        assertEquals(Ratio.ofPercent(19.99).toDouble(), 0.1999);
        assertEquals(Ratio.ofPercent(29).toDouble(), 0.29);
        assertEquals(Ratio.ofPercent(50).toDouble(), 0.5);
        assertEquals(Ratio.ofPercent(58).toDouble(), 0.58);
        assertEquals(Ratio.ofPercent(100).toDouble(), 1.0);
        assertEquals(Ratio.ofPercent(150).toDouble(), 1.5);

        assertEquals(Ratio.of(-0.0).toString(), "0");
        assertEquals(Ratio.ofPercent(-0.0).toString(), "0");
    }

    @Test
    public void testIsZero()
    {
        assertTrue(Ratio.ZERO.isZero());

        assertFalse(Ratio.of(Double.MIN_VALUE).isZero());
        assertFalse(Ratio.of(0.0001).isZero());
        assertFalse(Ratio.ofPercent(50).isZero());
    }

    @Test
    public void testValueEquivalence()
    {
        comparisonTester()
                .addLesserGroup(ImmutableList.of(
                        Ratio.ZERO,
                        Ratio.of(0),
                        Ratio.of(-0.0),
                        Ratio.ofPercent(0),
                        Ratio.ofPercent(-0.0),
                        Ratio.valueOf("0"),
                        Ratio.valueOf("0.0"),
                        Ratio.valueOf("0%"),
                        Ratio.valueOf("0.0%"),
                        Ratio.valueOf(" 0 % ")))
                .addGreaterGroup(ImmutableList.of(
                        Ratio.of(0.00001),
                        Ratio.ofPercent(0.001),
                        Ratio.valueOf("0.00001"),
                        Ratio.valueOf("0.001%")))
                .addGreaterGroup(ImmutableList.of(
                        Ratio.of(0.0007),
                        Ratio.ofPercent(0.07),
                        Ratio.valueOf("0.0007"),
                        Ratio.valueOf("0.07%")))
                .addGreaterGroup(ImmutableList.of(
                        Ratio.of(0.041),
                        Ratio.ofPercent(4.1),
                        Ratio.valueOf("0.041"),
                        Ratio.valueOf("4.1%")))
                .addGreaterGroup(ImmutableList.of(
                        Ratio.of(0.1999),
                        Ratio.ofPercent(19.99),
                        Ratio.valueOf("0.1999"),
                        Ratio.valueOf("19.99%")))
                .addGreaterGroup(ImmutableList.of(
                        Ratio.of(0.29),
                        Ratio.ofPercent(29),
                        Ratio.valueOf("0.29"),
                        Ratio.valueOf("0.290"),
                        Ratio.valueOf("29%"),
                        Ratio.valueOf("29.0%"),
                        Ratio.valueOf(" 29 % ")))
                .addGreaterGroup(ImmutableList.of(
                        Ratio.of(0.505),
                        Ratio.ofPercent(50.5),
                        Ratio.valueOf("0.505"),
                        Ratio.valueOf("50.5%"),
                        Ratio.valueOf("50.50%")))
                .addGreaterGroup(ImmutableList.of(
                        Ratio.ONE,
                        Ratio.of(1),
                        Ratio.ofPercent(100),
                        Ratio.valueOf("1"),
                        Ratio.valueOf("1.0"),
                        Ratio.valueOf("100%")))
                .addGreaterGroup(ImmutableList.of(
                        Ratio.of(1.5),
                        Ratio.ofPercent(150),
                        Ratio.valueOf("1.5"),
                        Ratio.valueOf("150%")))
                .check();
    }

    @Test(dataProvider = "printedValues")
    public void testToString(String expectedString, double value)
    {
        assertEquals(Ratio.of(value).toString(), expectedString);
    }

    @Test
    public void testNonEnglishLocale()
    {
        synchronized (Locale.class) {
            Locale previousDefault = Locale.getDefault();
            Locale previousDisplay = Locale.getDefault(Locale.Category.DISPLAY);
            Locale previousFormat = Locale.getDefault(Locale.Category.FORMAT);
            Locale.setDefault(Locale.GERMAN);
            try {
                for (Object[] entry : printedValues()) {
                    assertEquals(Ratio.of((double) entry[1]).toString(), entry[0]);
                }
            }
            finally {
                Locale.setDefault(previousDefault);
                Locale.setDefault(Locale.Category.DISPLAY, previousDisplay);
                Locale.setDefault(Locale.Category.FORMAT, previousFormat);
            }
        }
    }

    @Test(dataProvider = "parseableValues")
    public void testValueOf(String string, double expectedValue)
    {
        Ratio ratio = Ratio.valueOf(string);
        assertEquals(ratio.toDouble(), expectedValue);
    }

    @Test(expectedExceptions = NullPointerException.class, expectedExceptionsMessageRegExp = "ratio is null")
    public void testValueOfRejectsNull()
    {
        Ratio.valueOf(null);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "ratio is empty")
    public void testValueOfRejectsEmptyString()
    {
        Ratio.valueOf("");
    }

    @Test(dataProvider = "invalidStrings", expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "ratio is not a valid ratio string: .*")
    public void testValueOfRejectsInvalidStrings(String invalid)
    {
        Ratio.valueOf(invalid);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "ratio is infinite: Infinity")
    public void testValueOfRejectsOverflowingNumber()
    {
        Ratio.valueOf("1" + "0".repeat(400));
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "ratio is infinite: Infinity")
    public void testValueOfRejectsOverflowingPercent()
    {
        Ratio.valueOf("1" + "0".repeat(400) + "%");
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "ratio is negative: -0.5")
    public void testOfRejectsNegative()
    {
        Ratio.of(-0.5);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "ratio is infinite: Infinity")
    public void testOfRejectsPositiveInfinity()
    {
        Ratio.of(Double.POSITIVE_INFINITY);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "ratio is infinite: -Infinity")
    public void testOfRejectsNegativeInfinity()
    {
        Ratio.of(Double.NEGATIVE_INFINITY);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "ratio is not a number")
    public void testOfRejectsNaN()
    {
        Ratio.of(Double.NaN);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "percent is negative: -1.0")
    public void testOfPercentRejectsNegative()
    {
        Ratio.ofPercent(-1.0);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "percent is infinite: Infinity")
    public void testOfPercentRejectsPositiveInfinity()
    {
        Ratio.ofPercent(Double.POSITIVE_INFINITY);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "percent is infinite: -Infinity")
    public void testOfPercentRejectsNegativeInfinity()
    {
        Ratio.ofPercent(Double.NEGATIVE_INFINITY);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "percent is not a number")
    public void testOfPercentRejectsNaN()
    {
        Ratio.ofPercent(Double.NaN);
    }

    @Test
    public void testJsonRoundTrip()
            throws Exception
    {
        assertEquals(CODEC.toJson(Ratio.of(0.5)), "\"0.5\"");
        assertEquals(CODEC.fromJson("\"50%\""), Ratio.of(0.5));

        assertJsonRoundTrip(Ratio.ZERO);
        assertJsonRoundTrip(Ratio.ONE);
        assertJsonRoundTrip(Ratio.of(Double.MIN_VALUE));
        assertJsonRoundTrip(Ratio.of(0.000001));
        assertJsonRoundTrip(Ratio.of(0.005));
        assertJsonRoundTrip(Ratio.of(0.12345));
        assertJsonRoundTrip(Ratio.of(0.7));
        assertJsonRoundTrip(Ratio.of(1.5));
        assertJsonRoundTrip(Ratio.of(1_000_000_000));
        assertJsonRoundTrip(Ratio.ofPercent(29));
        assertJsonRoundTrip(Ratio.of(1.0 / 3.0));
        assertJsonRoundTrip(Ratio.of(Double.MAX_VALUE));

        // Verify default Jackson ObjectMapper does not fail on the private single-arg constructor under module-info
        ObjectMapper mapper = new ObjectMapper();
        assertEquals(mapper.writeValueAsString(Ratio.of(0.5)), "\"0.5\"");
        assertEquals(mapper.readValue("\"0.5\"", Ratio.class), Ratio.of(0.5));
        assertEquals(mapper.readValue("\"50%\"", Ratio.class), Ratio.of(0.5));
    }

    private static void assertJsonRoundTrip(Ratio ratio)
    {
        String json = CODEC.toJson(ratio);
        Ratio copy = CODEC.fromJson(json);

        assertThat(copy).isEqualTo(ratio);
    }

    @DataProvider(name = "parseableValues", parallel = true)
    private Object[][] parseableValues()
    {
        return new Object[][] {
                // decimals
                new Object[] {"0", 0.0},
                new Object[] {"0.0", 0.0},
                new Object[] {"0.00001", 0.00001},
                new Object[] {"0.5", 0.5},
                new Object[] {"0.7025", 0.7025},
                new Object[] {"1", 1.0},
                new Object[] {"1.505", 1.505},
                new Object[] {" 0.7 ", 0.7},
                // percentages
                new Object[] {"0%", 0.0},
                new Object[] {"0.0%", 0.0},
                new Object[] {"0.001%", 0.00001},
                new Object[] {"0.07%", 0.0007},
                new Object[] {"0.5%", 0.005},
                new Object[] {"4.1%", 0.041},
                new Object[] {"50%", 0.5},
                new Object[] {"70.25%", 0.7025},
                new Object[] {"100%", 1.0},
                new Object[] {"150.5%", 1.505},
                new Object[] {"1" + "0".repeat(310) + "%", 1e308},
                // percentages with spaces
                new Object[] {"0 %", 0.0},
                new Object[] {" 50% ", 0.5},
                new Object[] {" 70.25 % ", 0.7025},
                new Object[] {"100 %", 1.0},
        };
    }

    @DataProvider(name = "printedValues", parallel = true)
    private Object[][] printedValues()
    {
        return new Object[][] {
                new Object[] {"0", 0.0},
                new Object[] {"0.0001", 0.0001},
                new Object[] {"0.5", 0.5},
                new Object[] {"0.7", 0.7},
                new Object[] {"1", 1.0},
                new Object[] {"1.5", 1.5},
                new Object[] {"12.345", 12.345},
                new Object[] {"10000000", 10_000_000.0},
                new Object[] {"9007199254740991", (double) ((1L << 53) - 1)},
                new Object[] {"9007199254740992", (double) (1L << 53)},
                new Object[] {"10000000000000000000", 1e19},
        };
    }

    @DataProvider(name = "invalidStrings", parallel = true)
    private Object[][] invalidStrings()
    {
        return new Object[][] {
                new Object[] {"   "},
                new Object[] {"%"},
                new Object[] {"-0.5"},
                new Object[] {"+0.5"},
                new Object[] {"-10%"},
                new Object[] {"+10%"},
                new Object[] {".5"},
                new Object[] {".5%"},
                new Object[] {"50."},
                new Object[] {"50.%"},
                new Object[] {"50%%"},
                new Object[] {"50 kg"},
                new Object[] {"1/2"},
                new Object[] {"1.2x4"},
                new Object[] {"1.2x4%"},
                new Object[] {"1e5"},
                new Object[] {"1e5%"},
                new Object[] {"NaN"},
                new Object[] {"NaN%"},
                new Object[] {"Infinity"},
                new Object[] {"Infinity%"},
        };
    }
}
