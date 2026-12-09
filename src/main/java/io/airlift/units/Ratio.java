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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

import java.math.BigDecimal;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.lang.Math.floor;
import static java.util.Objects.requireNonNull;

/**
 * An immutable, non-negative, finite dimensionless ratio (unbounded above, including values greater than {@code 1}).
 * <p>
 * Values can be parsed from non-negative decimal strings (e.g., {@code "0.7"}, {@code "1.5"}) or percentage strings
 * with a trailing {@code %} suffix (e.g., {@code "70%"}, {@code "150%"}). String and JSON representations use
 * decimal notation.
 */
public final class Ratio
        implements Comparable<Ratio>
{
    private static final Pattern PATTERN = Pattern.compile("^\\s*(\\d+(?:\\.\\d+)?)\\s*+(%?)\\s*$");

    public static final Ratio ZERO = new Ratio(0);
    public static final Ratio ONE = new Ratio(1);

    public static Ratio of(double value)
    {
        if (value == 0.0) {
            return ZERO;
        }
        if (value == 1.0) {
            return ONE;
        }
        return new Ratio(value);
    }

    public static Ratio ofPercent(double percent)
    {
        if (percent == 0.0) {
            return ZERO;
        }
        if (percent == 100.0) {
            return ONE;
        }
        if (Double.isInfinite(percent)) {
            throw new IllegalArgumentException("percent is infinite: " + percent);
        }
        if (Double.isNaN(percent)) {
            throw new IllegalArgumentException("percent is not a number");
        }
        if (percent < 0) {
            throw new IllegalArgumentException("percent is negative: " + percent);
        }

        return of(BigDecimal.valueOf(percent).scaleByPowerOfTen(-2).doubleValue());
    }

    private final double value;

    @JsonCreator(mode = JsonCreator.Mode.DISABLED)
    private Ratio(double value)
    {
        if (Double.isInfinite(value)) {
            throw new IllegalArgumentException("ratio is infinite: " + value);
        }
        if (Double.isNaN(value)) {
            throw new IllegalArgumentException("ratio is not a number");
        }
        if (value < 0) {
            throw new IllegalArgumentException("ratio is negative: " + value);
        }

        // Normalize -0.0 to 0.0 for consistent equals, hashCode, and compareTo
        this.value = value == 0.0 ? 0.0 : value;
    }

    public double toDouble()
    {
        return value;
    }

    public double toPercent()
    {
        return BigDecimal.valueOf(value).scaleByPowerOfTen(2).doubleValue();
    }

    public boolean isZero()
    {
        return value == 0.0;
    }

    @JsonValue
    @Override
    public String toString()
    {
        // Fast path for exact integer ratios representable in a double without precision loss
        if (value < (1L << 53) && floor(value) == value) {
            return Long.toString((long) value);
        }
        return BigDecimal.valueOf(value).stripTrailingZeros().toPlainString();
    }

    @JsonCreator
    public static Ratio valueOf(String ratio)
            throws IllegalArgumentException
    {
        requireNonNull(ratio, "ratio is null");
        if (ratio.isEmpty()) {
            throw new IllegalArgumentException("ratio is empty");
        }

        Matcher matcher = PATTERN.matcher(ratio);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("ratio is not a valid ratio string: " + ratio);
        }

        String number = matcher.group(1);
        if (matcher.group(2).equals("%")) {
            return of(Double.parseDouble(number + "e-2"));
        }
        return of(Double.parseDouble(number));
    }

    @Override
    public int compareTo(Ratio o)
    {
        return Double.compare(value, o.value);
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
        Ratio that = (Ratio) o;
        return Double.compare(value, that.value) == 0;
    }

    @Override
    public int hashCode()
    {
        return Double.hashCode(value);
    }
}
