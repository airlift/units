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

import static java.lang.Long.numberOfLeadingZeros;
import static java.lang.Math.floor;
import static java.lang.Math.multiplyExact;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public final class DataSize
        implements Comparable<DataSize>
{
    public static final DataSize ZERO = new DataSize(0, Unit.BYTE);

    // Unit.values() allocates a new array on each call.
    private static final Unit[] DATASIZE_UNITS = Unit.values();
    private static final DataSize[][] SIZES = new DataSize[DATASIZE_UNITS.length][UnitCache.SIZE];
    private static final UnitCache<String> STRINGS = new UnitCache<>(DATASIZE_UNITS.length);

    /**
     * Creates a {@link DataSize} instance with the provided quantity of the provided {@link Unit}. This
     * value is immediately converted to bytes which might overflow.
     *
     * @param size The quantity of the supplied unit
     * @param unit The unit to use as the default unit for the constructed instance and to convert the size to bytes
     * @throws IllegalArgumentException If the provided size would overflow a long value when converting to bytes
     */
    public static DataSize of(long size, Unit unit)
            throws IllegalArgumentException
    {
        if (size == 0) {
            return ZERO;
        }
        return ofBytes(toBytes(size, unit), unit);
    }

    private static long toBytes(long size, Unit unit)
    {
        requireNonNull(unit, "unit is null");
        if (size < 0) {
            throw new IllegalArgumentException(format("size is negative: %s", size));
        }
        if (unit == Unit.BYTE) {
            return size;
        }
        try {
            return multiplyExact(size, unit.inBytes());
        }
        catch (ArithmeticException e) {
            throw new IllegalArgumentException(format("size is too large to be represented in bytes: %s%s", size, unit.getUnitString()));
        }
    }

    public static DataSize ofBytes(long bytes)
    {
        if (bytes == 0) {
            return ZERO;
        }
        return ofBytes(bytes, Unit.BYTE);
    }

    private static DataSize ofBytes(long bytes, Unit unit)
    {
        if (!isCacheable(bytes)) {
            return new DataSize(bytes, unit);
        }

        DataSize[] cache = SIZES[unit.ordinal()];
        int index = UnitCache.index(bytes);
        DataSize cached = cache[index];
        if (cached == null || cached.bytes != bytes) {
            cached = new DataSize(bytes, unit);
            cache[index] = cached;
        }
        return cached;
    }

    private static boolean isCacheable(long bytes)
    {
        // Cache 0..1023 and their power-of-two multiples, including their JSON byte counts.
        // Arbitrary byte counters should not evict these on every update.
        return Long.numberOfLeadingZeros(bytes) + Long.numberOfTrailingZeros(bytes) >= Long.SIZE - 10;
    }

    /**
     * Prefer {@link DataSize#ofBytes(long)} when conversion to the most 'succinct' unit is not necessary or desirable
     */
    public static DataSize succinctBytes(long bytes)
    {
        if (bytes == 0) {
            return ZERO;
        }
        return ofBytes(bytes, succinctUnit(bytes));
    }

    /**
     * Prefer {@link DataSize#of(long, Unit)} when conversion to the most 'succinct' unit is not necessary or desirable.
     * Otherwise, use {@link DataSize#succinctBytes(long)} since it will not incur rounding and loss of precision.
     *
     * @deprecated use {@link DataSize#succinctBytes(long)} instead, double values are imprecise
     */
    @Deprecated
    public static DataSize succinctDataSize(double size, Unit unit)
    {
        if (size == 0.0) {
            return ZERO;
        }
        long roundedSize = roundDoubleSizeInUnitToLongBytes(size, unit);
        return succinctBytes(roundedSize);
    }

    private final long bytes;
    private final Unit unit;

    /**
     * Private constructor to avoid confusing usage sites with having to pass a number of bytes
     * alongside non-bytes unit
     *
     * @param bytes The number of bytes, regardless of unit
     * @param unit The preferred display unit of this value
     */
    private DataSize(long bytes, Unit unit)
    {
        this.unit = requireNonNull(unit, "unit is null");
        if (!(bytes >= 0)) {
            throw new IllegalArgumentException("bytes is negative");
        }
        this.bytes = bytes;
    }

    /**
     * @deprecated Use {@link DataSize#of(long, Unit)} instead. The imprecise nature of using doubles for DataSize is deprecated for removal
     */
    @Deprecated
    public DataSize(double size, Unit unit)
    {
        this.unit = requireNonNull(unit, "unit is null");
        this.bytes = roundDoubleSizeInUnitToLongBytes(size, unit);
    }

    public long toBytes()
    {
        return bytes;
    }

    /**
     * @deprecated Use {@link DataSize#toBytes()} instead to avoid floating point precision semantics
     */
    @Deprecated
    public double getValue()
    {
        return getValue(this.unit);
    }

    public Unit getUnit()
    {
        return unit;
    }

    /**
     * @deprecated Use {@link DataSize#toBytes()} instead to avoid floating point precision semantics
     */
    @Deprecated
    public double getValue(Unit unit)
    {
        requireNonNull(unit, "unit is null");
        if (unit == Unit.BYTE) {
            return (double) bytes;
        }
        return bytes * (1.0d / unit.inBytes());
    }

    /**
     * @deprecated Use {@link DataSize#toBytes()} instead. This method uses floating point semantics to compute the
     * rounded value which can yield to unexpected loss of precision beyond the intended rounding
     */
    @Deprecated
    public long roundTo(Unit unit)
    {
        requireNonNull(unit, "unit is null");
        if (unit == Unit.BYTE) {
            return bytes;
        }
        double rounded = floor(getValue(unit) + 0.5d);
        if (!(rounded <= Long.MAX_VALUE)) {
            throw new IllegalArgumentException(format("size is too large to be represented in requested unit as a long: %s%s", rounded, unit.getUnitString()));
        }
        return (long) rounded;
    }

    private static Unit succinctUnit(long bytes)
    {
        if (bytes == 0) {
            return Unit.BYTE;
        }
        int index = (63 - numberOfLeadingZeros(bytes)) / 10;
        return DATASIZE_UNITS[index];
    }

    /**
     * @deprecated Use {@link DataSize#to(Unit)} instead. No conversion occurs when calling this method, only the unit
     * used for the default string representation is changed. This has no effect on the unit used during JSON serialization
     */
    @Deprecated
    public DataSize convertTo(Unit unit)
    {
        return to(unit);
    }

    public DataSize to(Unit unit)
    {
        if (unit == this.unit) {
            return this;
        }
        return ofBytes(bytes, requireNonNull(unit, "unit is null"));
    }

    public DataSize succinct()
    {
        return to(succinctUnit(bytes));
    }

    /**
     * @deprecated Use {@link DataSize#succinct()} instead. No conversion occurs when calling this method, only the unit
     * used for the default string representation is changed. This has no effect on the unit used during JSON serialization
     */
    @Deprecated
    public DataSize convertToMostSuccinctDataSize()
    {
        return succinct();
    }

    @JsonValue
    public String toBytesValueString()
    {
        return formatSize(Unit.BYTE);
    }

    @Override
    public String toString()
    {
        return formatSize(unit);
    }

    private String formatSize(Unit unit)
    {
        if (!isCacheable(bytes)) {
            return formatUncached(unit);
        }
        String cached = STRINGS.get(bytes, unit);
        return cached != null ? cached : STRINGS.put(bytes, unit, formatUncached(unit));
    }

    private String formatUncached(Unit unit)
    {
        if (unit == Unit.BYTE) {
            return bytes + unit.getUnitString();
        }
        double unitValue = getValue(unit);
        if (floor(unitValue) == unitValue) {
            return ((long) unitValue) + unit.getUnitString();
        }
        return UnitFormatter.format(unitValue, unit.getUnitString());
    }

    /**
     * Appends the same text as {@link #toString()} to an existing buffer.
     */
    public void appendTo(StringBuilder builder)
    {
        if (unit == Unit.BYTE) {
            builder.append(bytes).append(unit.getUnitString());
            return;
        }
        double unitValue = getValue();
        if (floor(unitValue) == unitValue) {
            builder.append((long) unitValue).append(unit.getUnitString());
            return;
        }
        UnitFormatter.appendTo(builder, unitValue, unit.getUnitString());
    }

    @JsonCreator
    public static DataSize valueOf(String size)
            throws IllegalArgumentException
    {
        long bytes = tryParseBytes(size);
        if (bytes >= 0) {
            return ofBytes(bytes);
        }
        int start = UnitParser.skipWhitespace(size, 0);
        int end = UnitParser.skipNumber(size, start);
        Unit unit = parseUnit(size, start, end);
        if (size.indexOf('.', start) == -1) {
            return of(parseLong(size, start, end), unit);
        }
        return ofBytes(roundDoubleSizeInUnitToLongBytes(UnitParser.parseDouble(size, start, end), unit), unit);
    }

    /**
     * Equivalent to {@code valueOf(size).toBytes()} without constructing a data size.
     */
    public static long parseBytes(String size)
    {
        long bytes = tryParseBytes(size);
        if (bytes >= 0) {
            return bytes;
        }
        int start = UnitParser.skipWhitespace(size, 0);
        int end = UnitParser.skipNumber(size, start);
        Unit unit = parseUnit(size, start, end);
        if (size.indexOf('.', start) == -1) {
            return toBytes(parseLong(size, start, end), unit);
        }
        return roundDoubleSizeInUnitToLongBytes(UnitParser.parseDouble(size, start, end), unit);
    }

    // JSON contains a long followed by B. Leave decimal values, whitespace and
    // other units to the full parser without throwing on valid inputs.
    private static long tryParseBytes(String size)
    {
        requireNonNull(size, "size is null");
        if (size.isEmpty()) {
            throw new IllegalArgumentException("size is empty");
        }
        int end = size.length() - 1;
        if (end < 1 || end > 19 || size.charAt(end) != 'B' || !Character.isDigit(size.charAt(end - 1))) {
            return -1;
        }

        // For compatibility, also accept "-0B" and non-ASCII decimal digits in byte counts.
        boolean negative = size.charAt(0) == '-';
        int index = negative ? 1 : 0;
        long bytes = 0;
        for (; index + 4 <= end; index += 4) {
            int digits = parseFourAsciiDigits(size, index);
            if (digits < 0) {
                break;
            }
            bytes = bytes * 10_000 + digits;
        }
        for (; index < end; index++) {
            int digit = Character.digit(size.charAt(index), 10);
            if (digit < 0) {
                return -1;
            }
            bytes = bytes * 10 + digit;
        }

        // 10^19 < 2^64, so any overflow is negative and falls back to the full parser.
        return negative ? -bytes : bytes;
    }

    private static int parseFourAsciiDigits(String input, int offset)
    {
        // Pack four UTF-16 code units for SWAR, with the first in the low 16 bits.
        long chars = input.charAt(offset) |
                ((long) input.charAt(offset + 1) << 16) |
                ((long) input.charAt(offset + 2) << 32) |
                ((long) input.charAt(offset + 3) << 48);

        // XOR with '0' maps ASCII digits to 0..9. Only these values fit in four
        // bits both before and after adding six to each lane.
        long digits = chars ^ 0x0030_0030_0030_0030L;
        long biased = digits + 0x0006_0006_0006_0006L;
        if (((digits | biased) & 0xFFF0_FFF0_FFF0_FFF0L) != 0) {
            return -1;
        }

        // The high lane of the product holds the weighted sum. Lower lanes cannot carry.
        long weights = (1000L << 48) | (100L << 32) | (10L << 16) | 1L;
        return (int) ((digits * weights) >>> 48);
    }

    private static Unit parseUnit(String size, int start, int end)
    {
        int unitStart = UnitParser.skipWhitespace(size, end);
        int unitEnd = UnitParser.skipLetters(size, unitStart);
        if (end == start || unitEnd == unitStart || UnitParser.skipWhitespace(size, unitEnd) != size.length()) {
            throw new IllegalArgumentException("size is not a valid data size string: " + size);
        }
        return Unit.fromUnitString(size, unitStart, unitEnd);
    }

    private static long parseLong(String digits, int start, int end)
    {
        // At most 18 digits cannot overflow
        if (end - start > 18) {
            try {
                return Long.parseLong(digits, start, end, 10);
            }
            catch (NumberFormatException e) {
                // Report overflow with the "For input string" message of Long.parseLong(String)
                return Long.parseLong(digits.substring(start, end));
            }
        }
        long result = 0;
        for (int i = start; i < end; i++) {
            result = result * 10 + (digits.charAt(i) - '0');
        }
        return result;
    }

    private static long roundDoubleSizeInUnitToLongBytes(double size, Unit unit)
    {
        boolean expression1 = !Double.isInfinite(size);
        if (!expression1) {
            throw new IllegalArgumentException("size is infinite");
        }
        boolean expression = !Double.isNaN(size);
        if (!expression) {
            throw new IllegalArgumentException("size is not a number");
        }
        if (!(size >= 0)) {
            throw new IllegalArgumentException(format("size is negative: %s", size));
        }
        requireNonNull(unit, "unit is null");
        double rounded = floor((size / (1.0d / unit.inBytes())) + 0.5d);
        if (!(rounded <= Long.MAX_VALUE)) {
            throw new IllegalArgumentException(format("size is too large to be represented in requested unit as a long: %s%s", size, unit.getUnitString()));
        }
        return (long) rounded;
    }

    @Override
    public int compareTo(DataSize o)
    {
        return Long.compare(bytes, o.bytes);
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
        return bytes == ((DataSize) o).bytes;
    }

    @Override
    public int hashCode()
    {
        return Long.hashCode(bytes);
    }

    public enum Unit
    {
        //This order is important, it should be in increasing magnitude.
        BYTE(1L, "B"),
        KILOBYTE(1L << 10, "kB"),
        MEGABYTE(1L << 20, "MB"),
        GIGABYTE(1L << 30, "GB"),
        TERABYTE(1L << 40, "TB"),
        PETABYTE(1L << 50, "PB"),
        EXABYTE(1L << 60, "EB");

        private final long bytes;
        private final String unitString;

        Unit(long bytes, String unitString)
        {
            this.bytes = bytes;
            this.unitString = unitString;
        }

        public long inBytes()
        {
            return bytes;
        }

        public String getUnitString()
        {
            return unitString;
        }

        private static Unit fromUnitString(String value, int start, int end)
        {
            int length = end - start;
            if (length == 1 && value.charAt(start) == 'B') {
                return BYTE;
            }
            if (length == 2 && value.charAt(start + 1) == 'B') {
                switch (value.charAt(start)) {
                    case 'k':
                        return KILOBYTE;
                    case 'M':
                        return MEGABYTE;
                    case 'G':
                        return GIGABYTE;
                    case 'T':
                        return TERABYTE;
                    case 'P':
                        return PETABYTE;
                    case 'E':
                        return EXABYTE;
                    default:
                        break;
                }
            }
            throw new IllegalArgumentException("Unknown unit: " + value.substring(start, end));
        }
    }
}
