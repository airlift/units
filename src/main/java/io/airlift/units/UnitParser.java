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

// Scan the common size and duration grammar without allocating a matcher.
// ^\s*(\d+(?:\.\d+)?)\s*([a-zA-Z]+)\s*$
final class UnitParser
{
    private static final double[] POWERS_OF_TEN = {1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14};

    private UnitParser() {}

    // Same character set as the regex \s
    static boolean isWhitespace(char c)
    {
        return c == ' ' || (c >= '\t' && c <= '\r');
    }

    static int skipWhitespace(String value, int index)
    {
        while (index < value.length() && isWhitespace(value.charAt(index))) {
            index++;
        }
        return index;
    }

    static int skipLetters(String value, int index)
    {
        while (index < value.length()) {
            char c = value.charAt(index);
            if ((c < 'a' || c > 'z') && (c < 'A' || c > 'Z')) {
                break;
            }
            index++;
        }
        return index;
    }

    private static int skipDigits(String value, int index)
    {
        while (index < value.length()) {
            char c = value.charAt(index);
            if (c < '0' || c > '9') {
                break;
            }
            index++;
        }
        return index;
    }

    // Returns the end of \d+(?:\.\d+)? starting at index, or index if there is no match
    static int skipNumber(String value, int index)
    {
        int end = skipDigits(value, index);
        if (end == index || end == value.length() || value.charAt(end) != '.') {
            return end;
        }
        int fractionEnd = skipDigits(value, end + 1);
        return fractionEnd == end + 1 ? end : fractionEnd;
    }

    // Same result as Double.parseDouble for a match of skipNumber
    static double parseDouble(String number, int start, int end)
    {
        // With at most 15 digits and a dot, both operands are exact doubles and the division
        // rounds correctly. For integers of up to 16 digits only the cast to double rounds.
        if (end - start <= 16) {
            long mantissa = 0;
            int scale = 0;
            boolean fraction = false;
            for (int i = start; i < end; i++) {
                char c = number.charAt(i);
                if (c == '.') {
                    fraction = true;
                    continue;
                }
                mantissa = mantissa * 10 + (c - '0');
                if (fraction) {
                    scale++;
                }
            }
            return mantissa / POWERS_OF_TEN[scale];
        }
        return Double.parseDouble(number.substring(start, end));
    }
}
