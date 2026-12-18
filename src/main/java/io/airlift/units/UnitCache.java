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

/**
 * Bounded cache for immutable results derived from a quantity and a unit.
 * A reader checks the key and uses the result from the same immutable entry.
 * A collision or concurrent replacement can only result in a cache miss.
 */
final class UnitCache<T>
{
    private static final int INDEX_BITS = 8;
    static final int SIZE = 1 << INDEX_BITS;

    private final Entry<T>[][] entries;

    @SuppressWarnings("unchecked")
    UnitCache(int units)
    {
        entries = (Entry<T>[][]) new Entry<?>[units][SIZE];
    }

    T get(long key, Enum<?> unit)
    {
        Entry<T> entry = entries[unit.ordinal()][index(key)];
        return entry != null && entry.key == key ? entry.result : null;
    }

    T put(long key, Enum<?> unit, T result)
    {
        entries[unit.ordinal()][index(key)] = new Entry<>(key, result);
        return result;
    }

    // Fibonacci hashing spreads powers of two and other aligned values over the table.
    static int index(long value)
    {
        return (int) ((value * 0x9E3779B97F4A7C15L) >>> (Long.SIZE - INDEX_BITS));
    }

    private static final class Entry<T>
    {
        private final long key;
        private final T result;

        private Entry(long key, T result)
        {
            this.key = key;
            this.result = result;
        }
    }
}
