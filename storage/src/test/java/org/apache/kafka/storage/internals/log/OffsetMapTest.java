/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.storage.internals.log;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class OffsetMapTest {

    private static final int MEMORY_SIZE = 4096;

    static Stream<String> hashAlgorithms() {
        return Stream.of("MD2", "MD5", "SHA-1", "SHA-256", "SHA-384", "SHA-512");
    }

    static Stream<Arguments> algorithmsAndItems() {
        return hashAlgorithms().flatMap(algorithm ->
            IntStream.of(10, 100, 1000, 5000).mapToObj(items -> Arguments.of(algorithm, items)));
    }

    @ParameterizedTest
    @MethodSource("algorithmsAndItems")
    public void testBasicValidation(String algorithm, int items) throws Exception {
        int bytesPerEntry = MessageDigest.getInstance(algorithm).getDigestLength() + 8;
        SkimpyOffsetMap map = new SkimpyOffsetMap(items * bytesPerEntry * 2, algorithm);
        IntStream.range(0, items).forEach(i -> assertDoesNotThrow(() -> map.put(key(i), i)));
        for (int i = 0; i < items; i++) {
            assertEquals(i, map.get(key(i)));
        }
    }

    @ParameterizedTest
    @MethodSource("hashAlgorithms")
    public void testChunkedAndCompleteKeysAreInterchangeable(String algorithm) throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE, algorithm);
        int items = 10;

        for (int i = 0; i < items; i++) {
            if (i % 2 == 0) {
                map.put(key(i), i);
            } else {
                map.updateKey(key(i));
                map.putKey(i);
            }
        }
        assertEquals(items, map.size());
        assertEquals(items - 1, map.latestOffset());
        for (int i = 0; i < items; i++) {
            assertEquals(i, map.get(key(i)));
            if (i % 2 == 0) {
                map.updateKey(key(i));
                map.putKey(items + i);
            } else {
                map.put(key(i), items + i);
            }
            assertEquals(items + i, map.get(key(i)));
        }
        assertEquals(items, map.size());
        assertEquals(2 * items - 1, map.latestOffset());
    }

    @ParameterizedTest
    @MethodSource("hashAlgorithms")
    public void testKeyCanBeSplitAtAnyByte(String algorithm) throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE, algorithm);
        byte[] key = new byte[257];
        for (int i = 0; i < key.length; i++)
            key[i] = (byte) i;

        for (int split = 0; split <= key.length; split++) {
            map.updateKey(ByteBuffer.wrap(key, 0, split));
            map.updateKey(ByteBuffer.wrap(key, split, key.length - split));
            map.putKey(split);
            assertEquals(split, map.get(ByteBuffer.wrap(key)));
            assertEquals(1, map.size());
            assertEquals(split, map.latestOffset());
        }
    }

    @ParameterizedTest
    @MethodSource("hashAlgorithms")
    public void testKeyChunkCanBeReused(String algorithm) throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE, algorithm);
        ByteBuffer chunk = ByteBuffer.allocate(2);
        chunk.put(new byte[] {1, 2}).flip();
        map.updateKey(chunk);
        assertEquals(chunk.limit(), chunk.position());
        chunk.clear().put(new byte[] {3, 4}).flip();
        map.updateKey(chunk);
        Arrays.fill(chunk.array(), (byte) 0);
        map.putKey(100);

        chunk.clear().put(new byte[] {5, 6}).flip();
        map.updateKey(chunk);
        map.putKey(200);
        Arrays.fill(chunk.array(), (byte) 0);

        assertEquals(100, map.get(ByteBuffer.wrap(new byte[] {1, 2, 3, 4})));
        assertEquals(200, map.get(ByteBuffer.wrap(new byte[] {5, 6})));
        assertEquals(2, map.size());
        assertEquals(200, map.latestOffset());
    }

    @ParameterizedTest
    @MethodSource("hashAlgorithms")
    public void testPutEmptyKey(String algorithm) throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE, algorithm);
        ByteBuffer emptyKey = ByteBuffer.allocate(0);

        map.putKey(1);
        assertEquals(1, map.get(emptyKey));
        map.put(emptyKey, 2);
        assertEquals(2, map.get(emptyKey));
        map.updateKey(emptyKey);
        map.putKey(3);
        assertEquals(3, map.get(emptyKey));
        map.putKey(4);

        assertEquals(4, map.get(emptyKey));
        assertEquals(1, map.size());
        assertEquals(4, map.latestOffset());
    }

    @ParameterizedTest
    @MethodSource("hashAlgorithms")
    public void testPendingKeyRejectsGetAndPut(String algorithm) throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE, algorithm);
        map.put(key(0), 0);
        byte[] pendingKey = {1, 2, 3, 4};
        map.updateKey(ByteBuffer.wrap(pendingKey, 0, 2));

        assertThrows(IllegalStateException.class, () -> map.get(key(0)));
        assertThrows(IllegalStateException.class, () -> map.put(key(1), 1));
        assertEquals(1, map.size());
        assertEquals(0, map.latestOffset());

        map.updateKey(ByteBuffer.wrap(pendingKey, 2, 2));
        map.putKey(1);
        assertEquals(1, map.get(ByteBuffer.wrap(pendingKey)));
        assertEquals(0, map.get(key(0)));
        map.put(key(2), 2);
        assertEquals(2, map.get(key(2)));
    }

    @ParameterizedTest
    @MethodSource("hashAlgorithms")
    public void testClearDiscardsPendingKey(String algorithm) throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE, algorithm);
        map.put(key(0), 0);
        map.updateKey(key(1));
        map.clear();

        assertEquals(0, map.size());
        assertEquals(-1, map.latestOffset());
        assertEquals(-1, map.get(key(0)));
        map.putKey(2);
        assertEquals(2, map.get(ByteBuffer.allocate(0)));
        map.updateKey(key(3));
        map.putKey(3);
        assertEquals(3, map.get(key(3)));
        assertEquals(2, map.size());
    }

    @ParameterizedTest
    @MethodSource("hashAlgorithms")
    public void testPutKeyWhenFull(String algorithm) throws Exception {
        int bytesPerEntry = MessageDigest.getInstance(algorithm).getDigestLength() + Long.BYTES;
        SkimpyOffsetMap map = new SkimpyOffsetMap(2 * bytesPerEntry, algorithm);
        map.put(key(1), 1);
        map.updateKey(key(2));
        map.putKey(2);

        // A full map rejects updates to existing keys too.
        map.updateKey(key(1));
        assertThrows(IllegalArgumentException.class, () -> map.putKey(3));
        assertEquals(1, map.get(key(1)));
        map.updateKey(key(3));
        assertThrows(IllegalArgumentException.class, () -> map.putKey(3));
        assertEquals(-1, map.get(key(3)));
        assertThrows(IllegalArgumentException.class, () -> map.put(key(1), 3));
        assertEquals(2, map.get(key(2)));
        assertEquals(2, map.size());
        assertEquals(2, map.latestOffset());
    }

    @Test
    public void testClear() throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE);
        IntStream.range(0, 10).forEach(i -> assertDoesNotThrow(() -> map.put(key(i), i)));
        for (int i = 0; i < 10; i++) {
            assertEquals(i, map.get(key(i)));
        }
        map.clear();
        for (int i = 0; i < 10; i++) {
            assertEquals(-1, map.get(key(i)));
        }
    }

    @ParameterizedTest
    @MethodSource("hashAlgorithms")
    public void testGetWhenFull(String algorithm) throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE, algorithm);
        int i = 37;
        while (map.size() < map.slots()) {
            map.put(key(i), i);
            i++;
        }
        assertEquals(-1, map.get(key(i)));
        assertEquals(i - 1, map.get(key(i - 1)));
    }

    @Test
    public void testUpdateLatestOffset() throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE);
        int i = 37;
        while (map.size() < map.slots()) {
            map.put(key(i), i);
            i++;
        }
        int lastOffsets = 40;
        assertEquals(i - 1, map.get(key(i - 1)));
        map.updateLatestOffset(lastOffsets);
        assertEquals(lastOffsets, map.get(key(lastOffsets)));
    }

    @Test
    public void testLatestOffset() throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE);
        int i = 37;
        while (map.size() < map.slots()) {
            map.put(key(i), i);
            i++;
        }
        assertEquals(i - 1, map.latestOffset());
    }

    @Test
    public void testUtilization() throws Exception {
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE);
        int i = 37;
        assertEquals(0.0, map.utilization());
        while (map.size() < map.slots()) {
            map.put(key(i), i);
            assertEquals((double) map.size() / map.slots(), map.utilization());
            i++;
        }
    }

    @ParameterizedTest
    @MethodSource("hashAlgorithms")
    void testBytesPerEntryMatchesDigestLength(String algorithm) throws Exception {
        int expected = MessageDigest.getInstance(algorithm).getDigestLength() + 8;
        SkimpyOffsetMap map = new SkimpyOffsetMap(MEMORY_SIZE, algorithm);
        assertEquals(expected, map.bytesPerEntry);
    }

    @Test
    void testUnknownAlgorithmThrows() {
        assertThrows(NoSuchAlgorithmException.class, () -> new SkimpyOffsetMap(MEMORY_SIZE, "NOT-A-REAL-HASH"));
    }

    private ByteBuffer key(Integer key) {
        return ByteBuffer.wrap(key.toString().getBytes());
    }
}
