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
package org.apache.kafka.jmh.record;

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.DefaultRecordBatch;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.CloseableIterator;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.nio.ByteBuffer;
import java.security.DigestException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.LongPredicate;

/** Measures record scanning and key hashing, excluding offset-map insertion and disk I/O. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class RecordBatchKeyHashBenchmark {
    private static final int RECORD_COUNT = 32;

    @Param({"LZ4", "GZIP", "ZSTD", "NONE"})
    private CompressionType compressionType;

    @Param({"16", "8192"})
    private int keySize;

    @Param({"1024", "65536", "1048576"})
    private int valueSize;

    @Param({"RANDOM", "ONES"})
    private BaseRecordBatchBenchmark.Bytes bytes = BaseRecordBatchBenchmark.Bytes.RANDOM;

    // Hash either every record or only the last record in the batch.
    @Param({"0", "31"})
    private long firstOffset;

    private DefaultRecordBatch batch;
    private BufferSupplier bufferSupplier;
    private MessageDigest digest;
    private ByteBuffer hashBuffer;
    private LongPredicate keyFilter;

    @Setup
    public void setup() throws NoSuchAlgorithmException {
        Random random = new Random(0);
        SimpleRecord[] records = new SimpleRecord[RECORD_COUNT];
        for (int i = 0; i < records.length; i++) {
            byte[] key = new byte[keySize];
            byte[] value = new byte[valueSize];
            random.nextBytes(key);
            if (bytes == BaseRecordBatchBenchmark.Bytes.ONES) {
                Arrays.fill(value, (byte) 1);
            } else {
                random.nextBytes(value);
            }
            records[i] = new SimpleRecord(i, key, value);
        }
        MemoryRecords memoryRecords = MemoryRecords.withRecords(RecordBatch.MAGIC_VALUE_V2, 0L,
            Compression.of(compressionType).build(), records);
        batch = (DefaultRecordBatch) memoryRecords.batches().iterator().next();
        bufferSupplier = BufferSupplier.create();
        digest = MessageDigest.getInstance("MD5");
        hashBuffer = ByteBuffer.allocate(digest.getDigestLength());
        keyFilter = offset -> offset >= firstOffset;
    }

    @TearDown
    public void tearDown() {
        bufferSupplier.close();
    }

    @Benchmark
    @OperationsPerInvocation(RECORD_COUNT)
    public void streamingIterator(Blackhole blackhole) throws DigestException {
        try (CloseableIterator<Record> iterator = batch.streamingIterator(bufferSupplier, Records.SOFT_MAX_ARRAY_LENGTH)) {
            while (iterator.hasNext()) {
                Record record = iterator.next();
                blackhole.consume(record.offset());
                if (record.hasKey() && record.offset() >= firstOffset) {
                    digest.update(record.key());
                    consumeDigest(blackhole);
                }
            }
        }
    }

    @Benchmark
    @OperationsPerInvocation(RECORD_COUNT)
    public void buildOffsetMapScan(Blackhole blackhole) throws DigestException {
        try (CloseableIterator<Record> iterator = batch.skipValueIterator(
                bufferSupplier, Records.SOFT_MAX_ARRAY_LENGTH, keyFilter, digest::update)) {
            while (iterator.hasNext()) {
                Record record = iterator.next();
                blackhole.consume(record.offset());
                if (record.hasKey() && record.offset() >= firstOffset)
                    consumeDigest(blackhole);
            }
        }
    }

    private void consumeDigest(Blackhole blackhole) throws DigestException {
        digest.digest(hashBuffer.array(), 0, hashBuffer.capacity());
        blackhole.consume(hashBuffer.getLong(0));
        blackhole.consume(hashBuffer.getLong(Long.BYTES));
    }
}
