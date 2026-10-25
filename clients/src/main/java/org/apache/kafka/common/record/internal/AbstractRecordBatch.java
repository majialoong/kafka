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
package org.apache.kafka.common.record.internal;

import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.CloseableIterator;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.LongPredicate;

abstract class AbstractRecordBatch implements RecordBatch {
    @Override
    public boolean hasProducerId() {
        return RecordBatch.NO_PRODUCER_ID < producerId();
    }

    @Override
    public long nextOffset() {
        return lastOffset() + 1;
    }

    @Override
    public boolean isCompressed() {
        return compressionType() != CompressionType.NONE;
    }

    /**
     * Fall back to full record decoding for batches without a specialized key scanner.
     */
    public CloseableIterator<Record> skipValueIterator(BufferSupplier bufferSupplier,
                                                      int maxRecordBodySize,
                                                      LongPredicate keyFilter,
                                                      Consumer<ByteBuffer> keyConsumer) {
        Objects.requireNonNull(keyFilter, "keyFilter");
        Objects.requireNonNull(keyConsumer, "keyConsumer");
        CloseableIterator<Record> iterator = streamingIterator(bufferSupplier, maxRecordBodySize);
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public Record next() {
                Record record = iterator.next();
                if (record.keySize() > 0 && keyFilter.test(record.offset()))
                    keyConsumer.accept(record.key());
                return record;
            }

            @Override
            public void close() {
                iterator.close();
            }
        };
    }
}
