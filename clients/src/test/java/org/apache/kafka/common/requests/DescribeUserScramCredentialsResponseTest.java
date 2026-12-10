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
package org.apache.kafka.common.requests;

import org.apache.kafka.common.message.DescribeUserScramCredentialsResponseData;
import org.apache.kafka.common.message.DescribeUserScramCredentialsResponseData.DescribeUserScramCredentialsResult;
import org.apache.kafka.common.protocol.Errors;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class DescribeUserScramCredentialsResponseTest {

    @Test
    public void testErrorCountsWithTopLevelError() {
        DescribeUserScramCredentialsResponse response = new DescribeUserScramCredentialsResponse(
            new DescribeUserScramCredentialsResponseData()
                .setErrorCode(Errors.CLUSTER_AUTHORIZATION_FAILED.code())
        );

        assertEquals(Map.of(Errors.CLUSTER_AUTHORIZATION_FAILED, 1), response.errorCounts());
    }

    @Test
    public void testErrorCountsWithUserLevelResults() {
        DescribeUserScramCredentialsResponse response = new DescribeUserScramCredentialsResponse(
            new DescribeUserScramCredentialsResponseData()
                .setErrorCode(Errors.NONE.code())
                .setResults(List.of(
                    new DescribeUserScramCredentialsResult()
                        .setUser("user1")
                        .setErrorCode(Errors.NONE.code()),
                    new DescribeUserScramCredentialsResult()
                        .setUser("user2")
                        .setErrorCode(Errors.RESOURCE_NOT_FOUND.code()),
                    new DescribeUserScramCredentialsResult()
                        .setUser("user3")
                        .setErrorCode(Errors.DUPLICATE_RESOURCE.code())
                ))
        );

        assertEquals(
            Map.of(
                Errors.NONE, 2,
                Errors.RESOURCE_NOT_FOUND, 1,
                Errors.DUPLICATE_RESOURCE, 1
            ),
            response.errorCounts()
        );
    }
}
