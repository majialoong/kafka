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

import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.message.DescribeUserScramCredentialsRequestData;
import org.apache.kafka.common.message.DescribeUserScramCredentialsRequestData.UserName;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.annotation.ApiKeyVersionsSource;

import org.junit.jupiter.params.ParameterizedTest;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DescribeUserScramCredentialsRequestTest {

    @ParameterizedTest
    @ApiKeyVersionsSource(apiKey = ApiKeys.DESCRIBE_USER_SCRAM_CREDENTIALS)
    public void testGetErrorResponseWithNullUsers(short version) {
        DescribeUserScramCredentialsRequest request = new DescribeUserScramCredentialsRequest.Builder(
            new DescribeUserScramCredentialsRequestData().setUsers(null)
        ).build(version);

        DescribeUserScramCredentialsResponse response = request.getErrorResponse(
            15, new ClusterAuthorizationException("Not authorized")
        );

        assertEquals(15, response.throttleTimeMs());
        assertEquals(Errors.CLUSTER_AUTHORIZATION_FAILED.code(), response.data().errorCode());
        assertEquals("Not authorized", response.data().errorMessage());
        assertTrue(response.data().results().isEmpty());
        assertEquals(Map.of(Errors.CLUSTER_AUTHORIZATION_FAILED, 1), response.errorCounts());
    }

    @ParameterizedTest
    @ApiKeyVersionsSource(apiKey = ApiKeys.DESCRIBE_USER_SCRAM_CREDENTIALS)
    public void testGetErrorResponseWithEmptyUsers(short version) {
        DescribeUserScramCredentialsRequest request = new DescribeUserScramCredentialsRequest.Builder(
            new DescribeUserScramCredentialsRequestData()
        ).build(version);

        DescribeUserScramCredentialsResponse response = request.getErrorResponse(
            10, new UnknownServerException()
        );

        assertEquals(10, response.throttleTimeMs());
        assertEquals(Errors.UNKNOWN_SERVER_ERROR.code(), response.data().errorCode());
        assertTrue(response.data().results().isEmpty());
        assertEquals(Map.of(Errors.UNKNOWN_SERVER_ERROR, 1), response.errorCounts());
    }

    @ParameterizedTest
    @ApiKeyVersionsSource(apiKey = ApiKeys.DESCRIBE_USER_SCRAM_CREDENTIALS)
    public void testGetErrorResponseWithUsers(short version) {
        DescribeUserScramCredentialsRequest request = new DescribeUserScramCredentialsRequest.Builder(
            new DescribeUserScramCredentialsRequestData().setUsers(List.of(
                new UserName().setName("user1"),
                new UserName().setName("user2")
            ))
        ).build(version);

        DescribeUserScramCredentialsResponse response = request.getErrorResponse(
            20, new ClusterAuthorizationException("Not authorized")
        );

        assertEquals(20, response.throttleTimeMs());
        assertEquals(Errors.CLUSTER_AUTHORIZATION_FAILED.code(), response.data().errorCode());
        assertEquals("Not authorized", response.data().errorMessage());
        assertTrue(response.data().results().isEmpty());
        assertEquals(Map.of(Errors.CLUSTER_AUTHORIZATION_FAILED, 1), response.errorCounts());
    }
}
