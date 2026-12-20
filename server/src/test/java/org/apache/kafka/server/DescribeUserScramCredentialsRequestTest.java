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
package org.apache.kafka.server;

import org.apache.kafka.common.message.DescribeUserScramCredentialsRequestData;
import org.apache.kafka.common.message.DescribeUserScramCredentialsRequestData.UserName;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.DescribeUserScramCredentialsRequest;
import org.apache.kafka.common.requests.DescribeUserScramCredentialsResponse;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.config.ServerConfigs;
import org.apache.kafka.test.TestUtils;

import java.io.IOException;
import java.net.Socket;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests DescribeUserScramCredentials on a cluster without SCRAM credentials.
 * AlterUserScramCredentialsRequestTest and PlaintextAdminIntegrationTest cover users with existing credentials.
 */
@ClusterTestDefaults(types = Type.KRAFT)
public class DescribeUserScramCredentialsRequestTest {
    private final ClusterInstance cluster;

    DescribeUserScramCredentialsRequestTest(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    // A broker can handle this request whether or not it is also the controller.
    @ClusterTest(types = {Type.KRAFT, Type.CO_KRAFT})
    public void testDescribeWithEmptyUsers() throws IOException {
        var response = sendDescribeRequest(new DescribeUserScramCredentialsRequestData());

        assertEquals(Errors.NONE.code(), response.data().errorCode());
        assertTrue(response.data().results().isEmpty());
    }

    @ClusterTest
    public void testDescribeWithNullUsers() throws IOException {
        var response = sendDescribeRequest(new DescribeUserScramCredentialsRequestData().setUsers(null));

        assertEquals(Errors.NONE.code(), response.data().errorCode());
        assertTrue(response.data().results().isEmpty());
    }

    @ClusterTest
    public void testDescribeSameUserTwice() throws IOException {
        var user = new UserName().setName("user1");
        var response = sendDescribeRequest(new DescribeUserScramCredentialsRequestData().setUsers(List.of(user, user)));

        assertEquals(Errors.NONE.code(), response.data().errorCode());
        assertEquals(1, response.data().results().size());
        var result = response.data().results().get(0);
        assertEquals(user.name(), result.user());
        assertEquals(Errors.DUPLICATE_RESOURCE.code(), result.errorCode());
        assertEquals("Cannot describe SCRAM credentials for the same user twice in a single request: " + user.name(), result.errorMessage());
        assertTrue(result.credentialInfos().isEmpty());
    }

    @ClusterTest
    public void testUnknownUser() throws IOException {
        var user = new UserName().setName("unknownUser");
        var response = sendDescribeRequest(new DescribeUserScramCredentialsRequestData().setUsers(List.of(user)));

        assertEquals(Errors.NONE.code(), response.data().errorCode());
        assertEquals(1, response.data().results().size());
        var result = response.data().results().get(0);
        assertEquals(user.name(), result.user());
        assertEquals(Errors.RESOURCE_NOT_FOUND.code(), result.errorCode());
        assertEquals("Attempt to describe a user credential that does not exist: " + user.name(), result.errorMessage());
        assertTrue(result.credentialInfos().isEmpty());
    }

    @ClusterTest(
        serverProperties = {
            @ClusterConfigProperty(
                id = 0,
                key = ServerConfigs.AUTHORIZER_CLASS_NAME_CONFIG, value = "org.apache.kafka.metadata.authorizer.StandardAuthorizer"
            )
        }
    )
    public void testDescribeNotAuthorized() throws IOException {
        try (Socket socket = IntegrationTestUtils.connect(cluster.brokerBoundPorts().get(0))) {
            socket.setSoTimeout((int) TestUtils.DEFAULT_MAX_WAIT_MS);
            for (var data : List.of(
                new DescribeUserScramCredentialsRequestData().setUsers(null),
                new DescribeUserScramCredentialsRequestData().setUsers(List.of()),
                new DescribeUserScramCredentialsRequestData().setUsers(List.of(
                    new UserName().setName("user1"), new UserName().setName("user2")))
            )) {
                var request = new DescribeUserScramCredentialsRequest.Builder(data).build();
                DescribeUserScramCredentialsResponse response = IntegrationTestUtils.sendAndReceive(request, socket);
                assertEquals(Errors.CLUSTER_AUTHORIZATION_FAILED.code(), response.data().errorCode());

                int expectedResults = data.users() == null ? 0 : data.users().size();
                assertEquals(expectedResults, response.data().results().size());
                for (var result : response.data().results()) {
                    assertEquals(Errors.CLUSTER_AUTHORIZATION_FAILED.code(), result.errorCode());
                    assertTrue(result.credentialInfos().isEmpty());
                }
            }
        }
    }

    private DescribeUserScramCredentialsResponse sendDescribeRequest(DescribeUserScramCredentialsRequestData data) throws IOException {
        var request = new DescribeUserScramCredentialsRequest.Builder(data).build();
        return IntegrationTestUtils.connectAndReceive(request, cluster.brokerBoundPorts().get(0));
    }
}
