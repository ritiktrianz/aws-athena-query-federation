/*-
 * #%L
 * athena-cloudwatch
 * %%
 * Copyright (C) 2019 - 2025 Amazon Web Services
 * %%
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * #L%
 */
package com.amazonaws.athena.connectors.cloudwatch;

import com.amazonaws.athena.connector.lambda.ThrottlingInvoker;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import software.amazon.awssdk.services.cloudwatchlogs.CloudWatchLogsClient;
import software.amazon.awssdk.services.cloudwatchlogs.model.DescribeLogGroupsRequest;
import software.amazon.awssdk.services.cloudwatchlogs.model.DescribeLogGroupsResponse;
import software.amazon.awssdk.services.cloudwatchlogs.model.DescribeLogStreamsRequest;
import software.amazon.awssdk.services.cloudwatchlogs.model.DescribeLogStreamsResponse;
import software.amazon.awssdk.services.cloudwatchlogs.model.LogGroup;
import software.amazon.awssdk.services.cloudwatchlogs.model.LogStream;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import com.google.common.util.concurrent.UncheckedExecutionException;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doReturn;
import static org.assertj.core.api.Assertions.assertThat;

@RunWith(MockitoJUnitRunner.class)
public class CloudwatchTableResolverTest {
    
    private static final String TEST_LOG_GROUP = "test-group";
    private static final String EXPECTED_FUNCTION_LATEST = "test-function$LATEST";
    private static final String ACTUAL_LOG_STREAM = "test-stream";
    private static final String NO_SUCH_SCHEMA_MESSAGE = "No such schema";
    private static final String GROUP_15 = "group-15";
    private static final String STREAM_15 = "stream-15";
    private static final String TOKEN_1 = "token1";
    private static final int PAGINATION_SIZE = 10;
    private static final int TOTAL_ITEMS = 20;
    private static final int THROTTLE_LIMIT = 100;
    
    @Mock
    private CloudWatchLogsClient mockAwsLogs;

    @Mock
    private ThrottlingInvoker mockInvoker;

    private CloudwatchTableResolver resolver;

    @Before
    public void setUp() throws TimeoutException {
            Mockito.lenient().when(mockInvoker.invoke(Mockito.any()))
                    .thenAnswer(invocation -> {
                        Callable<Object> callable = invocation.getArgument(0);
                            return callable.call();
                    });
            Mockito.lenient().when(mockInvoker.invoke(Mockito.any(), Mockito.anyLong()))
                    .thenAnswer(invocation -> {
                        Callable<Object> callable = invocation.getArgument(0);
                            return callable.call();
                    });
            resolver = new CloudwatchTableResolver(mockInvoker, mockAwsLogs, THROTTLE_LIMIT, THROTTLE_LIMIT);
    }

    @Test
    public void validateTable_withLowercaseLatest_resolvesToActualLambdaLogStreamName() {
            doReturn(DescribeLogGroupsResponse.builder()
                    .logGroups(LogGroup.builder().logGroupName(TEST_LOG_GROUP).build())
                    .build())
                    .when(mockAwsLogs).describeLogGroups(any(DescribeLogGroupsRequest.class));

            doReturn(DescribeLogStreamsResponse.builder()
                    .logStreams(LogStream.builder().logStreamName(EXPECTED_FUNCTION_LATEST).build())
                    .build())
                    .when(mockAwsLogs).describeLogStreams(any(DescribeLogStreamsRequest.class));

            CloudwatchTableName result = resolver.validateTable(new TableName(TEST_LOG_GROUP, "test-function$latest"));
            assertEquals(EXPECTED_FUNCTION_LATEST, result.getLogStreamName());
    }

    @Test
    public void validateTable_withCaseInsensitiveMatching_returnsActualCasingFromCloudwatch() {
            doReturn(DescribeLogGroupsResponse.builder()
                    .logGroups(LogGroup.builder().logGroupName(TEST_LOG_GROUP).build())
                    .build())
                    .when(mockAwsLogs).describeLogGroups(any(DescribeLogGroupsRequest.class));

            doReturn(DescribeLogStreamsResponse.builder()
                    .logStreams(LogStream.builder().logStreamName(ACTUAL_LOG_STREAM).build())
                    .build())
                    .when(mockAwsLogs).describeLogStreams(any(DescribeLogStreamsRequest.class));

            CloudwatchTableName result = resolver.validateTable(new TableName("Test-Group", "Test-Stream"));
            assertEquals(TEST_LOG_GROUP, result.getLogGroupName());
            assertEquals(ACTUAL_LOG_STREAM, result.getLogStreamName());
    }

    @Test
    public void validateSchema_withNonExistentSchema_throwsException() {
        try {
            doReturn(DescribeLogGroupsResponse.builder().build())
                .when(mockAwsLogs).describeLogGroups(any(DescribeLogGroupsRequest.class));
            resolver.validateSchema("non-existent-schema");
            fail("Expected AthenaConnectorException to be thrown");
        } catch (AthenaConnectorException e) {
            assertThat(e.getErrorDetails().errorCode()).isEqualTo(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString());
            assertThat(e.getMessage()).contains(NO_SUCH_SCHEMA_MESSAGE);
        }
    }

    @Test
    public void validateTable_withNonExistentTable_throwsException() {
        try {
        doReturn(DescribeLogGroupsResponse.builder()
                .logGroups(LogGroup.builder().logGroupName(TEST_LOG_GROUP).build())
                .build())
                .when(mockAwsLogs).describeLogGroups(any(DescribeLogGroupsRequest.class));

        doReturn(DescribeLogStreamsResponse.builder().build())
                .when(mockAwsLogs).describeLogStreams(any(DescribeLogStreamsRequest.class));
            resolver.validateTable(new TableName(TEST_LOG_GROUP, "non-existent-stream"));
            fail("Expected AthenaConnectorException to be thrown");
        } catch (AthenaConnectorException e) {
            assertThat(e.getErrorDetails().errorCode()).isEqualTo(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString());
            assertThat(e.getMessage()).contains("No such table");
        }
    }

    @Test
    public void validateSchema_whenLoaderThrowsCheckedException_throwsInternalServiceWithCause() throws TimeoutException {
        Mockito.doThrow(new TimeoutException("throttled")).when(mockInvoker).invoke(Mockito.any());
        try {
            resolver.validateSchema(TEST_LOG_GROUP);
            fail("Expected AthenaConnectorException to be thrown");
        } catch (AthenaConnectorException e) {
            assertThat(e.getErrorDetails().errorCode()).isEqualTo(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString());
            assertThat(e.getCause()).isInstanceOf(ExecutionException.class);
            assertThat(e.getCause().getCause()).isInstanceOf(TimeoutException.class);
        }
    }

    @Test
    public void validateTable_whenLoaderThrowsCheckedException_throwsInternalServiceWithCause() throws TimeoutException {
        doReturn(DescribeLogGroupsResponse.builder()
                .logGroups(LogGroup.builder().logGroupName(TEST_LOG_GROUP).build())
                .build())
                .when(mockAwsLogs).describeLogGroups(any(DescribeLogGroupsRequest.class));
        // Resolve the schema first so the timeout happens on the table lookup.
        resolver.validateSchema(TEST_LOG_GROUP);
        Mockito.doThrow(new TimeoutException("throttled")).when(mockInvoker).invoke(Mockito.any());
        try {
            resolver.validateTable(new TableName(TEST_LOG_GROUP, ACTUAL_LOG_STREAM));
            fail("Expected AthenaConnectorException to be thrown");
        } catch (AthenaConnectorException e) {
            assertThat(e.getErrorDetails().errorCode()).isEqualTo(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString());
            assertThat(e.getCause()).isInstanceOf(ExecutionException.class);
        }
    }

    @Test
    public void validateSchema_whenLoaderThrowsUnclassifiedException_rethrowsUncheckedExecutionException() {
        Mockito.doThrow(new IllegalStateException("boom"))
                .when(mockAwsLogs).describeLogGroups(any(DescribeLogGroupsRequest.class));
        try {
            resolver.validateSchema(TEST_LOG_GROUP);
            fail("Expected UncheckedExecutionException to be thrown");
        } catch (UncheckedExecutionException e) {
            assertThat(e.getCause()).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    public void validateSchemaAndTable_withPagination_findsItemsAcrossMultiplePages() {
            List<LogGroup> logGroups = new ArrayList<>();
            List<LogStream> logStreams = new ArrayList<>();

            for (int i = 0; i < TOTAL_ITEMS; i++) {
                logGroups.add(LogGroup.builder().logGroupName("group-" + i).build());
                logStreams.add(LogStream.builder().logStreamName("stream-" + i).build());
            }

            doReturn(DescribeLogGroupsResponse.builder()
                    .logGroups(logGroups.subList(0, PAGINATION_SIZE))
                    .nextToken(TOKEN_1)
                    .build())
                    .doReturn(DescribeLogGroupsResponse.builder()
                            .logGroups(logGroups.subList(PAGINATION_SIZE, TOTAL_ITEMS))
                            .build())
                    .when(mockAwsLogs).describeLogGroups(any(DescribeLogGroupsRequest.class));

            doReturn(DescribeLogStreamsResponse.builder()
                    .logStreams(logStreams.subList(0, PAGINATION_SIZE))
                    .nextToken(TOKEN_1)
                    .build())
                    .doReturn(DescribeLogStreamsResponse.builder()
                            .logStreams(logStreams.subList(PAGINATION_SIZE, TOTAL_ITEMS))
                            .build())
                    .when(mockAwsLogs).describeLogStreams(any(DescribeLogStreamsRequest.class));

            try {
                resolver.validateSchema(TEST_LOG_GROUP);
                fail("Expected AthenaConnectorException to be thrown");
            } catch (AthenaConnectorException e) {
                assertThat(e.getErrorDetails().errorCode()).isEqualTo(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString());
                assertThat(e.getMessage()).contains(NO_SUCH_SCHEMA_MESSAGE);
            }

            String result = resolver.validateSchema(GROUP_15);
            assertEquals(GROUP_15, result);

            CloudwatchTableName tableResult = resolver.validateTable(new TableName(GROUP_15, STREAM_15));
            assertEquals(GROUP_15, tableResult.getLogGroupName());
            assertEquals(STREAM_15, tableResult.getLogStreamName());
    }

    @Test
    public void validateTable_withCacheHit_usesCachedValue(){
        String testSchema = "cached-schema";
        String testTable = "cached-table";
        
        doReturn(DescribeLogGroupsResponse.builder()
                .logGroups(LogGroup.builder().logGroupName(testSchema).build())
                .build())
                .when(mockAwsLogs).describeLogGroups(any(DescribeLogGroupsRequest.class));

        doReturn(DescribeLogStreamsResponse.builder()
                .logStreams(LogStream.builder().logStreamName(testTable).build())
                .build())
                .when(mockAwsLogs).describeLogStreams(any(DescribeLogStreamsRequest.class));

        TableName tableName = new TableName(testSchema, testTable);
        
        // First call should hit the API
        CloudwatchTableName firstResult = resolver.validateTable(tableName);
        assertEquals(testSchema, firstResult.getLogGroupName());
        assertEquals(testTable, firstResult.getLogStreamName());
        
        // Second call should use cache (verify API is not called again)
        CloudwatchTableName secondResult = resolver.validateTable(tableName);
        assertEquals(testSchema, secondResult.getLogGroupName());
        assertEquals(testTable, secondResult.getLogStreamName());
        
        // Verify API was only called once for the table (cache hit on second call)
        Mockito.verify(mockAwsLogs, Mockito.times(1)).describeLogStreams(any(DescribeLogStreamsRequest.class));
    }

    @Test
    public void validateSchema_withCacheHit_usesCachedValue(){
        String testSchema = "cached-schema-name";
        
        doReturn(DescribeLogGroupsResponse.builder()
                .logGroups(LogGroup.builder().logGroupName(testSchema).build())
                .build())
                .when(mockAwsLogs).describeLogGroups(any(DescribeLogGroupsRequest.class));

        // First call should hit the API
        String firstResult = resolver.validateSchema(testSchema);
        assertEquals(testSchema, firstResult);
        
        // Second call should use cache (verify API is not called again)
        String secondResult = resolver.validateSchema(testSchema);
        assertEquals(testSchema, secondResult);
        
        // Verify API was only called once (cache hit on second call)
        Mockito.verify(mockAwsLogs, Mockito.times(1)).describeLogGroups(any(DescribeLogGroupsRequest.class));
    }

    @Test
    public void validateTable_withLambdaPathCasingOptimization_usesLatestPrefixInApiCall() {
        String testSchema = "lambda-schema";
        String lambdaFunctionName = "test-function";
        String tableWithLatest = lambdaFunctionName + "$latest";
        String actualLogStream = lambdaFunctionName + "$LATEST";
        
        doReturn(DescribeLogGroupsResponse.builder()
                .logGroups(LogGroup.builder().logGroupName(testSchema).build())
                .build())
                .when(mockAwsLogs).describeLogGroups(any(DescribeLogGroupsRequest.class));

        doReturn(DescribeLogStreamsResponse.builder()
                .logStreams(LogStream.builder().logStreamName(actualLogStream).build())
                .build())
                .when(mockAwsLogs).describeLogStreams(any(DescribeLogStreamsRequest.class));

        CloudwatchTableName result = resolver.validateTable(new TableName(testSchema, tableWithLatest));
        assertEquals(testSchema, result.getLogGroupName());
        assertEquals(actualLogStream, result.getLogStreamName());
        
        // Verify that the lambda pattern optimization was used (should use logStreamNamePrefix with $LATEST)
        Mockito.verify(mockAwsLogs).describeLogStreams(argThat((DescribeLogStreamsRequest request) ->
            request.logStreamNamePrefix() != null && request.logStreamNamePrefix().contains("$LATEST")
        ));
    }
}