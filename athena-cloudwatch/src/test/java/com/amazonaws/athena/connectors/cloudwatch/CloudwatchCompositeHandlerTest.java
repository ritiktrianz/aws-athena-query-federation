/*-
 * #%L
 * athena-cloudwatch
 * %%
 * Copyright (C) 2026 Amazon Web Services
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

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.google.common.util.concurrent.UncheckedExecutionException;
import org.junit.Test;
import org.mockito.Mockito;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.cloudwatchlogs.model.CloudWatchLogsException;
import software.amazon.awssdk.services.cloudwatchlogs.model.ResourceNotFoundException;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

import static org.assertj.core.api.Assertions.assertThat;

public class CloudwatchCompositeHandlerTest
{
    @Test
    public void handleException_withResourceNotFound_returnsEntityNotFound()
    {
        // Mock without running the constructor, which would create real AWS clients.
        CloudwatchCompositeHandler handler = Mockito.mock(CloudwatchCompositeHandler.class, Mockito.CALLS_REAL_METHODS);
        Exception result = handler.handleException(resourceNotFound());
        assertThat(result).isInstanceOf(AthenaConnectorException.class);
        assertThat(((AthenaConnectorException) result).getErrorDetails().errorCode())
                .isEqualTo(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString());
    }

    @Test
    public void handleCloudwatchException_accessDeniedCode_returnsAccessDenied()
    {
        assertClassified(cloudWatchLogsException("AccessDeniedException", "not allowed"),
                FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION);
    }

    @Test
    public void handleCloudwatchException_resourceNotFoundException_returnsEntityNotFound()
    {
        assertClassified(resourceNotFound(), FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION);
    }

    @Test
    public void handleCloudwatchException_throttlingCodeWithHttp400_returnsThrottling()
    {
        assertClassified(cloudWatchLogsException("ThrottlingException", "slow down"),
                FederationSourceErrorCode.THROTTLING_EXCEPTION);
    }

    @Test
    public void handleCloudwatchException_clientErrorWithUnknownCode_returnsOriginalException()
    {
        Exception original = cloudWatchLogsException("SomeOtherCode", "unknown");
        assertThat(CloudwatchCompositeHandler.handleCloudwatchException(original)).isSameAs(original);
    }

    @Test
    public void handleCloudwatchException_throttlingWrappedByGuava_returnsThrottling()
    {
        assertClassified(new UncheckedExecutionException(cloudWatchLogsException("ThrottlingException", "slow down")),
                FederationSourceErrorCode.THROTTLING_EXCEPTION);
    }

    @Test
    public void handleCloudwatchException_alreadyClassified_returnsSameInstance()
    {
        Exception classified = new AthenaConnectorException("already classified",
                ErrorDetails.builder().errorCode(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString()).build());
        assertThat(CloudwatchCompositeHandler.handleCloudwatchException(classified)).isSameAs(classified);
    }

    @Test
    public void handleCloudwatchException_unrelatedException_returnsOriginalException()
    {
        Exception original = new IllegalStateException("unrelated");
        assertThat(CloudwatchCompositeHandler.handleCloudwatchException(original)).isSameAs(original);
    }

    @Test
    public void handleCloudwatchException_limitExceededCode_returnsThrottling()
    {
        assertClassified(cloudWatchLogsException("LimitExceededException", "limit hit"),
                FederationSourceErrorCode.THROTTLING_EXCEPTION);
    }

    @Test
    public void handleCloudwatchException_invalidRequestCodes_returnsInvalidInput()
    {
        assertClassified(cloudWatchLogsException("MalformedQueryException", "bad query"),
                FederationSourceErrorCode.INVALID_INPUT_EXCEPTION);
        assertClassified(cloudWatchLogsException("InvalidParameterException", "bad param"),
                FederationSourceErrorCode.INVALID_INPUT_EXCEPTION);
    }

    @Test
    public void handleCloudwatchException_serviceUnavailableCode_returnsInternalService()
    {
        assertClassified(cloudWatchLogsException("ServiceUnavailableException", "service unavailable"),
                FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
    }

    @Test
    public void handleCloudwatchException_cloudWatchLogsExceptionWithoutErrorDetails_returnsOriginalException()
    {
        Exception original = CloudWatchLogsException.builder().statusCode(400).message("no details").build();
        assertThat(CloudwatchCompositeHandler.handleCloudwatchException(original)).isSameAs(original);
    }

    private static void assertClassified(Exception original, FederationSourceErrorCode expectedCode)
    {
        Exception result = CloudwatchCompositeHandler.handleCloudwatchException(original);
        assertThat(result).isInstanceOf(AthenaConnectorException.class);
        assertThat(((AthenaConnectorException) result).getErrorDetails().errorCode())
                .isEqualTo(expectedCode.toString());
        assertThat(result.getCause()).isSameAs(original);
    }

    private static CloudWatchLogsException cloudWatchLogsException(String errorCode, String message)
    {
        return (CloudWatchLogsException) CloudWatchLogsException.builder()
                .statusCode(400)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode(errorCode).build())
                .message(message)
                .build();
    }

    private static ResourceNotFoundException resourceNotFound()
    {
        return ResourceNotFoundException.builder()
                .statusCode(400)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("ResourceNotFoundException").build())
                .message("log group missing")
                .build();
    }
}
