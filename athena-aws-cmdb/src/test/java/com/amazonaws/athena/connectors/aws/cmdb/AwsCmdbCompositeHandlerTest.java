/*-
 * #%L
 * athena-aws-cmdb
 * %%
 * Copyright (C) 2019 - 2026 Amazon Web Services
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
package com.amazonaws.athena.connectors.aws.cmdb;

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import org.junit.Test;
import org.mockito.Mockito;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class AwsCmdbCompositeHandlerTest
{
    @Test
    public void handleException_withAccessDenied_returnsAccessDenied()
    {
        AwsCmdbCompositeHandler handler = Mockito.mock(AwsCmdbCompositeHandler.class, Mockito.CALLS_REAL_METHODS);
        Exception result = handler.handleException(awsException("UnauthorizedOperation", 403, "not allowed"));
        assertTrue(result instanceof AthenaConnectorException);
        assertEquals(FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION.toString(),
                ((AthenaConnectorException) result).getErrorDetails().errorCode());
    }

    @Test
    public void handleCmdbException_throttlingCodeWithHttp400_returnsThrottling()
    {
        assertClassified(awsException("RequestLimitExceeded", 400, "slow down"),
                FederationSourceErrorCode.THROTTLING_EXCEPTION);
    }

    @Test
    public void handleCmdbException_noSuchBucket_returnsEntityNotFound()
    {
        assertClassified(awsException("NoSuchBucket", 404, "missing bucket"),
                FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION);
    }

    @Test
    public void handleCmdbException_ec2NotFoundSuffix_returnsEntityNotFound()
    {
        assertClassified(awsException("InvalidInstanceID.NotFound", 400, "missing instance"),
                FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION);
    }

    @Test
    public void handleCmdbException_invalidParameter_returnsInvalidInput()
    {
        assertClassified(awsException("InvalidParameterValue", 400, "bad param"),
                FederationSourceErrorCode.INVALID_INPUT_EXCEPTION);
    }

    @Test
    public void handleCmdbException_expiredToken_returnsInvalidCredentials()
    {
        assertClassified(awsException("ExpiredToken", 403, "token expired"),
                FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION);
    }

    @Test
    public void handleCmdbException_requestTimeout_returnsOperationTimeout()
    {
        assertClassified(awsException("RequestTimeout", 400, "timed out"),
                FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION);
    }

    @Test
    public void handleCmdbException_serviceUnavailable_returnsInternalService()
    {
        assertClassified(awsException("ServiceUnavailable", 503, "unavailable"),
                FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
    }

    @Test
    public void handleCmdbException_unknownCodeUsesHttpStatus_returnsAccessDenied()
    {
        assertClassified(awsException("SomeOtherCode", 403, "denied"),
                FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION);
    }

    @Test
    public void handleCmdbException_missingErrorDetailsAndStatus_returnsInternalService()
    {
        Exception original = AwsServiceException.builder().message("no details").build();
        assertClassified(original, FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
    }

    @Test
    public void handleCmdbException_alreadyClassified_returnsSameInstance()
    {
        Exception classified = new AthenaConnectorException("already classified",
                ErrorDetails.builder().errorCode(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString()).build());
        assertSame(classified, AwsCmdbCompositeHandler.handleCmdbException(classified));
    }

    @Test
    public void handleCmdbException_unrelatedException_returnsOriginalException()
    {
        Exception original = new IllegalStateException("unrelated");
        assertSame(original, AwsCmdbCompositeHandler.handleCmdbException(original));
    }

    @Test
    public void handleCmdbException_causeCycle_returnsOriginalWithoutLooping()
    {
        RuntimeException a = new RuntimeException("a");
        RuntimeException b = new RuntimeException("b", a);
        a.initCause(b);
        assertSame(a, AwsCmdbCompositeHandler.handleCmdbException(a));
    }

    private static void assertClassified(Exception original, FederationSourceErrorCode expectedCode)
    {
        Exception result = AwsCmdbCompositeHandler.handleCmdbException(original);
        assertTrue(result instanceof AthenaConnectorException);
        assertEquals(expectedCode.toString(), ((AthenaConnectorException) result).getErrorDetails().errorCode());
        assertSame(original, result.getCause());
    }

    private static AwsServiceException awsException(String errorCode, int status, String message)
    {
        return AwsServiceException.builder()
                .statusCode(status)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode(errorCode).build())
                .message(message)
                .build();
    }
}
