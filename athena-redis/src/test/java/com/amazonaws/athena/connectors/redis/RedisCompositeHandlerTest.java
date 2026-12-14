/*-
 * #%L
 * athena-redis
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
package com.amazonaws.athena.connectors.redis;

import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connectors.redis.lettuce.RedisConnectionFactory;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisConnectionException;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.Test;
import org.mockito.Mockito;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import software.amazon.awssdk.services.glue.model.GlueException;

import java.net.ConnectException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class RedisCompositeHandlerTest
{
    @Test
    public void handleException_withEntityNotFound_returnsEntityNotFound()
    {
        RedisCompositeHandler handler = Mockito.mock(RedisCompositeHandler.class, Mockito.CALLS_REAL_METHODS);
        Exception result = handler.handleException(EntityNotFoundException.builder().message("table missing").build());
        assertTrue(result instanceof AthenaConnectorException);
        assertEquals(FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION.toString(),
                ((AthenaConnectorException) result).getErrorDetails().errorCode());
    }

    @Test
    public void handleRedisException_glueExceptionWithHttpStatus_mapsStatusCode()
    {
        Exception original = GlueException.builder().statusCode(429).message("throttled").build();
        assertClassified(original, FederationSourceErrorCode.THROTTLING_EXCEPTION);
    }

    @Test
    public void handleRedisException_glueExceptionWithoutHttpStatus_returnsInternalService()
    {
        // A status of 0 means no HTTP response was received, for example a network failure.
        Exception original = GlueException.builder().statusCode(0).message("Unable to execute HTTP request").build();
        assertClassified(original, FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
    }

    @Test
    public void handleRedisException_causeCycle_returnsOriginalWithoutLooping()
    {
        RuntimeException a = new RuntimeException("a");
        RuntimeException b = new RuntimeException("b", a);
        a.initCause(b);
        assertSame(a, RedisCompositeHandler.handleRedisException(a));
    }

    @Test
    public void handleRedisException_commandTimeout_returnsOperationTimeout()
    {
        assertClassified(new RedisCommandTimeoutException("timed out"),
                FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION);
    }

    @Test
    public void handleRedisException_noAuthAndWrongPass_returnsInvalidCredentials()
    {
        assertClassified(new RedisCommandExecutionException("NOAUTH Authentication required."),
                FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION);
        assertClassified(new RedisCommandExecutionException("WRONGPASS invalid username-password pair"),
                FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION);
    }

    @Test
    public void handleRedisException_noPerm_returnsAccessDenied()
    {
        assertClassified(new RedisCommandExecutionException("NOPERM this user has no permissions"),
                FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION);
    }

    @Test
    public void handleRedisException_otherRedisCommandError_returnsOriginalException()
    {
        Exception original = new RedisCommandExecutionException("WRONGTYPE Operation against a key holding the wrong kind of value");
        assertSame(original, RedisCompositeHandler.handleRedisException(original));
        Exception nullMsg = new RedisCommandExecutionException((String) null);
        assertSame(nullMsg, RedisCompositeHandler.handleRedisException(nullMsg));
    }

    @Test
    public void valueTypeFromId_unknownId_throwsInvalidInput()
    {
        try {
            ValueType.fromId("unknown");
            fail("Expected AthenaConnectorException");
        }
        catch (AthenaConnectorException e) {
            assertEquals(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString(), e.getErrorDetails().errorCode());
        }
    }

    @Test
    public void keyTypeFromId_unknownId_throwsInternalService()
    {
        try {
            KeyType.fromId("unknown");
            fail("Expected AthenaConnectorException");
        }
        catch (AthenaConnectorException e) {
            assertEquals(FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION.toString(), e.getErrorDetails().errorCode());
        }
    }

    @Test
    public void valueConverter_unsupportedType_throwsOperationNotSupported()
    {
        Field field = new Field("unsupported", FieldType.nullable(Types.MinorType.LIST.getType()), null);
        try {
            ValueConverter.convert(field, "val");
            fail("Expected AthenaConnectorException");
        }
        catch (AthenaConnectorException e) {
            assertEquals(FederationSourceErrorCode.OPERATION_NOT_SUPPORTED_EXCEPTION.toString(), e.getErrorDetails().errorCode());
        }
    }

    @Test
    public void redisConnectionFactory_invalidEndpointFormat_throwsInvalidInput()
    {
        RedisConnectionFactory factory = new RedisConnectionFactory();
        try {
            factory.getOrCreateConn("invalid-endpoint", false, false, "0");
            fail("Expected AthenaConnectorException");
        }
        catch (AthenaConnectorException e) {
            assertEquals(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString(), e.getErrorDetails().errorCode());
        }
    }

    @Test
    public void handleRedisException_connectionException_returnsInternalService()
    {
        assertClassified(new RedisConnectionException("Unable to connect to localhost:6379"),
                FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
        assertClassified(new RedisConnectionException("Unable to connect to localhost:6379",
                        new ConnectException("Connection refused")),
                FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
    }

    @Test
    public void handleRedisException_connectionExceptionCausedByNoAuth_returnsInvalidCredentials()
    {
        // Lettuce authenticates on connect(), so a missing password is wrapped as RedisConnectionException.
        Exception original = new RedisConnectionException("Unable to connect to localhost:6379",
                new RedisCommandExecutionException("NOAUTH HELLO must be called with the client already authenticated"));
        assertClassified(original, FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION);
    }

    @Test
    public void handleRedisException_connectionExceptionCausedByWrongPass_returnsInvalidCredentials()
    {
        Exception original = new RedisConnectionException("Unable to connect to localhost:6379",
                new RedisCommandExecutionException("WRONGPASS invalid username-password pair or user is disabled."));
        assertClassified(original, FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION);
    }

    @Test
    public void handleRedisException_connectionExceptionCausedByNoPerm_returnsAccessDenied()
    {
        Exception original = new RedisConnectionException("Unable to connect to localhost:6379",
                new RedisCommandExecutionException("NOPERM this user has no permissions"));
        assertClassified(original, FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION);
    }

    @Test
    public void handleRedisException_connectionExceptionCausedByTimeout_returnsOperationTimeout()
    {
        Exception original = new RedisConnectionException("Unable to connect to localhost:6379",
                new RedisCommandTimeoutException("Command timed out"));
        assertClassified(original, FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION);
    }

    @Test
    public void handleRedisException_connectionExceptionCausedByOtherCommandError_returnsInternalService()
    {
        Exception original = new RedisConnectionException("Unable to connect to localhost:6379",
                new RedisCommandExecutionException("ERR unknown command"));
        assertClassified(original, FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION);
    }

    @Test
    public void handleRedisException_alreadyClassified_returnsSameInstance()
    {
        Exception classified = new AthenaConnectorException("already classified",
                ErrorDetails.builder().errorCode(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString()).build());
        assertSame(classified, RedisCompositeHandler.handleRedisException(classified));
    }

    @Test
    public void handleRedisException_unrelatedException_returnsOriginalException()
    {
        Exception original = new IllegalStateException("unrelated");
        assertSame(original, RedisCompositeHandler.handleRedisException(original));
    }

    private static void assertClassified(Exception original, FederationSourceErrorCode expectedCode)
    {
        Exception result = RedisCompositeHandler.handleRedisException(original);
        assertTrue(result instanceof AthenaConnectorException);
        assertEquals(expectedCode.toString(), ((AthenaConnectorException) result).getErrorDetails().errorCode());
        assertSame(original, result.getCause());
    }
}
