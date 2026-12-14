/*-
 * #%L
 * athena-redis
 * %%
 * Copyright (C) 2019 Amazon Web Services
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

import com.amazonaws.athena.connector.lambda.connection.EnvironmentProperties;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.handlers.CompositeHandler;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisConnectionException;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import software.amazon.awssdk.services.glue.model.GlueException;

/**
 * Boilerplate composite handler that allows us to use a single Lambda function for both
 * Metadata and Data. In this case we just compose RedisMetadataHandler and RedisRecordHandler.
 * It also classifies Redis (Lettuce) and AWS Glue failures so that Athena reports the error
 * category instead of a generic runtime failure.
 */
public class RedisCompositeHandler
        extends CompositeHandler
{
    private static final int MAX_CAUSE_DEPTH = 20;

    public RedisCompositeHandler()
    {
        super(new RedisMetadataHandler(new EnvironmentProperties().createEnvironment()), new RedisRecordHandler(new EnvironmentProperties().createEnvironment()));
    }

    @Override
    public Exception handleException(Exception e)
    {
        return handleRedisException(super.handleException(e));
    }

    /**
     * Classifies the first cause in the chain that maps to a known error code. Exceptions that are already
     * classified are returned unchanged.
     *
     * @param e the exception raised while handling a request.
     * @return a classified AthenaConnectorException, or the original exception if no mapping applies.
     */
    public static Exception handleRedisException(Exception e)
    {
        if (e instanceof AthenaConnectorException) {
            return e;
        }
        // Depth limit guards against cause cycles (A -> B -> A), which would otherwise loop forever.
        int depth = 0;
        for (Throwable current = e; current != null && depth < MAX_CAUSE_DEPTH; current = current.getCause(), depth++) {
            FederationSourceErrorCode errorCode = classify(current);
            if (errorCode != null) {
                String message = current.getMessage() != null ? current.getMessage() : current.getClass().getSimpleName();
                return new AthenaConnectorException(message, e, ErrorDetails.builder()
                        .errorCode(errorCode.toString())
                        .build());
            }
        }
        return e;
    }

    private static FederationSourceErrorCode classify(Throwable t)
    {
        if (t instanceof EntityNotFoundException) {
            return FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION;
        }
        if (t instanceof GlueException) {
            return mapStatusCode(((GlueException) t).statusCode());
        }
        if (t instanceof RedisCommandTimeoutException) {
            return FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION;
        }
        if (t instanceof RedisCommandExecutionException) {
            return classifyRedisCommandError((RedisCommandExecutionException) t);
        }
        if (t instanceof RedisConnectionException) {
            return classifyRedisConnectionError((RedisConnectionException) t);
        }
        return null;
    }

    /**
     * Lettuce authenticates during connect(), so a missing or wrong password is reported as
     * RedisConnectionException with the Redis auth error nested underneath. Inspect that cause
     * chain before treating the connection failure itself as an internal service error.
     */
    private static FederationSourceErrorCode classifyRedisConnectionError(RedisConnectionException e)
    {
        int depth = 0;
        for (Throwable cause = e.getCause(); cause != null && depth < MAX_CAUSE_DEPTH; cause = cause.getCause(), depth++) {
            if (cause instanceof RedisCommandTimeoutException) {
                return FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION;
            }
            if (cause instanceof RedisCommandExecutionException) {
                FederationSourceErrorCode commandError = classifyRedisCommandError((RedisCommandExecutionException) cause);
                if (commandError != null) {
                    return commandError;
                }
            }
        }
        return FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;
    }

    private static FederationSourceErrorCode classifyRedisCommandError(RedisCommandExecutionException e)
    {
        String msg = e.getMessage();
        if (msg == null) {
            return null;
        }
        if (msg.startsWith("NOAUTH") || msg.startsWith("WRONGPASS")) {
            return FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION;
        }
        if (msg.startsWith("NOPERM")) {
            return FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION;
        }
        return null;
    }

    /**
     * A status of 0 means no HTTP response was received (for example a network failure), so it is
     * reported as an internal service error rather than as invalid input.
     */
    private static FederationSourceErrorCode mapStatusCode(int statusCode)
    {
        if (statusCode <= 0) {
            return FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;
        }
        return mapHTTPErrorCode(statusCode);
    }
}
