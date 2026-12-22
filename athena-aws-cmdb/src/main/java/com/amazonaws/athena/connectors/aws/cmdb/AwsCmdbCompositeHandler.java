/*-
 * #%L
 * athena-aws-cmdb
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
package com.amazonaws.athena.connectors.aws.cmdb;

import com.amazonaws.athena.connector.lambda.connection.EnvironmentProperties;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.handlers.CompositeHandler;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.services.glue.model.ErrorDetails;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;

/**
 * Boilerplate composite handler that allows us to use a single Lambda function for both
 * Metadata and Data. In this case we just compose AwsCmdbMetadataHandler and AwsCmdbRecordHandler.
 * It also classifies AWS SDK failures so that Athena reports the error category
 * instead of a generic runtime failure.
 */
public class AwsCmdbCompositeHandler
        extends CompositeHandler
{
    private static final int MAX_CAUSE_DEPTH = 20;

    public AwsCmdbCompositeHandler()
    {
        super(new AwsCmdbMetadataHandler(new EnvironmentProperties().createEnvironment()), new AwsCmdbRecordHandler(new EnvironmentProperties().createEnvironment()));
    }

    @Override
    public Exception handleException(Exception e)
    {
        return handleCmdbException(super.handleException(e));
    }

    /**
     * Classifies the first cause in the chain that maps to a known error code. Exceptions that are already
     * classified are returned unchanged.
     *
     * @param e the exception raised while handling a request.
     * @return a classified AthenaConnectorException, or the original exception if no mapping applies.
     */
    public static Exception handleCmdbException(Exception e)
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
        if (t instanceof AwsServiceException) {
            return classifyAwsError((AwsServiceException) t);
        }
        return null;
    }

    /**
     * Classifies by AWS error code first. HTTP status is used only when the code is missing or unknown,
     * because some AWS services return access denied or throttling with HTTP 400.
     */
    private static FederationSourceErrorCode classifyAwsError(AwsServiceException e)
    {
        String code = e.awsErrorDetails() != null ? e.awsErrorDetails().errorCode() : null;
        if (code != null) {
            FederationSourceErrorCode mapped = classifyErrorCode(code);
            if (mapped != null) {
                return mapped;
            }
        }
        if (e.statusCode() > 0) {
            return mapHTTPErrorCode(e.statusCode());
        }
        return FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;
    }

    private static FederationSourceErrorCode classifyErrorCode(String code)
    {
        switch (code) {
            case "AccessDenied":
            case "AccessDeniedException":
            case "UnauthorizedOperation":
            case "AuthFailure":
                return FederationSourceErrorCode.ACCESS_DENIED_EXCEPTION;
            case "InvalidClientTokenId":
            case "UnrecognizedClientException":
            case "ExpiredToken":
            case "ExpiredTokenException":
            case "IncompleteSignature":
            case "MissingAuthenticationToken":
                return FederationSourceErrorCode.INVALID_CREDENTIALS_EXCEPTION;
            case "Throttling":
            case "ThrottlingException":
            case "RequestLimitExceeded":
            case "SlowDown":
            case "TooManyRequestsException":
            case "RequestThrottled":
                return FederationSourceErrorCode.THROTTLING_EXCEPTION;
            case "NoSuchBucket":
            case "NoSuchKey":
            case "ResourceNotFoundException":
            case "DBInstanceNotFound":
            case "ClusterNotFound":
                return FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION;
            case "InvalidParameter":
            case "InvalidParameterValue":
            case "InvalidParameterCombination":
            case "ValidationException":
            case "InvalidBucketName":
            case "MalformedQueryString":
                return FederationSourceErrorCode.INVALID_INPUT_EXCEPTION;
            case "RequestTimeout":
            case "RequestTimeoutException":
                return FederationSourceErrorCode.OPERATION_TIMEOUT_EXCEPTION;
            case "InternalError":
            case "InternalFailure":
            case "InternalServerError":
            case "ServiceUnavailable":
                return FederationSourceErrorCode.INTERNAL_SERVICE_EXCEPTION;
            default:
                if (code.endsWith(".NotFound") || code.endsWith("NotFound")) {
                    return FederationSourceErrorCode.ENTITY_NOT_FOUND_EXCEPTION;
                }
                return null;
        }
    }
}
