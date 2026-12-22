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
package com.amazonaws.athena.connectors.aws.cmdb.tables.ec2;

import com.amazonaws.athena.connector.lambda.data.Block;
import com.amazonaws.athena.connector.lambda.data.BlockAllocatorImpl;
import com.amazonaws.athena.connector.lambda.data.BlockSpiller;
import com.amazonaws.athena.connector.lambda.domain.Split;
import com.amazonaws.athena.connector.lambda.domain.TableName;
import com.amazonaws.athena.connector.lambda.domain.predicate.Constraints;
import com.amazonaws.athena.connector.lambda.domain.spill.S3SpillLocation;
import com.amazonaws.athena.connector.lambda.exceptions.AthenaConnectorException;
import com.amazonaws.athena.connector.lambda.metadata.GetTableRequest;
import com.amazonaws.athena.connector.lambda.records.ReadRecordsRequest;
import com.amazonaws.athena.connector.lambda.security.FederatedIdentity;
import com.amazonaws.athena.connector.lambda.security.LocalKeyFactory;
import com.amazonaws.athena.connector.lambda.data.BlockUtils;
import com.amazonaws.athena.connectors.aws.cmdb.tables.AbstractTableProviderTest;
import com.amazonaws.athena.connectors.aws.cmdb.tables.TableProvider;
import org.apache.arrow.vector.complex.reader.FieldReader;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Field;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.junit.MockitoJUnitRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.glue.model.FederationSourceErrorCode;
import software.amazon.awssdk.services.ec2.model.BlockDeviceMapping;
import software.amazon.awssdk.services.ec2.model.DescribeImagesRequest;
import software.amazon.awssdk.services.ec2.model.DescribeImagesResponse;
import software.amazon.awssdk.services.ec2.model.EbsBlockDevice;
import software.amazon.awssdk.services.ec2.model.Image;
import software.amazon.awssdk.services.ec2.model.Tag;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static com.amazonaws.athena.connector.lambda.domain.predicate.Constraints.DEFAULT_NO_LIMIT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class ImagesTableProviderTest
        extends AbstractTableProviderTest
{
    private static final Logger logger = LoggerFactory.getLogger(ImagesTableProviderTest.class);

    @Mock
    private Ec2Client mockEc2;

    protected String getIdField()
    {
        return "id";
    }

    protected String getIdValue()
    {
        return "123";
    }

    protected String getExpectedSchema()
    {
        return "ec2";
    }

    protected String getExpectedTable()
    {
        return "ec2_images";
    }

    protected int getExpectedRows()
    {
        return 2;
    }

    protected TableProvider setUpSource()
    {
        return new ImagesTableProvider(mockEc2, com.google.common.collect.ImmutableMap.of());
    }

    @Test
    public void readWithConstraint_withoutOwnerOrId_throwsInvalidInput()
    {
        TableProvider provider = setUpSource();
        try {
            provider.readWithConstraint(mock(BlockSpiller.class), emptyConstraintRequest(provider), null);
            fail("Expected AthenaConnectorException");
        }
        catch (AthenaConnectorException e) {
            assertEquals(FederationSourceErrorCode.INVALID_INPUT_EXCEPTION.toString(), e.getErrorDetails().errorCode());
        }
    }

    @Test
    public void readWithConstraint_tooManyImages_throwsOperationNotSupported()
    {
        List<Image> images = new ArrayList<>();
        for (int i = 0; i < 1002; i++) {
            images.add(makeImage("ami-" + i));
        }
        when(mockEc2.describeImages(nullable(DescribeImagesRequest.class)))
                .thenReturn(DescribeImagesResponse.builder().images(images).build());

        TableProvider provider = new ImagesTableProvider(mockEc2,
                com.google.common.collect.ImmutableMap.of("default_ec2_image_owner", "self"));
        try {
            provider.readWithConstraint(mock(BlockSpiller.class), emptyConstraintRequest(provider), null);
            fail("Expected AthenaConnectorException");
        }
        catch (AthenaConnectorException e) {
            assertEquals(FederationSourceErrorCode.OPERATION_NOT_SUPPORTED_EXCEPTION.toString(), e.getErrorDetails().errorCode());
        }
    }

    private ReadRecordsRequest emptyConstraintRequest(TableProvider provider)
    {
        FederatedIdentity identity = new FederatedIdentity("arn", "account", Collections.emptyMap(), Collections.emptyList(), Collections.emptyMap());
        TableName tableName = new TableName("ec2", "ec2_images");
        return new ReadRecordsRequest(identity, "catalog", "queryId",
                tableName,
                provider.getTable(new BlockAllocatorImpl(),
                        new GetTableRequest(identity, "queryId", "catalog", tableName, Collections.emptyMap())).getSchema(),
                Split.newBuilder(S3SpillLocation.newBuilder().withBucket("bucket").withPrefix("prefix")
                        .withSplitId(UUID.randomUUID().toString()).withQueryId("queryId").withIsDirectory(true).build(),
                        new LocalKeyFactory().create()).build(),
                new Constraints(Collections.emptyMap(), Collections.emptyList(), Collections.emptyList(), DEFAULT_NO_LIMIT, Collections.emptyMap(), null),
                100_000_000, 100_000_000);
    }

    @Override
    protected void setUpRead()
    {
        when(mockEc2.describeImages(nullable(DescribeImagesRequest.class))).thenAnswer((InvocationOnMock invocation) -> {
            DescribeImagesRequest request = (DescribeImagesRequest) invocation.getArguments()[0];

            assertEquals(getIdValue(), request.imageIds().get(0));
            List<Image> values = new ArrayList<>();
            values.add(makeImage(getIdValue()));
            values.add(makeImage(getIdValue()));
            values.add(makeImage("fake-id"));
            return DescribeImagesResponse.builder().images(values).build();
        });
    }

    protected void validateRow(Block block, int pos)
    {
        for (FieldReader fieldReader : block.getFieldReaders()) {
            fieldReader.setPosition(pos);
            Field field = fieldReader.getField();

            if (field.getName().equals(getIdField())) {
                assertEquals(getIdValue(), fieldReader.readText().toString());
            }
            else {
                validate(fieldReader);
            }
        }
    }

    private void validate(FieldReader fieldReader)
    {
        Field field = fieldReader.getField();
        Types.MinorType type = Types.getMinorTypeForArrowType(field.getType());
        switch (type) {
            case VARCHAR:
                if (field.getName().equals("$data$")) {
                    assertNotNull(fieldReader.readText().toString());
                }
                else {
                    assertEquals(field.getName(), fieldReader.readText().toString());
                }
                break;
            case DATEMILLI:
                assertEquals(100_000, fieldReader.readLocalDateTime().atZone(BlockUtils.UTC_ZONE_ID).toInstant().toEpochMilli());
                break;
            case BIT:
                assertTrue(fieldReader.readBoolean());
                break;
            case INT:
                assertTrue(fieldReader.readInteger() > 0);
                break;
            case STRUCT:
                for (Field child : field.getChildren()) {
                    validate(fieldReader.reader(child.getName()));
                }
                break;
            case LIST:
                validate(fieldReader.reader());
                break;
            default:
                throw new RuntimeException("No validation configured for field " + field.getName() + ":" + type + " " + field.getChildren());
        }
    }

    private Image makeImage(String id)
    {
        Image image = Image.builder()
                .imageId(id)
                .architecture("architecture")
                .creationDate("created")
                .description("description")
                .hypervisor("hypervisor")
                .imageLocation("location")
                .imageType("type")
                .kernelId("kernel")
                .name("name")
                .ownerId("owner")
                .platform("platform")
                .ramdiskId("ramdisk")
                .rootDeviceName("root_device")
                .rootDeviceType("root_type")
                .sriovNetSupport("srvio_net")
                .state("state")
                .virtualizationType("virt_type")
                .publicLaunchPermissions(true)
                .tags(Tag.builder().key("key").value("value").build())
                .blockDeviceMappings(BlockDeviceMapping.builder()
                        .deviceName("dev_name")
                        .noDevice("no_device")
                        .virtualName("virt_name")
                        .ebs(EbsBlockDevice.builder()
                                .iops(100)
                                .kmsKeyId("ebs_kms_key")
                                .volumeType("ebs_type")
                                .volumeSize(100).build()).build()).build();

        return image;
    }
}
