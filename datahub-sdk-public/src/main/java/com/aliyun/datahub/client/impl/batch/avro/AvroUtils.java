package com.aliyun.datahub.client.impl.batch.avro;

import com.aliyun.datahub.client.exception.InvalidParameterException;
import com.aliyun.datahub.client.impl.batch.BatchConstants;
import com.aliyun.datahub.client.model.ArrayTypeInfo;
import com.aliyun.datahub.client.model.Field;
import com.aliyun.datahub.client.model.MapTypeInfo;
import com.aliyun.datahub.client.model.RecordSchema;
import com.aliyun.datahub.client.model.StructTypeInfo;
import com.aliyun.datahub.client.model.TypeInfo;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;

public class AvroUtils {

    public static Schema genAvroSchema(RecordSchema recordSchema) {
        SchemaBuilder.FieldAssembler<Schema> assembler = SchemaBuilder.record(BatchConstants.AVRO_RECORD_NAME).fields();

        if (recordSchema != null) {
            genTupleAvroSchema(assembler, recordSchema);
        } else {
            genBlobAvroSchema(assembler);
        }

        assembler.name(BatchConstants.ATTRIBUTE_COLUMN_NAME)
                .type()
                .unionOf()
                .nullType()
                .and()
                .map()
                .values()
                .stringType()
                .endUnion()
                .nullDefault();
        return assembler.endRecord();
    }

    private static Schema genSubSchema(TypeInfo typeInfo) {
        switch (typeInfo.getType()) {
            case BIGINT:
            case TIMESTAMP:
                return SchemaBuilder.builder().longType();
            case DOUBLE:
                return SchemaBuilder.builder().doubleType();
            case BOOLEAN:
                return SchemaBuilder.builder().booleanType();
            case STRING:
            case JSON:
            case DECIMAL:
                return SchemaBuilder.builder().stringType();
            case INTEGER:
            case TINYINT:
            case SMALLINT:
                return SchemaBuilder.builder().intType();
            case FLOAT:
                return SchemaBuilder.builder().floatType();
            case ARRAY: {
                ArrayTypeInfo arrayTypeInfo = (ArrayTypeInfo) typeInfo;
                Schema schema = genSubSchema(arrayTypeInfo.getElementType());
                return SchemaBuilder.array().items(schema);
            }
            case MAP: {
                MapTypeInfo mapTypeInfo = (MapTypeInfo) typeInfo;
                Schema valueSchema = genSubSchema(mapTypeInfo.getValueType());
                return SchemaBuilder.map().values(valueSchema);
            }
            case STRUCT: {
                StructTypeInfo structTypeInfo = (StructTypeInfo) typeInfo;
                SchemaBuilder.FieldAssembler<Schema> assembler = SchemaBuilder.record(BatchConstants.AVRO_INNER_RECORD_NAME).fields();
                for (int i = 0; i < structTypeInfo.getFieldTypes().size(); ++i) {
                    addField(assembler, structTypeInfo.getFieldNames().get(i), structTypeInfo.getFieldTypes().get(i), true);
                }
                return assembler.endRecord();
            }
            default:
                throw new InvalidParameterException("Unsupported type: " + typeInfo.getTypeName());
        }
    }

    private static void addField(SchemaBuilder.FieldAssembler<Schema> assembler, String name, TypeInfo typeInfo, boolean allowNull) {
        Schema schema = genSubSchema(typeInfo);
        if (allowNull) {
            schema = SchemaBuilder.unionOf().nullType().and().type(schema).endUnion();
        }
        assembler.name(name).type(schema).noDefault();
    }

    private static void genTupleAvroSchema(SchemaBuilder.FieldAssembler<Schema> assembler, RecordSchema recordSchema) {
        for (Field field : recordSchema.getFields()) {
            addField(assembler, field.getName(), field.getTypeInfo(), field.isAllowNull());
        }
    }

    private static void genBlobAvroSchema(SchemaBuilder.FieldAssembler<Schema> assembler) {
        assembler.requiredBytes(BatchConstants.BLOB_COLUMN_NAME);
    }
}
